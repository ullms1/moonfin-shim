import os
import re
import time
import asyncio as _aio
import asyncio
from fastapi import APIRouter, Request, Response, HTTPException, WebSocket
from fastapi.responses import StreamingResponse
import httpx
import db
import core
import dvr
import siriusxm
from routers import playback
import sync_worker

router = APIRouter()

# Reference Hook Storage with Safe Defaults
_APP_REF = None
_FETCH_VOD_FN = None
_RECORD_ACTIVE_STREAM_FN = None
_DISPATCHARR_URL = None
_CHANNEL_CACHE = None
_SERIES_INFO_CACHE = None
_VOD_CACHE = None
_ACTIVE_WS = None

_HLS_PROCS = {}
_HLS_LOCKS = {}
_ACTIVE_VOD_CONNS = {}
_RANGE_CLIENT = httpx.AsyncClient(
    timeout=httpx.Timeout(connect=15.0, read=180.0, write=15.0, pool=15.0),
    follow_redirects=True,
    limits=httpx.Limits(max_connections=20, max_keepalive_connections=0)
)

def init_streaming_hooks(
    app=None,
    fetch_vod_fn=None,
    record_active_stream_fn=None,
    dispatcharr_url: str = None,
    channel_cache=None,
    series_info_cache=None,
    vod_cache=None,
    active_ws=None
):
    global _APP_REF, _FETCH_VOD_FN, _RECORD_ACTIVE_STREAM_FN, _DISPATCHARR_URL
    global _CHANNEL_CACHE, _SERIES_INFO_CACHE, _VOD_CACHE, _ACTIVE_WS

    if app is not None:
        _APP_REF = app
    if fetch_vod_fn:
        _FETCH_VOD_FN = fetch_vod_fn
    if record_active_stream_fn:
        _RECORD_ACTIVE_STREAM_FN = record_active_stream_fn
    if dispatcharr_url:
        _DISPATCHARR_URL = dispatcharr_url.rstrip("/")
    if channel_cache is not None:
        _CHANNEL_CACHE = channel_cache
    if series_info_cache is not None:
        _SERIES_INFO_CACHE = series_info_cache
    if vod_cache is not None:
        _VOD_CACHE = vod_cache
    if active_ws is not None:
        _ACTIVE_WS = active_ws

def _get_dispatcharr_url() -> str:
    return _DISPATCHARR_URL or core.get_dispatcharr_url()

def _get_channel_cache() -> dict:
    return _CHANNEL_CACHE if _CHANNEL_CACHE is not None else core.CHANNEL_CACHE

def _get_series_info_cache() -> dict:
    return _SERIES_INFO_CACHE if _SERIES_INFO_CACHE is not None else core.SERIES_INFO_CACHE

def _record_stream(request: Request, session: dict, stream_id: str, stopped: bool = False):
    fn = _RECORD_ACTIVE_STREAM_FN or playback.record_active_stream
    return fn(request, session, stream_id, stopped=stopped)

async def _do_fetch_vod(session: dict):
    fn = _FETCH_VOD_FN or sync_worker.fetch_dispatcharr_vod
    return await fn(session)


async def _stream_remux_fmp4(request: Request, target_url: str):
    raw_ticks = request.query_params.get("StartTimeTicks") or request.query_params.get("startTimeTicks") or "0"
    try:
        start_sec = max(0.0, int(raw_ticks) / 10_000_000.0)
    except Exception:
        start_sec = 0.0
    ff_args = [
        "ffmpeg", "-v", "quiet", "-user_agent", "VLC/3.0.18 LibVLC/3.0.18",
        "-reconnect", "1", "-reconnect_streamed", "1", "-reconnect_delay_max", "5",
    ]
    if start_sec > 0.5:
        ff_args.extend(["-ss", f"{start_sec:.3f}"])
    ff_args.extend([
        "-i", target_url, "-map", "0:v:0", "-map", "0:a:0?",
        "-c:v", "copy", "-c:a", "aac", "-b:a", "192k", "-ac", "2",
        "-movflags", "frag_keyframe+empty_moov+default_base_moof", "-f", "mp4", "pipe:1",
    ])
    proc = await _aio.create_subprocess_exec(
        *ff_args,
        stdout=_aio.subprocess.PIPE, stderr=_aio.subprocess.DEVNULL
    )
    async def _gen_fmp4():
        try:
            while True:
                if await request.is_disconnected():
                    break
                chunk = await proc.stdout.read(65536)
                if not chunk:
                    break
                yield chunk
        finally:
            try:
                proc.kill()
                await proc.wait()
            except Exception:
                pass
    return StreamingResponse(_gen_fmp4(), headers={"X-Accel-Buffering": "no", "Cache-Control": "no-cache"}, media_type="video/mp4")


async def _resolve_vod_or_ep_url(session: dict, eff_id: str) -> tuple[str, int]:
    disp_url = _get_dispatcharr_url()
    if eff_id.startswith("vod_"):
        vid = eff_id.replace("vod_", "")
        _, vod_by_id = await _do_fetch_vod(session)
        it = vod_by_id.get(eff_id) or {}
        ext = it.get("_ContainerExt") or it.get("Container") or "mp4"
        dur_s = int((it.get("RunTimeTicks") or 7200 * 10_000_000) / 10_000_000)
        return f"{disp_url}/movie/{session['username']}/{session['password']}/{vid}.{ext}", max(dur_s, 600)
    eid = eff_id.replace("ep_", "")
    ext = ""
    dur_s = 3600
    sinfo_cache = _get_series_info_cache()
    for cached in sinfo_cache.values():
        by_id = cached.get("by_id", {})
        if eff_id in by_id:
            ext = by_id[eff_id].get("_ContainerExt") or by_id[eff_id].get("Container") or ""
            dur_s = int((by_id[eff_id].get("RunTimeTicks") or 3600 * 10_000_000) / 10_000_000)
            break
        for ep_obj in by_id.values():
            for alt in ep_obj.get("_AltSources") or []:
                if alt.get("id") == eff_id and alt.get("ext"):
                    ext = alt["ext"]
                    break
            if ext:
                break
        if ext:
            break
    if not ext:
        it_db = db.get_item_by_id(session["user_id"], eff_id) or {}
        ext = it_db.get("_ContainerExt") or "mkv"
        if it_db.get("RunTimeTicks"):
            dur_s = int(it_db["RunTimeTicks"] / 10_000_000)
    return f"{disp_url}/series/{session['username']}/{session['password']}/{eid}.{ext or 'mkv'}", max(dur_s, 600)


async def _ensure_continuous_hls(session: dict, eff_id: str, start_seg: int = 0) -> str:
    lock = _HLS_LOCKS.setdefault(eff_id, asyncio.Lock())
    async with lock:
        base_dir = f"/tmp/moonfin_hls/{eff_id}"
        os.makedirs(base_dir, exist_ok=True)
        seg_path = os.path.join(base_dir, f"seg_{start_seg:05d}.ts")
        info = _HLS_PROCS.get(eff_id)
        now_t = time.time()
        if info:
            info["last_access"] = now_t
            proc = info.get("proc")
            if os.path.exists(seg_path) and os.path.getsize(seg_path) > 0:
                return seg_path
            if proc and proc.returncode == 0 and start_seg >= info.get("start_seg", 0):
                return "__EOF__"
            if proc and proc.returncode is None and info.get("start_seg", 0) <= start_seg <= info.get("start_seg", 0) + 15:
                for _ in range(80):
                    if os.path.exists(seg_path) and os.path.getsize(seg_path) > 0:
                        await asyncio.sleep(0.08)
                        return seg_path
                    if proc.returncode == 0:
                        return "__EOF__"
                    await asyncio.sleep(0.1)
                return seg_path
            if proc and proc.returncode is None:
                try:
                    proc.kill()
                    await proc.wait()
                except Exception:
                    pass

        for fn in os.listdir(base_dir):
            try:
                os.remove(os.path.join(base_dir, fn))
            except Exception:
                pass

        target_url, _ = await _resolve_vod_or_ep_url(session, eff_id)
        seg_len = 6
        start_s = start_seg * seg_len
        v_tags_h = getattr(_APP_REF.state, "vid_meta_cache", {}).get(eff_id) if _APP_REF else []
        v_upper = [str(t).upper() for t in (v_tags_h or [])]
        if not v_upper:
            try:
                pr_p = await _aio.create_subprocess_exec(
                    "ffprobe", "-v", "error", "-user_agent", "VLC/3.0.18 LibVLC/3.0.18",
                    "-select_streams", "v:0", "-show_entries", "stream=codec_name",
                    "-of", "default=nw=1:nk=1", target_url,
                    stdout=_aio.subprocess.PIPE, stderr=_aio.subprocess.DEVNULL
                )
                p_out, _ = await _aio.wait_for(pr_p.communicate(), timeout=6.0)
                c_det = (p_out or b"").decode("utf-8", "ignore").strip().upper()
                if c_det:
                    v_upper = [c_det]
                    if _APP_REF:
                        vcache = getattr(_APP_REF.state, "vid_meta_cache", None)
                        if vcache is None:
                            vcache = {}
                            _APP_REF.state.vid_meta_cache = vcache
                        vcache[eff_id] = [c_det]
            except Exception:
                pass
        if any("HEVC" in t or "265" in t for t in v_upper):
            v_enc_args = ["-c:v", "copy", "-bsf:v", "hevc_mp4toannexb"]
        elif any("H264" in t or "AVC" in t for t in v_upper):
            v_enc_args = ["-c:v", "copy", "-bsf:v", "h264_mp4toannexb"]
        else:
            v_enc_args = ["-c:v", "libx264", "-preset", "veryfast", "-crf", "21", "-pix_fmt", "yuv420p"]

        ff_cmd = [
            "ffmpeg", "-v", "quiet", "-user_agent", "VLC/3.0.18 LibVLC/3.0.18",
            "-reconnect", "1", "-reconnect_streamed", "1", "-reconnect_delay_max", "5",
            "-i", target_url,
        ]
        if start_s > 0:
            ff_cmd.extend(["-ss", str(start_s)])
        ff_cmd.extend([
            "-map", "0:v:0", "-map", "0:a:0?",
            *v_enc_args, "-c:a", "aac", "-b:a", "192k", "-ac", "2",
            "-avoid_negative_ts", "disabled",
            "-f", "hls", "-hls_time", str(seg_len), "-hls_list_size", "0",
            "-start_number", str(start_seg),
            "-hls_segment_filename", os.path.join(base_dir, "seg_%05d.ts"),
            os.path.join(base_dir, "index.m3u8")
        ])
        for k_old, v_old in list(_HLS_PROCS.items()):
            if k_old != eff_id and now_t - v_old.get("last_access", 0) > 600:
                p_old = v_old.get("proc")
                if p_old and p_old.returncode is None:
                    try: p_old.kill()
                    except Exception: pass
                _HLS_PROCS.pop(k_old, None)

        for _ff_try in range(3):
            proc = await _aio.create_subprocess_exec(*ff_cmd, stdout=_aio.subprocess.DEVNULL, stderr=_aio.subprocess.DEVNULL)
            _HLS_PROCS[eff_id] = {"proc": proc, "start_seg": start_seg, "last_access": now_t}
            for _ in range(180):
                if os.path.exists(seg_path) and os.path.getsize(seg_path) > 0:
                    await asyncio.sleep(0.15)
                    return seg_path
                if proc.returncode is not None:
                    break
                await asyncio.sleep(0.1)
            if os.path.exists(seg_path) and os.path.getsize(seg_path) > 0:
                return seg_path
            await asyncio.sleep(0.8 * (_ff_try + 1))
        return seg_path


@router.get("/Videos/{item_id}/master.m3u8")
@router.get("/Videos/{item_id}/main.m3u8")
async def stream_vod_hls_playlist(request: Request, item_id: str):
    session = core.get_session(request)
    token_q = core.extract_token(request) or ""
    ms_id = (request.query_params.get("MediaSourceId") or request.query_params.get("mediaSourceId") or "").strip()
    eff_id = ms_id if ms_id.startswith(("vod_", "ep_")) else item_id
    target_url_p, dur_s = await _resolve_vod_or_ep_url(session, eff_id)
    dur_cache = getattr(_APP_REF.state, "exact_dur_cache", None) if _APP_REF else None
    if dur_cache is None and _APP_REF:
        dur_cache = {}
        _APP_REF.state.exact_dur_cache = dur_cache
    if dur_cache and eff_id in dur_cache:
        dur_s = dur_cache[eff_id]
    else:
        try:
            dp = await _aio.create_subprocess_exec(
                "ffprobe", "-v", "error", "-user_agent", "VLC/3.0.18 LibVLC/3.0.18",
                "-show_entries", "format=duration", "-of", "default=nw=1:nk=1", target_url_p,
                stdout=_aio.subprocess.PIPE, stderr=_aio.subprocess.DEVNULL
            )
            dout, _ = await _aio.wait_for(dp.communicate(), timeout=5.0)
            dval = float((dout or b"").decode("utf-8", "ignore").strip() or 0)
            if dval > 10:
                dur_s = int(dval) + 1
                if dur_cache is not None:
                    dur_cache[eff_id] = dur_s
        except Exception:
            pass

    seg_len = 6
    num_segs = max(1, (dur_s + seg_len - 1) // seg_len)
    lines = [
        "#EXTM3U",
        "#EXT-X-VERSION:3",
        f"#EXT-X-TARGETDURATION:{seg_len + 1}",
        "#EXT-X-MEDIA-SEQUENCE:0",
        "#EXT-X-PLAYLIST-TYPE:VOD",
    ]
    for idx_s in range(num_segs):
        s_dur = min(seg_len, dur_s - idx_s * seg_len)
        lines.append(f"#EXTINF:{s_dur}.000,")
        lines.append(f"/Videos/{eff_id}/hls_seg/{idx_s}.ts?MediaSourceId={eff_id}&api_key={token_q}")
    lines.append("#EXT-X-ENDLIST")
    return Response(content="\n".join(lines) + "\n", media_type="application/vnd.apple.mpegurl", headers={"Cache-Control": "no-cache"})


@router.get("/Videos/{item_id}/hls_seg/{seg_idx}.ts")
async def stream_vod_hls_segment(request: Request, item_id: str, seg_idx: int):
    session = core.get_session(request)
    ms_id = (request.query_params.get("MediaSourceId") or request.query_params.get("mediaSourceId") or "").strip()
    eff_id = ms_id if ms_id.startswith(("vod_", "ep_")) else item_id
    seg_file = await _ensure_continuous_hls(session, eff_id, seg_idx)
    if seg_file == "__EOF__":
        null_ts = (b"\x47\x1f\xff\x10" + (b"\xff" * 184)) * 4
        return Response(content=null_ts, media_type="video/mp2t", headers={"Cache-Control": "public, max-age=3600"})
    if os.path.exists(seg_file) and os.path.getsize(seg_file) > 0:
        return Response(content=open(seg_file, "rb").read(), media_type="video/mp2t", headers={"Cache-Control": "public, max-age=3600"})
    return Response(status_code=404)


@router.get("/Videos/{item_id}/stream")
@router.get("/Videos/{item_id}/stream.{ext}")
async def stream_video_generic(request: Request, item_id: str, ext: str = "mp4"):
    if item_id.startswith("rec_"):
        return await dvr.proxy_recording_stream(request, item_id)
    session = core.get_session(request)
    disp_url = _get_dispatcharr_url()
    ms_id = (request.query_params.get("MediaSourceId") or request.query_params.get("mediaSourceId") or "").strip()
    eff_id = ms_id if ms_id.startswith(("vod_", "ep_", "live_")) else item_id
    if eff_id.startswith("vod_"):
        vid = eff_id.replace("vod_", "")
        _, vod_by_id = await _do_fetch_vod(session)
        real_ext = vod_by_id.get(eff_id, {}).get("_ContainerExt") or vod_by_id.get(eff_id, {}).get("Container", ext) or "mp4"
        target_url = f"{disp_url}/movie/{session['username']}/{session['password']}/{vid}.{real_ext}"
        if request.query_params.get("remux_aac") == "1":
            return await _stream_remux_fmp4(request, target_url)
        return await _stream_with_range(request, target_url, "video/mp4")
    elif eff_id.startswith("ep_"):
        eid = eff_id.replace("ep_", "")
        real_ext = ""
        sinfo_cache = _get_series_info_cache()
        for cached in sinfo_cache.values():
            by_id = cached.get("by_id", {})
            if eff_id in by_id:
                real_ext = by_id[eff_id].get("_ContainerExt") or by_id[eff_id].get("Container") or ""
                break
            for ep_obj in by_id.values():
                for alt in ep_obj.get("_AltSources") or []:
                    if alt.get("id") == eff_id and alt.get("ext"):
                        real_ext = alt["ext"]
                        break
                if real_ext:
                    break
            if real_ext:
                break
        real_ext = real_ext or "mp4"
        mime_guess = "video/x-matroska" if real_ext.lower() == "mkv" else "video/mp4"
        target_url = f"{disp_url}/series/{session['username']}/{session['password']}/{eid}.{real_ext}"
        if request.query_params.get("remux_aac") == "1":
            return await _stream_remux_fmp4(request, target_url)
        return await _stream_with_range(request, target_url, mime_guess)
    else:
        sid = eff_id.replace("live_", "")
        uname = session.get("username", "")
        chans = (_get_channel_cache().get(uname) or {}).get("items") or []
        target_ch = next((c for c in chans if c.get("Id") == f"live_{sid}"), None)
        if target_ch and siriusxm.is_sxm_channel(target_ch):
            ch_name = target_ch.get("Name", "SiriusXM")
            ch_num = str(target_ch.get("ChannelNumber") or "")
            return await siriusxm.stream_live_visualizer(request, session, sid, ch_name, ch_num)
        target_url = f"{disp_url}/live/{session['username']}/{session['password']}/{sid}.ts"
        return await _stream_live_ts(request, target_url)


async def _stream_live_ts(request: Request, target_url: str):
    if request.method == "HEAD":
        return Response(status_code=200, headers={"Cache-Control": "no-cache", "Content-Type": "video/mp2t"})
    async def stream_bytes():
        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(connect=15.0, read=None, write=15.0, pool=15.0), follow_redirects=True, headers={"User-Agent": "VLC/3.0.18 LibVLC/3.0.18"}) as client:
                async with client.stream("GET", target_url) as r:
                    async for chunk in r.aiter_bytes(chunk_size=65536):
                        if await request.is_disconnected():
                            break
                        if chunk:
                            yield chunk
        finally:
            try:
                sess_c = core.get_session(request)
                _record_stream(request, sess_c, "", stopped=True)
            except Exception:
                pass
    hdrs = {"X-Accel-Buffering": "no", "Cache-Control": "no-cache, no-store, must-revalidate"}
    return StreamingResponse(stream_bytes(), headers=hdrs, media_type="video/mp2t")


@router.get("/proxy/live/{stream_id}.ts")
async def proxy_live_stream(request: Request, stream_id: str):
    session = core.get_session(request)
    _record_stream(request, session, f"live_{stream_id}")
    disp_url = _get_dispatcharr_url()
    uname = session.get("username", "")
    chans = (_get_channel_cache().get(uname) or {}).get("items") or []
    target_ch = next((c for c in chans if c.get("Id") == f"live_{stream_id}"), None)
    if target_ch and siriusxm.is_sxm_channel(target_ch):
        ch_name = target_ch.get("Name", "SiriusXM")
        ch_num = str(target_ch.get("ChannelNumber") or "")
        return await siriusxm.stream_live_visualizer(request, session, stream_id, ch_name, ch_num)
    target_url = f"{disp_url}/live/{session['username']}/{session['password']}/{stream_id}.ts"
    return await _stream_live_ts(request, target_url)


async def _stream_with_range(request: Request, target_url: str, fallback_mime: str):
    in_range = request.headers.get("range") or ""
    base_offset = 0
    end_bound = ""
    m_rng = re.match(r"bytes=(\d+)-(\d*)", in_range.strip(), re.I)
    if m_rng:
        base_offset = int(m_rng.group(1))
        end_bound = m_rng.group(2)

    _ua_pool = [
        "VLC/3.0.18 LibVLC/3.0.18",
        "Lavf/60.16.100",
        "Mozilla/5.0 (Linux; Android 14) AppleWebKit/537.36",
        "Jellyfin/10.11.0"
    ]
    r = None
    is_probe = bool(end_bound) or (base_offset > 0 and not end_bound)
    if not is_probe:
        prev_r = _ACTIVE_VOD_CONNS.pop(target_url, None)
        if prev_r is not None:
            try:
                await prev_r.aclose()
            except Exception:
                pass
    for _init_try in range(4):
        req_headers = {"User-Agent": _ua_pool[_init_try % len(_ua_pool)], "Connection": "close"}
        if in_range:
            req_headers["Range"] = in_range
        req = _RANGE_CLIENT.build_request("GET", target_url, headers=req_headers)
        r = await _RANGE_CLIENT.send(req, stream=True)
        if r.status_code not in (500, 502, 503, 504):
            break
        await r.aclose()
        await asyncio.sleep(0.5 * (_init_try + 1))
    if r is None or r.status_code >= 400:
        if r is not None:
            try:
                await r.aclose()
            except Exception:
                pass
        raise HTTPException(status_code=502, detail="Upstream stream returned error")
    resp_headers = {"X-Accel-Buffering": "no", "Cache-Control": "no-cache"}
    for hk in ("content-length", "content-range", "accept-ranges", "etag", "last-modified"):
        if hk in r.headers:
            resp_headers[hk] = r.headers[hk]
    resp_headers.setdefault("accept-ranges", "bytes")
    media_type = r.headers.get("content-type") or fallback_mime
    expected_bytes = int(r.headers["content-length"]) if r.headers.get("content-length", "").isdigit() else None

    async def _gen():
        nonlocal r
        bytes_sent = 0
        try:
            for _attempt in range(5):
                try:
                    async for chunk in r.aiter_bytes(chunk_size=131072):
                        if await request.is_disconnected():
                            return
                        if chunk:
                            bytes_sent += len(chunk)
                            yield chunk
                except Exception:
                    pass
                finally:
                    try:
                        await r.aclose()
                    except Exception:
                        pass
                if await request.is_disconnected():
                    return
                if expected_bytes is not None and bytes_sent >= expected_bytes:
                    return
                if expected_bytes is None and bytes_sent > 0:
                    return
                next_pos = base_offset + bytes_sent
                retry_hdrs = {"User-Agent": "VLC/3.0.18 LibVLC/3.0.18", "Range": f"bytes={next_pos}-{end_bound}"}
                await asyncio.sleep(0.35)
                r_next = _RANGE_CLIENT.build_request("GET", target_url, headers=retry_hdrs)
                r = await _RANGE_CLIENT.send(r_next, stream=True)
                if r.status_code not in (200, 206):
                    await r.aclose()
                    return
        except Exception:
            pass

    if not is_probe:
        _ACTIVE_VOD_CONNS[target_url] = r
    return StreamingResponse(_gen(), status_code=r.status_code, headers=resp_headers, media_type=media_type)


@router.get("/proxy/vod/{vod_id}.{ext}")
async def proxy_vod_stream(request: Request, vod_id: str, ext: str = "mp4"):
    session = core.get_session(request)
    disp_url = _get_dispatcharr_url()
    target_url = f"{disp_url}/movie/{session['username']}/{session['password']}/{vod_id}.{ext}"
    return await _stream_with_range(request, target_url, "video/mp4")


@router.get("/proxy/series/{ep_id}.{ext}")
async def proxy_series_stream(request: Request, ep_id: str, ext: str = "mp4"):
    session = core.get_session(request)
    disp_url = _get_dispatcharr_url()
    target_url = f"{disp_url}/series/{session['username']}/{session['password']}/{ep_id}.{ext}"
    return await _stream_with_range(request, target_url, "video/mp4")


@router.websocket("/socket")
async def jellyfin_websocket(websocket: WebSocket):
    await websocket.accept()
    active_ws = _ACTIVE_WS if _ACTIVE_WS is not None else core.ACTIVE_WS
    active_ws.add(websocket)
    try:
        while True:
            await websocket.receive_text()
    except Exception:
        pass
    finally:
        active_ws.discard(websocket)
