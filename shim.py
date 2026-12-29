import core
from routers import auth_system, playback, livetv, items, moonbase, library, subtitles, images
import sync_worker
import discovery
import epg

OFFICIAL_TMDB_GENRES = {
    "Action", "Adventure", "Animation", "Comedy", "Crime", "Documentary",
    "Drama", "Family", "Fantasy", "History", "Horror", "Music", "Mystery",
    "Romance", "Science Fiction", "TV Movie", "Thriller", "War", "Western",
    "Action & Adventure", "Kids", "News", "Reality", "Sci-Fi & Fantasy",
    "Soap", "Talk", "War & Politics"
}
OFFICIAL_TMDB_GENRES_LOWER = {g.lower() for g in OFFICIAL_TMDB_GENRES}

from zoneinfo import ZoneInfo
import admin_ui
import dvr
import siriusxm
import db
from fastapi import WebSocket
db.init_db()
import random
from fastapi import FastAPI, HTTPException, Request, Query, Response
from fastapi.responses import StreamingResponse, RedirectResponse
import httpx
import uuid
import json
import os

IMG_CACHE_DIR = images.IMG_CACHE_DIR
_IMG_CLIENT = images._IMG_CLIENT
import re
import asyncio
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone, timedelta

app = FastAPI(title="Dispatcharr-Moonfin Shim")
app.include_router(auth_system.router)
app.include_router(playback.router)
app.include_router(livetv.router)
app.include_router(items.router)
app.include_router(moonbase.router)
app.include_router(library.router)
app.include_router(subtitles.router)
app.include_router(images.router)
app.include_router(sync_worker.router)
from urllib.parse import urlencode, parse_qsl

_RAW_TO_UUID = {}
_UUID_TO_RAW = {}
_RAW_PREFIXES = ("vod_", "series_", "season_", "ep_", "live_", "prog_", "vodcat_", "sercat_", "livecat_")
_UUID_RE = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")

try:
    if os.path.exists("/data/uuid_map.json"):
        with open("/data/uuid_map.json", "r", encoding="utf-8") as _uf:
            _d_u = json.load(_uf)
        for _uk, _rv in _d_u.items():
            _UUID_TO_RAW[_uk.lower()] = _rv
            _RAW_TO_UUID[_rv] = _uk
except Exception:
    pass

def _to_jf_uuid(val: str) -> str:
    if not isinstance(val, str) or not val.startswith(_RAW_PREFIXES):
        return val
    u = _RAW_TO_UUID.get(val)
    if not u:
        u = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"jf:{val}"))
        _RAW_TO_UUID[val] = u
        _UUID_TO_RAW[u.lower()] = val
    return u

def _from_jf_uuid(val: str) -> str:
    return _UUID_TO_RAW.get(val.lower(), val) if isinstance(val, str) else val

def _rewrite_out_obj(obj):
    if isinstance(obj, dict):
        if "Items" in obj and isinstance(obj["Items"], list):
            obj.setdefault("StartIndex", 0)
            obj.setdefault("TotalRecordCount", len(obj["Items"]))
        for k, v in obj.items():
            if isinstance(v, str) and v.startswith(_RAW_PREFIXES):
                obj[k] = _to_jf_uuid(v)
            elif isinstance(v, list):
                if k in ("ChannelIds", "Ids", "MediaSourceIds"):
                    obj[k] = [_to_jf_uuid(x) if isinstance(x, str) else _rewrite_out_obj(x) for x in v]
                else:
                    for item in v:
                        _rewrite_out_obj(item)
            elif isinstance(v, dict):
                _rewrite_out_obj(v)
        if "Type" in obj and "Id" in obj and not isinstance(obj.get("UserData"), dict):
            obj["UserData"] = {}
        if "UserData" in obj and isinstance(obj["UserData"], dict):
            ud = obj["UserData"]
            iid = obj.get("Id") or str(uuid.uuid4())
            ud.setdefault("Key", iid)
            ud.setdefault("ItemId", iid)
            ud.setdefault("PlaybackPositionTicks", 0)
            ud.setdefault("PlayCount", 0)
            ud.setdefault("IsFavorite", False)
            ud.setdefault("Played", False)
    elif isinstance(obj, list):
        for item in obj:
            _rewrite_out_obj(item)
    return obj

def _rewrite_in_obj(obj):
    if isinstance(obj, dict):
        for k, v in obj.items():
            if isinstance(v, str):
                obj[k] = _UUID_RE.sub(lambda m: _from_jf_uuid(m.group(0)), v)
            elif isinstance(v, (dict, list)):
                _rewrite_in_obj(v)
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            if isinstance(v, str):
                obj[i] = _UUID_RE.sub(lambda m: _from_jf_uuid(m.group(0)), v)
            elif isinstance(v, (dict, list)):
                _rewrite_in_obj(v)
    return obj

@app.middleware("http")
async def startup_readiness_gate(request: Request, call_next):
    if not getattr(app.state, "server_ready", False):
        p = request.url.path
        if not p.startswith(("/admin", "/System/Ping", "/Moonfin/Ping", "/Moonfin/ping")):
            return Response(
                content=json.dumps({"detail": "Server warming caches, please wait..."}),
                status_code=503,
                headers={"Retry-After": "3", "Cache-Control": "no-store"},
                media_type="application/json"
            )
    return await call_next(request)

@app.middleware("http")
async def universal_client_uuid_middleware(request: Request, call_next):
    path = request.url.path
    if path.startswith(("/admin", "/Moonfin", "/Videos/", "/proxy/")):
        return await call_next(request)
    auth_hdr = (request.headers.get("X-Emby-Authorization") or request.headers.get("Authorization") or "").lower()
    ua_hdr = (request.headers.get("User-Agent") or "").lower()
    is_moonfin = ("moonfin" in auth_hdr) or ("moonfin" in ua_hdr)
    if is_moonfin:
        return await call_next(request)

    if _UUID_TO_RAW:
        new_path = _UUID_RE.sub(lambda m: _from_jf_uuid(m.group(0)), path)
        if new_path != path:
            request.scope["path"] = new_path
            request.scope["raw_path"] = new_path.encode("utf-8")
        qs = request.scope.get("query_string", b"").decode("utf-8", "ignore")
        if qs and "-" in qs:
            new_qs = _UUID_RE.sub(lambda m: _from_jf_uuid(m.group(0)), qs)
            if new_qs != qs:
                request.scope["query_string"] = new_qs.encode("utf-8")
        if request.method in ("POST", "PUT") and "application/json" in (request.headers.get("content-type") or ""):
            raw_b = await request.body()
            if raw_b and b"-" in raw_b:
                try:
                    jb = _rewrite_in_obj(json.loads(raw_b))
                    new_b = json.dumps(jb).encode("utf-8")
                    async def _receive():
                        return {"type": "http.request", "body": new_b, "more_body": False}
                    request._receive = _receive
                except Exception:
                    pass

    resp = await call_next(request)
    ct = resp.headers.get("content-type", "")
    if "application/json" in ct:
        chunks = [chunk async for chunk in resp.body_iterator]
        body_bytes = b"".join(chunks)
        try:
            data = _rewrite_out_obj(json.loads(body_bytes))
            out_bytes = json.dumps(data, separators=(",", ":")).encode("utf-8")
            hdrs = {k: v for k, v in resp.headers.items() if k.lower() != "content-length"}
            return Response(content=out_bytes, status_code=resp.status_code, headers=hdrs, media_type="application/json")
        except Exception:
            hdrs = {k: v for k, v in resp.headers.items() if k.lower() != "content-length"}
            return Response(content=body_bytes, status_code=resp.status_code, headers=hdrs, media_type=ct)
    return resp

from starlette.middleware.gzip import GZipMiddleware
from fastapi.middleware.cors import CORSMiddleware
app.add_middleware(GZipMiddleware, minimum_size=1000)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["Content-Range", "Accept-Ranges", "Content-Length", "Content-Type"],
)
from starlette.routing import Match as _RouteMatch

@app.middleware("http")
async def case_insensitive_route_middleware(request: Request, call_next):
    raw_p = request.scope.get("path", "")
    if raw_p and raw_p != "/" and not raw_p.startswith(("/admin", "/Videos/", "/proxy/")):
        matched = False
        for route in app.routes:
            m, _ = route.matches(request.scope)
            if m == _RouteMatch.FULL:
                matched = True
                break
        if not matched:
            low_p = raw_p.lower()
            if low_p.startswith("/emby/"):
                low_p = low_p[5:]
            for route in app.routes:
                rp = getattr(route, "path", "")
                if rp and rp.lower() == low_p:
                    request.scope["path"] = rp
                    request.scope["raw_path"] = rp.encode("utf-8")
                    matched = True
                    break
            if not matched:
                # Normalize segmented paths like /users/{id}/items or /items/{id}/images/primary
                segs = raw_p.split("/")
                for route in app.routes:
                    rp = getattr(route, "path", "")
                    rsegs = rp.split("/") if rp else []
                    if len(segs) == len(rsegs):
                        ok = True
                        new_segs = []
                        for s_in, s_rt in zip(segs, rsegs):
                            if s_rt.startswith("{") and s_rt.endswith("}"):
                                new_segs.append(s_in)
                            elif s_in.lower() == s_rt.lower():
                                new_segs.append(s_rt)
                            else:
                                ok = False
                                break
                        if ok:
                            fixed_p = "/".join(new_segs)
                            request.scope["path"] = fixed_p
                            request.scope["raw_path"] = fixed_p.encode("utf-8")
                            break
    return await call_next(request)

app.include_router(admin_ui.router)
app.include_router(dvr.router)
app.include_router(siriusxm.router)

def _infer_device_type(request: Request, explicit: str = "") -> str:
    ev = (explicit or "").strip().lower()
    if ev in ("mobile", "ios", "android", "phone", "tablet"):
        return "mobile"
    if ev in ("desktop", "web"):
        return "desktop"
    if ev == "tv":
        return "tv"
    ua = ((request.headers.get("X-Emby-Authorization") or request.headers.get("Authorization") or "") + " " + (request.headers.get("User-Agent") or "")).lower()
    if any(k in ua for k in ("android tv", "googletv", "google tv", "smarttv", "smart tv", "tizen", "webos", "firetv", "aft", "shield", "homatics", "box", "appletv", "apple tv", "tvos", "roku")):
        return "tv"
    if any(k in ua for k in ("mobile", "iphone", "ipad", "ios", "phone")) or ("android" in ua and "tv" not in ua):
        return "mobile"
    if "electron" in ua or "windows" in ua or "macintosh" in ua or ("mozilla" in ua and "android" not in ua):
        return "desktop"
    return "tv"

@app.get("/Moonfin/Settings/Profile/{device_type}")
async def get_moonfin_profile_direct(request: Request, device_type: str = "global"):
    try:
        session = get_session(request)
    except Exception:
        s_disk = load_json(SESSIONS_FILE)
        session = next(iter(s_disk.values()), None) if isinstance(s_disk, dict) else None
        if not session:
            return Response(status_code=404)
    return admin_ui.resolve_settings_for_user(session["user_id"], _infer_device_type(request, device_type))


_boot_cfg = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, {})
DISPATCHARR_URL = (_boot_cfg.get("dispatcharrUrl") or os.getenv("DISPATCHARR_URL") or "").strip().rstrip("/")
if _boot_cfg.get("dispatcharrApiKey"):
    os.environ["DISPATCHARR_API_KEY"] = _boot_cfg["dispatcharrApiKey"].strip()

@app.get("/")
async def root_setup_redirect(request: Request):
    if not admin_ui.is_lan_request(request):
        raise HTTPException(status_code=404, detail="Not Found")
    return RedirectResponse(url="/admin", status_code=302)
SERVER_ID = "d15047c4-0000-4000-8000-000000000001"

def _get_server_name() -> str:
    try:
        g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, {})
        if g.get("serverName"):
            return g["serverName"].strip()
    except Exception:
        pass
    return (os.getenv("SERVER_NAME") or "Moonfin Dispatcharr").strip()

def _get_server_broadcast_url() -> str:
    try:
        g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, {})
        if g.get("serverPublicUrl"):
            return g["serverPublicUrl"].strip().rstrip("/")
    except Exception:
        pass
    env_u = (os.getenv("SHIM_PUBLIC_URL") or "").strip().rstrip("/")
    if env_u:
        return env_u
    # Dynamic LAN IP detection fallback
    try:
        import socket
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        local_ip = s.getsockname()[0]
        s.close()
        return f"http://{local_ip}:8097"
    except Exception:
        return "http://localhost:8097"

LIVETV_VIEW_ID = "d15047c4-11b3-4000-8000-000000000002"
MOVIES_VIEW_ID = "d15047c4-00b1-4000-8000-000000000003"
SERIES_VIEW_ID = "d15047c4-53b1-4000-8000-000000000004"
TOP_MOVIES_VIEW_ID = "d15047c4-70b1-4000-8000-000000000006"
TOP_SERIES_VIEW_ID = "d15047c4-70b2-4000-8000-000000000007"

SETTINGS_FILE = "/data/moonbase_user_settings.json"
SESSIONS_FILE = "/data/sessions.json"
PLAYBACK_FILE = "/data/user_playback_state.json"

ACTIVE_WS = core.ACTIVE_WS
CHANNEL_CACHE = core.CHANNEL_CACHE
SERIES_INFO_CACHE = core.SERIES_INFO_CACHE
_UNPLAYED_MEM_CACHE = core.UNPLAYED_MEM_CACHE
_get_pb_mem = core.get_pb_mem
get_user_item_state = core.get_user_item_state
update_user_item_state = core.update_user_item_state
_norm_title_str = core.norm_title_str
_series_identity_key = core.series_identity_key
_record_active_stream = playback.record_active_stream
_broadcast_ws_user_data = playback.broadcast_ws_user_data
# (CHANNEL_CACHE, ACTIVE_WS, SERIES_INFO_CACHE mapped to core.py)
# CHANNEL_CACHE = {}
ACTIVE_WS = set()
_CHAN_LOCK = asyncio.Lock()
_CHAN_REFRESHING = set()
VOD_CACHE = {}
_VOD_LOCK = asyncio.Lock()
_SER_LOCK = asyncio.Lock()
SERIES_CACHE = {}
SERIES_INFO_CACHE = {}
EPG_CACHE = epg.EPG_CACHE
parse_xmltv_time = epg.parse_xmltv_time
strip_ns = epg.strip_ns
parse_xmltv_program = epg.parse_xmltv_program
CACHE_TTL = 3600

def load_json(path):
    if os.path.exists(path):
        try:
            with open(path, "r") as f:
                return json.load(f)
        except Exception:
            return {}
    return {}

def save_json(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        json.dump(data, f, indent=2)

def extract_token(request: Request):
    token = request.headers.get("x-emby-token") or request.headers.get("x-mediabrowser-token")
    if not token:
        auth = request.headers.get("x-emby-authorization") or request.headers.get("authorization") or ""
        match = re.search(r'Token="([^"]+)"', auth, re.I)
        if match:
            token = match.group(1)
    if not token:
        token = request.query_params.get("api_key") or request.query_params.get("ApiKey")
    return token

def get_session(request: Request):
    sessions = load_json(SESSIONS_FILE)
    token = extract_token(request)
    session = sessions.get(token)
    if not session:
        if sessions:
            return list(sessions.values())[-1]
        raise HTTPException(status_code=401, detail="Unauthorized")
    return session

# (Playback memory & item state functions moved to core.py)
# (XMLTV parsing functions moved to epg.py)

# ---------------------------------------------------------
# 1. SERVER DISCOVERY, PING & PLAYBACK REPORTING
# ---------------------------------------------------------
# (System, Ping, Plugins & Capabilities moved to routers/auth_system.py)
_get_public_base = core.get_public_base
# (Favorites endpoints moved to routers/playback.py)
# (Authentication & Users endpoints moved to routers/auth_system.py)
# ---------------------------------------------------------
# (Moonbase Plugins, Settings, TMDB, Themes, Seerr & UserViews moved to routers/moonbase.py)
_infer_device_type = moonbase.infer_device_type
_get_tmdb_key = moonbase.get_tmdb_key
_tmdb_get = moonbase.tmdb_get
_match_tmdb_to_library = moonbase.match_tmdb_to_library
_ensure_tmdb_index = moonbase._ensure_tmdb_index
_tmdb_best_match = moonbase.tmdb_best_match
_clean_search_query = moonbase.clean_search_query

# (Live TV builders & /LiveTv/Info moved to routers/livetv.py)
fetch_dispatcharr_channels = livetv.fetch_dispatcharr_channels

# ---------------------------------------------------------
# (Dispatcharr Scrapers & Parsers moved to sync_worker.py)
# ---------------------------------------------------------
VOD_CACHE = sync_worker.VOD_CACHE
SERIES_CACHE = sync_worker.SERIES_CACHE
fetch_dispatcharr_vod = sync_worker.fetch_dispatcharr_vod
fetch_dispatcharr_series = sync_worker.fetch_dispatcharr_series
_build_version_label = sync_worker._build_version_label
_hydrate_series_sqlite_sync = sync_worker._hydrate_series_sqlite_sync
fetch_series_detail = sync_worker.fetch_series_detail
_fetch_series_detail_locked = sync_worker._fetch_series_detail_locked
_apply_episode_unplayed_badges = sync_worker._apply_episode_unplayed_badges
_get_series_counts = sync_worker._get_series_counts
_get_series_unplayed_count = sync_worker._get_series_unplayed_count
attach_user_data = sync_worker.attach_user_data
prewarm_channel_logos = sync_worker.prewarm_channel_logos

# (Image caching, badge overlays & endpoints moved to routers/images.py)
get_item_image = images.get_item_image

# (Live TV endpoints moved to routers/livetv.py)
filter_allowed_channels = livetv.filter_allowed_channels
_refresh_channels_bg = livetv._refresh_channels_bg

# ---------------------------------------------------------
# (VOD Library, Items & PlaybackInfo moved to routers/library.py)
# ---------------------------------------------------------
build_media_sources = library.build_media_sources
_attach_episode_chapters = library._attach_episode_chapters
_enrich_item_full_tmdb = library._enrich_item_full_tmdb
_get_tmdb_top_settings = library._get_tmdb_top_settings

# ---------------------------------------------------------
# (Subtitles, Metadata Editor & Remote Images moved to routers/subtitles.py)
# ---------------------------------------------------------
_find_item_any_cache = subtitles._find_item_any_cache
_save_item_everywhere = subtitles._save_item_everywhere

# ---------------------------------------------------------
# (Credits Detection & MediaSegments moved to sync_worker.py)
# ---------------------------------------------------------
_CREDITS_CACHE_FILE = sync_worker._CREDITS_CACHE_FILE
_CREDITS_MEM = sync_worker._CREDITS_MEM
_CREDITS_SCANNING = sync_worker._CREDITS_SCANNING
_bg_detect_episode_credits = sync_worker._bg_detect_episode_credits
_resolve_vod_or_ep_url = sync_worker._resolve_vod_or_ep_url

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
    if eff_id.startswith("vod_"):
        vid = eff_id.replace("vod_", "")
        _, vod_by_id = await fetch_dispatcharr_vod(session)
        it = vod_by_id.get(eff_id) or {}
        ext = it.get("_ContainerExt") or it.get("Container") or "mp4"
        dur_s = int((it.get("RunTimeTicks") or 7200 * 10_000_000) / 10_000_000)
        return f"{DISPATCHARR_URL}/movie/{session['username']}/{session['password']}/{vid}.{ext}", max(dur_s, 600)
    eid = eff_id.replace("ep_", "")
    ext = ""
    dur_s = 3600
    for cached in SERIES_INFO_CACHE.values():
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
    return f"{DISPATCHARR_URL}/series/{session['username']}/{session['password']}/{eid}.{ext or 'mkv'}", max(dur_s, 600)

_HLS_PROCS = {}
_HLS_LOCKS = {}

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
    v_tags_h = getattr(app.state, "vid_meta_cache", {}).get(eff_id) or []
    v_upper = [str(t).upper() for t in v_tags_h]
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
                vcache = getattr(app.state, "vid_meta_cache", None)
                if vcache is None:
                    vcache = {}
                    app.state.vid_meta_cache = vcache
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

@app.get("/Videos/{item_id}/master.m3u8")
@app.get("/Videos/{item_id}/main.m3u8")
async def stream_vod_hls_playlist(request: Request, item_id: str):
    session = get_session(request)
    token_q = extract_token(request) or ""
    ms_id = (request.query_params.get("MediaSourceId") or request.query_params.get("mediaSourceId") or "").strip()
    eff_id = ms_id if ms_id.startswith(("vod_", "ep_")) else item_id
    target_url_p, dur_s = await _resolve_vod_or_ep_url(session, eff_id)
    dur_cache = getattr(app.state, "exact_dur_cache", None)
    if dur_cache is None:
        dur_cache = {}
        app.state.exact_dur_cache = dur_cache
    if eff_id in dur_cache:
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

@app.get("/Videos/{item_id}/hls_seg/{seg_idx}.ts")
async def stream_vod_hls_segment(request: Request, item_id: str, seg_idx: int):
    session = get_session(request)
    ms_id = (request.query_params.get("MediaSourceId") or request.query_params.get("mediaSourceId") or "").strip()
    eff_id = ms_id if ms_id.startswith(("vod_", "ep_")) else item_id
    seg_file = await _ensure_continuous_hls(session, eff_id, seg_idx)
    if seg_file == "__EOF__":
        null_ts = (b"\x47\x1f\xff\x10" + (b"\xff" * 184)) * 4
        return Response(content=null_ts, media_type="video/mp2t", headers={"Cache-Control": "public, max-age=3600"})
    if os.path.exists(seg_file) and os.path.getsize(seg_file) > 0:
        return Response(content=open(seg_file, "rb").read(), media_type="video/mp2t", headers={"Cache-Control": "public, max-age=3600"})
    return Response(status_code=404)

@app.get("/Videos/{item_id}/stream")
@app.get("/Videos/{item_id}/stream.{ext}")
async def stream_video_generic(request: Request, item_id: str, ext: str = "mp4"):
    if item_id.startswith("rec_"):
        return await dvr.proxy_recording_stream(request, item_id)
    session = get_session(request)
    ms_id = (request.query_params.get("MediaSourceId") or request.query_params.get("mediaSourceId") or "").strip()
    eff_id = ms_id if ms_id.startswith(("vod_", "ep_", "live_")) else item_id
    if eff_id.startswith("vod_"):
        vid = eff_id.replace("vod_", "")
        _, vod_by_id = await fetch_dispatcharr_vod(session)
        real_ext = vod_by_id.get(eff_id, {}).get("_ContainerExt") or vod_by_id.get(eff_id, {}).get("Container", ext) or "mp4"
        target_url = f"{DISPATCHARR_URL}/movie/{session['username']}/{session['password']}/{vid}.{real_ext}"
        if request.query_params.get("remux_aac") == "1":
            return await _stream_remux_fmp4(request, target_url)
        return await _stream_with_range(request, target_url, "video/mp4")
    elif eff_id.startswith("ep_"):
        eid = eff_id.replace("ep_", "")
        real_ext = ""
        for cached in SERIES_INFO_CACHE.values():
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
        target_url = f"{DISPATCHARR_URL}/series/{session['username']}/{session['password']}/{eid}.{real_ext}"
        if request.query_params.get("remux_aac") == "1":
            return await _stream_remux_fmp4(request, target_url)
        return await _stream_with_range(request, target_url, mime_guess)
    else:
        sid = eff_id.replace("live_", "")
        uname = session.get("username", "")
        chans = (CHANNEL_CACHE.get(uname) or {}).get("items") or []
        target_ch = next((c for c in chans if c.get("Id") == f"live_{sid}"), None)
        if target_ch and siriusxm.is_sxm_channel(target_ch):
            ch_name = target_ch.get("Name", "SiriusXM")
            ch_num = str(target_ch.get("ChannelNumber") or "")
            return await siriusxm.stream_live_visualizer(request, session, sid, ch_name, ch_num)
        target_url = f"{DISPATCHARR_URL}/live/{session['username']}/{session['password']}/{sid}.ts"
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
                sess_c = get_session(request)
                _record_active_stream(request, sess_c, "", stopped=True)
            except Exception:
                pass
    hdrs = {"X-Accel-Buffering": "no", "Cache-Control": "no-cache, no-store, must-revalidate"}
    return StreamingResponse(stream_bytes(), headers=hdrs, media_type="video/mp2t")

@app.get("/proxy/live/{stream_id}.ts")
async def proxy_live_stream(request: Request, stream_id: str):
    session = get_session(request)
    _record_active_stream(request, session, f"live_{stream_id}")
    uname = session.get("username", "")
    chans = (CHANNEL_CACHE.get(uname) or {}).get("items") or []
    target_ch = next((c for c in chans if c.get("Id") == f"live_{stream_id}"), None)
    if target_ch and siriusxm.is_sxm_channel(target_ch):
        ch_name = target_ch.get("Name", "SiriusXM")
        ch_num = str(target_ch.get("ChannelNumber") or "")
        return await siriusxm.stream_live_visualizer(request, session, stream_id, ch_name, ch_num)
    target_url = f"{DISPATCHARR_URL}/live/{session['username']}/{session['password']}/{stream_id}.ts"
    return await _stream_live_ts(request, target_url)

_RANGE_CLIENT = httpx.AsyncClient(timeout=httpx.Timeout(connect=15.0, read=180.0, write=15.0, pool=15.0), follow_redirects=True, limits=httpx.Limits(max_connections=20, max_keepalive_connections=0))
_ACTIVE_VOD_CONNS = {}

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
    print(f"[RANGE PROXY] status={r.status_code} cl={r.headers.get('content-length')} cr={r.headers.get('content-range')} url={target_url[:65]}")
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

@app.get("/proxy/vod/{vod_id}.{ext}")
async def proxy_vod_stream(request: Request, vod_id: str, ext: str = "mp4"):
    session = get_session(request)
    target_url = f"{DISPATCHARR_URL}/movie/{session['username']}/{session['password']}/{vod_id}.{ext}"
    return await _stream_with_range(request, target_url, "video/mp4")

@app.get("/proxy/series/{ep_id}.{ext}")
async def proxy_series_stream(request: Request, ep_id: str, ext: str = "mp4"):
    session = get_session(request)
    target_url = f"{DISPATCHARR_URL}/series/{session['username']}/{session['password']}/{ep_id}.{ext}"
    return await _stream_with_range(request, target_url, "video/mp4")


# ---------------------------------------------------------
# (SQLite User Sync moved to sync_worker.py)
# ---------------------------------------------------------
sync_user_to_sqlite = sync_worker.sync_user_to_sqlite

@app.websocket("/socket")
async def jellyfin_websocket(websocket: WebSocket):
    await websocket.accept()
    ACTIVE_WS.add(websocket)
    try:
        while True:
            await websocket.receive_text()
    except Exception:
        pass

# (Search, Continue Watching & Next Up moved to routers/items.py)
_resolve_item_runtime_ticks = items.resolve_item_runtime_ticks
_attach_home_backdrops = items.attach_home_backdrops

# ---------------------------------------------------------
# (Sync Worker, Cron, Snapshot & Prewarm moved to sync_worker.py)
# ---------------------------------------------------------
force_full_dispatcharr_sync = sync_worker.force_full_dispatcharr_sync
_cron_match_field = sync_worker._cron_match_field
cron_matches_now = sync_worker.cron_matches_now
_periodic_dispatcharr_sync_loop = sync_worker._periodic_dispatcharr_sync_loop
_prewarm_tmdb_rows = sync_worker._prewarm_tmdb_rows
_save_ram_snapshot_sync = sync_worker._save_ram_snapshot_sync
_hydrate_caches_from_sqlite_sync = sync_worker._hydrate_caches_from_sqlite_sync

def init_all_router_hooks():
    sync_worker.init_sync_worker(app)
    playback.init_playback_hooks(
        find_item_fn=subtitles._find_item_any_cache,
        fetch_series_detail_fn=sync_worker.fetch_series_detail,
        detect_credits_fn=sync_worker._bg_detect_episode_credits,
        credits_mem=sync_worker._CREDITS_MEM
    )
    livetv.init_livetv_hooks(
        app=app,
        attach_user_data_fn=sync_worker.attach_user_data,
        prewarm_logos_fn=sync_worker.prewarm_channel_logos
    )
    moonbase.init_moonbase_hooks(
        sync_user_fn=sync_worker.sync_user_to_sqlite
    )
    items.init_items_hooks(
        app=app,
        sync_user_fn=sync_worker.sync_user_to_sqlite,
        fetch_series_detail_fn=sync_worker.fetch_series_detail,
        fetch_vod_fn=sync_worker.fetch_dispatcharr_vod,
        fetch_series_fn=sync_worker.fetch_dispatcharr_series,
        get_series_unplayed_count_fn=sync_worker._get_series_unplayed_count,
        apply_episode_unplayed_badges_fn=sync_worker._apply_episode_unplayed_badges
    )
    library.init_library_hooks(
        app=app,
        fetch_vod_fn=sync_worker.fetch_dispatcharr_vod,
        fetch_series_fn=sync_worker.fetch_dispatcharr_series,
        fetch_channels_fn=livetv.fetch_dispatcharr_channels,
        fetch_series_detail_fn=sync_worker.fetch_series_detail,
        attach_user_data_fn=sync_worker.attach_user_data,
        find_item_any_cache_fn=subtitles._find_item_any_cache,
        build_genre_catalog_fn=library._build_genre_catalog,
        get_genres_fn=library.get_genres,
        detect_credits_fn=sync_worker._bg_detect_episode_credits,
        resolve_runtime_ticks_fn=items.resolve_item_runtime_ticks,
        from_jf_uuid_fn=_from_jf_uuid,
        dispatcharr_url=DISPATCHARR_URL,
        vod_cache=sync_worker.VOD_CACHE,
        series_cache=sync_worker.SERIES_CACHE,
        series_info_cache=core.SERIES_INFO_CACHE,
        channel_cache=core.CHANNEL_CACHE,
        credits_mem=sync_worker._CREDITS_MEM,
        credits_scanning=sync_worker._CREDITS_SCANNING
    )
    images.init_images_hooks(
        img_cache_dir=IMG_CACHE_DIR,
        fetch_vod_fn=sync_worker.fetch_dispatcharr_vod,
        fetch_series_fn=sync_worker.fetch_dispatcharr_series,
        fetch_channels_fn=sync_worker.fetch_dispatcharr_channels,
        vod_cache=sync_worker.VOD_CACHE,
        series_cache=sync_worker.SERIES_CACHE,
        series_info_cache=core.SERIES_INFO_CACHE,
        get_series_unplayed_count_fn=sync_worker._get_series_unplayed_count,
        curated_400_mem=library._CURATED_400_MEM,
        tmdb_cache=moonbase._TMDB_CACHE,
        build_genre_catalog_fn=library._build_genre_catalog,
        tmdb_get_fn=moonbase.tmdb_get,
        tmdb_best_match_fn=moonbase.tmdb_best_match,
    )
    subtitles.init_subtitles_hooks(
        app=app,
        fetch_vod_fn=sync_worker.fetch_dispatcharr_vod,
        fetch_series_fn=sync_worker.fetch_dispatcharr_series,
        fetch_series_detail_locked_fn=sync_worker._fetch_series_detail_locked,
        enrich_item_full_tmdb_fn=library._enrich_item_full_tmdb,
        vod_cache=sync_worker.VOD_CACHE,
        series_cache=sync_worker.SERIES_CACHE,
        series_info_cache=core.SERIES_INFO_CACHE,
        img_cache_dir=IMG_CACHE_DIR
    )

init_all_router_hooks()

@app.on_event("startup")
async def _start_periodic_sync():
    init_all_router_hooks()
    await sync_worker._start_periodic_sync()

@app.on_event("startup")
async def _on_startup_prewarm():
    await sync_worker.on_startup_prewarm(app)

# --- Genres Implementation for Moonfin & Jellyfin Clients ---
import hashlib

_GENRE_CACHE = {"ts": 0, "genres": [], "by_id": {}, "by_name": {}}

# Filter out obvious non-genre IPTV provider categories
_EXCLUDED_GENRE_TAGS = {
    "4k movies", "4k series", "unlabeled movies", "unlabeled series",
    "amazon prime video", "netflix", "apple tv+", "disney+", "hulu",
    "paramount+", "peacock", "max", "general"
}

# ---------------------------------------------------------
# (Genre endpoints moved to routers/library.py)
# ---------------------------------------------------------
_build_genre_catalog = library._build_genre_catalog
get_genres = library.get_genres
get_single_genre = library.get_single_genre
