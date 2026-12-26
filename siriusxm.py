import os, re, time, json, uuid, hashlib, unicodedata, asyncio as _aio, httpx
from collections import deque
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from fastapi import APIRouter, Request, Response, Query
from fastapi.responses import StreamingResponse, JSONResponse
import admin_ui

router = APIRouter()
MUSIC_VIEW_ID = "d15047c4-a0d1-4000-8000-000000000005"
def auto_reload_enabled() -> bool:
    g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG)
    return bool(g.get("sxmAutoReloadOnSongChange", True))

def get_song_delay_sec() -> float:
    g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG)
    try:
        return max(0.0, float(g.get("sxmSongDelaySec") if g.get("sxmSongDelaySec") is not None else 55.0))
    except Exception:
        return 55.0
ARTIST_COVER_FILE = "/data/sxm_artist_covers.json"

_SXM_NP_CACHE = {}
_SXM_DIR_CACHE = {"ts": 0.0, "by_name": {}, "by_num": {}, "slugs": set(), "meta": {}}
_SLUG_MEM = {}
_ARTIST_COVER = admin_ui.load_json(ARTIST_COVER_FILE, {})
_LYRICS_CACHE = {}
_AUDIO_HUBS = {}
_HUB_LOCK = _aio.Lock()

def is_enabled() -> bool:
    g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG)
    return bool(g.get("enableSiriusXmMusic", True))

def is_sxm_channel(ch: dict) -> bool:
    blob = f"{ch.get('Name', '')} {ch.get('_CategoryName', '')}".lower()
    return ("sirius" in blob or "sxm" in blob)

def clean_station_name(name: str) -> str:
    s = re.sub(r"^\s*Radio:\s*", "", name or "SiriusXM", flags=re.I).strip()
    s = re.sub(r"^\s*(?:US|CA|UK|EN)\s*[-:|/]\s*", "", s, flags=re.I).strip()
    return s or "SiriusXM"

def _ascii_fold(s: str) -> str:
    return unicodedata.normalize("NFKD", s or "").encode("ascii", "ignore").decode("ascii")

def _norm_key(name: str) -> str:
    s = _ascii_fold(clean_station_name(name))
    s = re.sub(r"\b(?:sirius\s*xm|sirius|sxm)\b", " ", s, flags=re.I)
    s = re.sub(r"^\s*(?:ch(?:annel)?\s*)?\d{1,3}\s*[-:|]\s*", "", s, flags=re.I)
    s = re.sub(r"\s*[\(\[].*?[\)\]]\s*", " ", s)
    return re.sub(r"[^a-z0-9]+", "", s.lower())

def _extract_sxm_ch_num(name: str) -> str:
    m = re.search(r"(?:^|\b)(?:ch(?:annel)?\s*)(\d{1,3})\b", name or "", flags=re.I)
    if m:
        return str(int(m.group(1)))
    m2 = re.match(r"^\s*(?:Radio:\s*)?(?:sirius\s*xm|sirius|sxm)?\s*[-:|]?\s*(\d{1,3})\s*[-:|]\s*", name or "", flags=re.I)
    if m2:
        return str(int(m2.group(1)))
    return ""

async def _ensure_station_dir(cl: httpx.AsyncClient):
    now_t = time.time()
    if _SXM_DIR_CACHE["slugs"] and (now_t - _SXM_DIR_CACHE["ts"]) < 21600:
        return
    try:
        r = await cl.get("https://xmplaylist.com/api/station")
        if r.status_code == 200:
            raw = r.json()
            rows = raw.get("results") if isinstance(raw, dict) else raw
            if isinstance(rows, list) and rows:
                by_name, by_num, slugs, meta = {}, {}, set(), {}
                for st in rows:
                    if not isinstance(st, dict):
                        continue
                    slug = str(st.get("slug") or st.get("deeplink") or "").strip().lower()
                    if not slug:
                        continue
                    slugs.add(slug)
                    meta[slug] = {
                        "name": (st.get("name") or "").strip(),
                        "short": (st.get("shortDescription") or "").strip(),
                        "long": (st.get("longDescription") or "").strip(),
                        "genres": [str(g).title() for g in (st.get("genres") or []) if g],
                        "imageUrl": (st.get("imageUrl") or "").strip()
                    }
                    by_name[slug] = slug
                    nm = str(st.get("name") or "").strip()
                    if nm:
                        nk = _norm_key(nm)
                        if nk:
                            by_name[nk] = slug
                            if nk.startswith("the"):
                                by_name.setdefault(nk[3:], slug)
                        full_nk = re.sub(r"[^a-z0-9]+", "", _ascii_fold(nm).lower())
                        if full_nk:
                            by_name[full_nk] = slug
                    num = st.get("number")
                    if num is not None and str(num).isdigit():
                        by_num[str(int(num))] = slug
                _SXM_DIR_CACHE.update({"ts": now_t, "by_name": by_name, "by_num": by_num, "slugs": slugs, "meta": meta})
    except Exception:
        pass

def _slug_candidates(station_name: str, ch_num: str = "") -> list:
    st_name = clean_station_name(station_name)
    nk = _norm_key(st_name)
    raw_slug = re.sub(r"[^a-z0-9]+", "", _ascii_fold(st_name).lower())
    mem = _SLUG_MEM.get(nk or raw_slug)
    if mem:
        return [mem]
    cands = []
    for k in (nk, (nk[3:] if nk.startswith("the") else ""), raw_slug):
        if k and k in _SXM_DIR_CACHE["by_name"]:
            s = _SXM_DIR_CACHE["by_name"][k]
            if s not in cands:
                cands.append(s)
    num_hit = _extract_sxm_ch_num(station_name) or (str(int(ch_num)) if str(ch_num).isdigit() and int(ch_num) < 500 else "")
    if num_hit and num_hit in _SXM_DIR_CACHE["by_num"]:
        s = _SXM_DIR_CACHE["by_num"][num_hit]
        if s not in cands:
            cands.append(s)
    if _SXM_DIR_CACHE["slugs"]:
        for k in (nk, (nk[3:] if nk.startswith("the") else "")):
            if k and k not in cands:
                cands.append(k)
        return cands[:2] if cands else []
    for cand in (nk, (nk[3:] if nk.startswith("the") else ""), raw_slug):
        if cand and cand not in cands:
            cands.append(cand)
    return cands[:2]

async def _fetch_np_with_client(cl: httpx.AsyncClient, station_name: str, ch_num: str = "") -> dict:
    st_name = clean_station_name(station_name)
    cache_k = _norm_key(st_name) or re.sub(r"[^a-z0-9]+", "", _ascii_fold(st_name).lower())
    if not cache_k:
        return {}
    now_t = time.time()
    cached = _SXM_NP_CACHE.get(cache_k)
    if cached and (now_t - cached["ts"]) < cached.get("ttl", 15):
        return cached["data"]
    await _ensure_station_dir(cl)
    cands = _slug_candidates(station_name, ch_num)
    if not cands:
        _SXM_NP_CACHE[cache_k] = {"ts": now_t, "ttl": 3600, "data": {}}
        return {}
    info = {}
    ttl = 120
    for slug in cands:
        try:
            r = await cl.get(f"https://xmplaylist.com/api/station/{slug}")
            if r.status_code == 200:
                res = (r.json() or {}).get("results") or []
                if res and isinstance(res[0], dict):
                    tr = res[0].get("track") or {}
                    sp = res[0].get("spotify") or {}
                    st_m = _SXM_DIR_CACHE["meta"].get(slug) or {}
                    title = (tr.get("title") or "").strip()
                    artists = [a.strip() for a in (tr.get("artists") or []) if a and a.strip()]
                    cover = (
                        sp.get("albumImageLarge")
                        or sp.get("albumImageMedium")
                        or sp.get("albumImageSmall")
                        or sp.get("cover")
                        or st_m.get("imageUrl")
                        or ""
                    )
                    started_at = (res[0].get("timestamp") or "").strip()
                    if title:
                        info = {"title": title, "artists": artists, "cover": cover, "slug": slug, "st_meta": st_m, "started_at": started_at}
                        _SLUG_MEM[cache_k] = slug
                        ttl = 15
                        for a in artists:
                            if cover:
                                _ARTIST_COVER[f"sxmart_{re.sub(r'[^a-z0-9]+', '_', a.lower())}"] = cover
                        break
        except Exception:
            pass
    _SXM_NP_CACHE[cache_k] = {"ts": now_t, "ttl": ttl, "data": info}
    return info

async def get_now_playing(station_name: str, ch_num: str = "") -> dict:
    async with httpx.AsyncClient(timeout=4.0, follow_redirects=True, headers={"User-Agent": "Mozilla/5.0"}) as cl:
        return await _fetch_np_with_client(cl, station_name, ch_num)

async def warm_now_playing(channels: list) -> dict:
    out = {}
    if not channels:
        return out
    now_t = time.time()
    todo = []
    for ch in channels:
        st_name = clean_station_name(ch.get("Name") or "")
        ck = _norm_key(st_name) or re.sub(r"[^a-z0-9]+", "", _ascii_fold(st_name).lower())
        cached = _SXM_NP_CACHE.get(ck)
        if cached and (now_t - cached["ts"]) < cached.get("ttl", 15):
            out[ch["Id"]] = cached["data"]
        else:
            todo.append(ch)
    if todo:
        sem = _aio.Semaphore(20)
        async with httpx.AsyncClient(timeout=3.5, follow_redirects=True, headers={"User-Agent": "Mozilla/5.0"}) as cl:
            await _ensure_station_dir(cl)
            async def _one(c):
                async with sem:
                    out[c["Id"]] = await _fetch_np_with_client(cl, c.get("Name") or "", c.get("ChannelNumber") or "")
            try:
                await _aio.wait_for(_aio.gather(*(_one(c) for c in todo), return_exceptions=True), timeout=8.0)
            except Exception:
                pass
    return out

def get_artist_cover(artist_id: str) -> str:
    return _ARTIST_COVER.get(artist_id, "")

def _extract_meta(ch: dict, np_info: dict = None):
    st_name = clean_station_name(ch.get("Name") or "SiriusXM")
    cp = ch.get("CurrentProgram") or {}
    epg_desc = (cp.get("_RawTitle") or cp.get("Name") or "").strip()
    epg_sub = (cp.get("EpisodeTitle") or "").strip()
    epg_ov = (cp.get("Overview") or "").strip()
    ck = _norm_key(st_name) or re.sub(r"[^a-z0-9]+", "", _ascii_fold(st_name).lower())
    np = np_info if np_info is not None else ((_SXM_NP_CACHE.get(ck) or {}).get("data") or {})
    st_m = np.get("st_meta") or _SXM_DIR_CACHE["meta"].get(np.get("slug") or "") or {}
    song_title = (np.get("title") or "").strip()
    artists = np.get("artists") or ([epg_sub] if epg_sub else ([epg_desc] if epg_desc and epg_desc.lower() != st_name.lower() else ["SiriusXM"]))
    artist_line = ", ".join(artists)
    cover_url = np.get("cover") or st_m.get("imageUrl") or ch.get("_LogoUrl") or ""
    if not epg_ov and st_m.get("short"):
        epg_ov = st_m["short"]
    genres = st_m.get("genres") or ["SiriusXM", "Live Radio"]
    started_at = np.get("started_at") or ""
    return st_name, epg_desc, epg_ov, song_title, artists, artist_line, cover_url, genres, started_at

def _fmt_dur_and_end(started_at: str, dur_sec: float) -> str:
    if not dur_sec or dur_sec <= 0:
        return ""
    tot_s = int(round(dur_sec))
    m, s = divmod(tot_s, 60)
    h, m = divmod(m, 60)
    len_str = f"{h}:{m:02d}:{s:02d}" if h else f"{m}:{s:02d}"
    return f"Length: {len_str}"

async def _fetch_song_meta_and_lyrics(artist: str, title: str) -> tuple[list, float]:
    if not title or title.lower() in ("siriusxm", "commercial", "ad"):
        return [], 0.0
    ck = (artist.strip().lower(), title.strip().lower())
    now_t = time.time()
    cached = _LYRICS_CACHE.get(ck)
    if cached and (now_t - cached["ts"]) < 86400:
        return cached["lines"], cached.get("duration", 0.0)
    if len(_LYRICS_CACHE) > 500:
        _LYRICS_CACHE.clear()
    clean_t = re.sub(r"\s*[\(\[].*?[\)\]]\s*", " ", title)
    clean_t = re.sub(r"\s*-\s*(?:remaster(?:ed)?|radio edit|live|explicit|clean|version).*$", "", clean_t, flags=re.I).strip()
    clean_a = re.split(r"\s*(?:,|&|feat\.?|ft\.?|x)\s*", artist, maxsplit=1, flags=re.I)[0].strip()
    lines = []
    dur_sec = 0.0
    try:
        async with httpx.AsyncClient(timeout=3.5, headers={"User-Agent": "MoonfinShim/1.0"}) as cl:
            rec = None
            r = await cl.get("https://lrclib.net/api/get", params={"artist_name": clean_a or artist, "track_name": title})
            if r.status_code == 200 and isinstance(r.json(), dict):
                rec = r.json()
            if not rec or (not rec.get("plainLyrics") and not rec.get("syncedLyrics") and not rec.get("instrumental")):
                r2 = await cl.get("https://lrclib.net/api/search", params={"track_name": clean_t or title, "artist_name": clean_a or artist})
                if r2.status_code == 200 and isinstance(r2.json(), list):
                    rec = next((x for x in r2.json() if isinstance(x, dict) and (x.get("plainLyrics") or x.get("syncedLyrics") or x.get("duration"))), None)
            if isinstance(rec, dict):
                try:
                    dur_sec = float(rec.get("duration") or 0.0)
                except Exception:
                    dur_sec = 0.0
                if rec.get("instrumental"):
                    lines = ["(Instrumental)"]
                elif rec.get("plainLyrics"):
                    lines = [ln.rstrip() for ln in str(rec["plainLyrics"]).splitlines()]
                elif rec.get("syncedLyrics"):
                    for ln in str(rec["syncedLyrics"]).splitlines():
                        txt = re.sub(r"^\[\d{1,2}:\d{2}(?:\.\d{1,3})?\]\s*", "", ln).strip()
                        if txt:
                            lines.append(txt)
            if dur_sec <= 0:
                try:
                    ir = await cl.get("https://itunes.apple.com/search", params={"term": f"{clean_a or artist} {clean_t or title}", "entity": "song", "limit": 1})
                    if ir.status_code == 200:
                        ires = (ir.json() or {}).get("results") or []
                        if ires and ires[0].get("trackTimeMillis"):
                            dur_sec = float(ires[0]["trackTimeMillis"]) / 1000.0
                except Exception:
                    pass
    except Exception:
        pass
    _LYRICS_CACHE[ck] = {"ts": now_t, "lines": lines, "duration": dur_sec}
    return lines, dur_sec

def channel_to_audio(ch: dict, server_id: str, np_info: dict = None) -> dict:
    sid = ch["Id"].replace("live_", "")
    sxm_id = f"sxm_{sid}"
    st_name, epg_desc, epg_ov, song_title, artists, artist_line, cover_url, genres, started_at = _extract_meta(ch, np_info)
    np_label = f"{song_title} — {artist_line}" if song_title else (epg_desc or st_name)
    ov_lines = [f"Station: {st_name}", f"Song: {song_title}" if song_title else f"Now Playing: {np_label}", f"Artist: {artist_line}"]
    if song_title:
        ck_l = ((artists[0] if artists else artist_line).strip().lower(), song_title.strip().lower())
        dur_cached = (_LYRICS_CACHE.get(ck_l) or {}).get("duration", 0.0)
        tm_line = _fmt_dur_and_end(started_at, dur_cached)
        if tm_line:
            ov_lines.append(tm_line)
    if epg_desc and epg_desc.lower() != st_name.lower():
        ov_lines.append(f"Show: {epg_desc}")
    if epg_ov:
        ov_lines.append(epg_ov)
    obj = {
        "Name": song_title if song_title else st_name,
        "ServerId": server_id,
        "Id": sxm_id,
        "Type": "Audio",
        "MediaType": "Audio",
        "IsFolder": False,
        "HasLyrics": True,
        "AlbumId": f"sxmalb_{sid}",
        "Album": f"{st_name}" + (f" ({epg_desc})" if epg_desc and epg_desc.lower() != st_name.lower() else ""),
        "AlbumArtist": artists[0],
        "Artists": artists,
        "ArtistItems": [{"Name": a, "Id": f"sxmart_{re.sub(r'[^a-z0-9]+', '_', a.lower())}"} for a in artists],
        "Genres": genres,
        "Overview": "\n".join(ov_lines),
        "RunTimeTicks": 3600 * 10_000_000,
        "_LogoUrl": cover_url,
        "_StreamId": sid
    }
    if cover_url:
        tag = "sxm_" + hashlib.md5(cover_url.encode()).hexdigest()[:8]
        obj["ImageTags"] = {"Primary": tag}
        obj["AlbumPrimaryImageTag"] = tag
        obj["BackdropImageTags"] = [tag]
    return obj

def channel_to_album(ch: dict, server_id: str, np_info: dict = None) -> dict:
    sid = ch["Id"].replace("live_", "")
    alb_id = f"sxmalb_{sid}"
    st_name, epg_desc, epg_ov, song_title, artists, artist_line, cover_url, genres, _ = _extract_meta(ch, np_info)
    sub_line = f"{song_title} — {artist_line}" if song_title else (epg_desc if epg_desc and epg_desc.lower() != st_name.lower() else "SiriusXM Live")
    obj = {
        "Name": st_name,
        "ServerId": server_id,
        "Id": alb_id,
        "Type": "MusicAlbum",
        "MediaType": "Audio",
        "IsFolder": True,
        "ChildCount": 1,
        "RecursiveItemCount": 1,
        "AlbumArtist": sub_line,
        "Artists": [sub_line],
        "ArtistItems": [{"Name": a, "Id": f"sxmart_{re.sub(r'[^a-z0-9]+', '_', a.lower())}"} for a in artists],
        "Genres": genres,
        "Overview": f"Now Playing: {sub_line}" + (f"\n{epg_ov}" if epg_ov else ""),
        "_LogoUrl": cover_url,
        "_StreamId": sid
    }
    if cover_url:
        tag = "sxm_" + hashlib.md5(cover_url.encode()).hexdigest()[:8]
        obj["ImageTags"] = {"Primary": tag}
        obj["BackdropImageTags"] = [tag]
    return obj

def channels_to_artists(channels: list, server_id: str, np_map: dict = None) -> list:
    seen = {}
    changed_ac = False
    for ch in channels:
        st_name, epg_desc, _, song_title, artists, _, cover_url, _, _ = _extract_meta(ch, (np_map or {}).get(ch["Id"]))
        for a in artists:
            aid = f"sxmart_{re.sub(r'[^a-z0-9]+', '_', a.lower())}"
            if aid in seen:
                continue
            art_cover = _ARTIST_COVER.get(aid) or cover_url
            if art_cover and _ARTIST_COVER.get(aid) != art_cover:
                _ARTIST_COVER.setdefault(aid, art_cover)
                changed_ac = True
            item = {
                "Name": a,
                "ServerId": server_id,
                "Id": aid,
                "Type": "MusicArtist",
                "IsFolder": True,
                "Overview": f"Playing on {st_name}: {song_title}" if song_title else f"SiriusXM — {st_name}",
                "_LogoUrl": art_cover
            }
            if art_cover:
                item["ImageTags"] = {"Primary": "sxm_" + hashlib.md5(art_cover.encode()).hexdigest()[:8]}
            seen[aid] = item
    if changed_ac:
        try:
            admin_ui.save_json(ARTIST_COVER_FILE, _ARTIST_COVER)
        except Exception:
            pass
    return sorted(seen.values(), key=lambda x: x["Name"].lower())

@router.get("/Audio/{item_id}/Lyrics")
async def get_sxm_lyrics(request: Request, item_id: str):
    import shim
    session = shim.get_session(request)
    sid = item_id.split("~", 1)[0].replace("sxm_", "").replace("sxmalb_", "").replace("live_", "")
    chans, _, _ = await shim.fetch_dispatcharr_channels(session)
    ch = next((c for c in chans if c.get("Id") == f"live_{sid}"), None)
    if not ch:
        return JSONResponse({"Metadata": {}, "Lyrics": []}, headers={"Cache-Control": "no-store, no-cache, max-age=0"})
    np = await get_now_playing(ch.get("Name") or "", ch.get("ChannelNumber") or "")
    st_name, epg_desc, epg_ov, song_title, artists, artist_line, _, _, started_at = _extract_meta(ch, np)
    song_lines, dur_sec = await _fetch_song_meta_and_lyrics(artists[0] if artists else artist_line, song_title)
    tm_line = _fmt_dur_and_end(started_at, dur_sec)
    lines = [
        f"Song: {song_title}" if song_title else f"Channel: {st_name}",
        f"Artist: {artist_line}",
        f"Station: {st_name}",
    ]
    if tm_line:
        lines.append(tm_line)
    if epg_desc and epg_desc.lower() != st_name.lower():
        lines.append(f"Show: {epg_desc}")
    if epg_ov:
        lines.append(epg_ov)
    if song_lines:
        lines.extend(["", "─── Lyrics ───", *song_lines])
    elif song_title:
        lines.extend(["", "(No lyrics found for this track)"])
    print(f"[SXM LYRICS] sid={sid} id={item_id} song={song_title!r} dur={int(dur_sec)}s lyrics_lines={len(song_lines)}")
    payload = {
        "Metadata": {
            "Title": song_title or st_name,
            "Artist": artist_line,
            "Album": st_name,
            "Length": int(dur_sec * 10_000_000) if dur_sec > 0 else 3600 * 10_000_000,
            "IsSynced": False
        },
        "Lyrics": [{"Text": ln} for ln in lines]
    }
    return JSONResponse(payload, headers={"Cache-Control": "no-store, no-cache, max-age=0"})

@router.get("/Items/{item_id}/InstantMix")
async def get_sxm_instant_mix(request: Request, item_id: str, Limit: int = Query(default=25)):
    return {"Items": [], "TotalRecordCount": 0}

@router.get("/Artists")
@router.get("/Artists/AlbumArtists")
async def list_sxm_artists(
    request: Request,
    ParentId: str = Query(default=""),
    IsFavorite: str = Query(default=""),
    Filters: str = Query(default=""),
    StartIndex: int = Query(default=0),
    Limit: int = Query(default=100)
):
    import shim
    if ParentId and ParentId != MUSIC_VIEW_ID:
        return {"Items": [], "TotalRecordCount": 0}
    session = shim.get_session(request)
    uid = session["user_id"]
    chans, _, _ = await shim.fetch_dispatcharr_channels(session)
    sxm_chans = [c for c in chans if is_sxm_channel(c)]
    np_map = await warm_now_playing(sxm_chans)
    artists = [shim.attach_user_data(uid, a) for a in channels_to_artists(sxm_chans, shim.SERVER_ID, np_map)]
    if IsFavorite.lower() == "true" or "IsFavorite" in Filters:
        artists = [a for a in artists if (a.get("UserData") or {}).get("IsFavorite")]
    page = artists[StartIndex:StartIndex + Limit]
    return {"Items": page, "TotalRecordCount": len(artists)}

class _AudioHub:
    def __init__(self, key: tuple, sid: str, ch_name: str, ch_num: str, target_url: str, uid: str, req_tok: str, req_ip: str):
        self.key = key
        self.sid = sid
        self.ch_name = ch_name
        self.ch_num = ch_num
        self.target_url = target_url
        self.uid = uid
        self.req_tok = req_tok
        self.req_ip = req_ip
        self.clients = set()
        self.ring = deque(maxlen=60)
        self.stop_ev = _aio.Event()
        self.reloading_until = 0.0
        self.idle_task = None
        self.proc = None
        self.pump_task = None
        self.watch_task = None
        self.closed = False

    async def start(self):
        self.proc = await _aio.create_subprocess_exec(
            "ffmpeg", "-v", "quiet",
            "-user_agent", "VLC/3.0.18 LibVLC/3.0.18",
            "-reconnect", "1", "-reconnect_streamed", "1", "-reconnect_delay_max", "5",
            "-analyzeduration", "500000", "-probesize", "65536",
            "-fflags", "+nobuffer+discardcorrupt", "-flags", "low_delay",
            "-i", self.target_url, "-vn", "-c:a", "aac", "-b:a", "192k", "-ac", "2", "-f", "adts", "pipe:1",
            stdout=_aio.subprocess.PIPE, stderr=_aio.subprocess.DEVNULL
        )
        self.pump_task = _aio.create_task(self._pump())
        if self.ch_name:
            self.watch_task = _aio.create_task(self._watch_songs())

    async def _pump(self):
        buf = bytearray()
        try:
            while not self.stop_ev.is_set():
                chunk = await self.proc.stdout.read(8192)
                if not chunk:
                    break
                buf.extend(chunk)
                batch = bytearray()
                while len(buf) >= 7:
                    if buf[0] != 0xFF or (buf[1] & 0xF0) != 0xF0:
                        idx = buf.find(b"\xff", 1)
                        if idx == -1:
                            buf.clear()
                            break
                        del buf[:idx]
                        continue
                    frame_len = ((buf[3] & 0x03) << 11) | (buf[4] << 3) | ((buf[5] & 0xE0) >> 5)
                    if frame_len < 7 or frame_len > 8192:
                        del buf[:1]
                        continue
                    if len(buf) < frame_len:
                        break
                    frame = bytes(buf[:frame_len])
                    del buf[:frame_len]
                    self.ring.append(frame)
                    batch.extend(frame)
                if batch:
                    data = bytes(batch)
                    for q in list(self.clients):
                        if q.full():
                            try:
                                q.get_nowait()
                            except Exception:
                                pass
                        try:
                            q.put_nowait(data)
                        except Exception:
                            pass
        except Exception:
            pass
        finally:
            for q in list(self.clients):
                try:
                    q.put_nowait(None)
                except Exception:
                    pass
            await self.shutdown()

    async def _watch_songs(self):
        import shim
        last_title = None
        try:
            np0 = await get_now_playing(self.ch_name, self.ch_num)
            last_title = (np0.get("title") or "").strip()
        except Exception:
            pass
        while not self.stop_ev.is_set():
            try:
                await _aio.wait_for(self.stop_ev.wait(), timeout=15.0)
                break
            except _aio.TimeoutError:
                pass
            if not self.clients and time.time() > self.reloading_until:
                continue
            try:
                np = await get_now_playing(self.ch_name, self.ch_num)
                cur_title = (np.get("title") or "").strip()
                if cur_title and cur_title != last_title:
                    last_title = cur_title
                    art_first = (np.get("artists") or [""])[0]
                    _aio.create_task(_fetch_song_meta_and_lyrics(art_first, cur_title))

                    # Update active streams title for Admin UI
                    try:
                        streams = getattr(shim.app.state, "active_streams", None)
                        if isinstance(streams, dict):
                            for k_s, s_info in streams.items():
                                if f":live_{self.sid}:" in k_s and s_info.get("userId") == self.uid:
                                    s_info["title"] = f"{self.ch_name} — {cur_title} ({art_first})"
                    except Exception:
                        pass

                    lib_msg = json.dumps({
                        "MessageType": "LibraryChanged",
                        "MessageId": uuid.uuid4().hex,
                        "ServerId": shim.SERVER_ID,
                        "Data": {"ItemsUpdated": [f"sxm_{self.sid}", f"sxmalb_{self.sid}"], "ItemsAdded": [], "ItemsRemoved": [], "FoldersUpdated": [MUSIC_VIEW_ID]}
                    })

                    # Non-destructive broadcast: notify Moonfin UI & screensaver of metadata change
                    for ws in list(getattr(shim, "ACTIVE_WS", [])):
                        try:
                            await ws.send_text(lib_msg)
                        except Exception:
                            pass

                    # If Auto-Reload is disabled, DO NOT send PlayNow. Keep audio 100% gapless.
                    if not auto_reload_enabled():
                        print(f"[SXM] Seamless track update on {self.sid} ({self.ch_name}): -> {cur_title!r} (zero audio interruption)")
                        continue

                    # Otherwise, handle timed reload with PlayNow
                    target_delay = get_song_delay_sec()
                    delay_s = target_delay
                    age_s = 0.0
                    started_at = np.get("started_at") or ""
                    if started_at:
                        try:
                            age_s = (datetime.now(timezone.utc) - datetime.fromisoformat(started_at.replace("Z", "+00:00"))).total_seconds()
                            delay_s = max(0.0, min(target_delay, target_delay - age_s))
                        except Exception:
                            pass
                    print(f"[SXM] Song queued on {self.sid}: {cur_title!r} (age={age_s:.1f}s, wait={delay_s:.1f}s)")
                    if delay_s > 0.5:
                        try:
                            await _aio.wait_for(self.stop_ev.wait(), timeout=delay_s)
                            break
                        except _aio.TimeoutError:
                            pass
                    if not self.clients and time.time() > self.reloading_until:
                        continue
                    self.reloading_until = time.time() + 10.0
                    tag = hashlib.md5(cur_title.encode()).hexdigest()[:6]
                    ver_id = f"sxm_{self.sid}~{tag}"
                    play_msg = json.dumps({
                        "MessageType": "Play",
                        "MessageId": uuid.uuid4().hex,
                        "ServerId": shim.SERVER_ID,
                        "Data": {
                            "PlayCommand": "PlayNow",
                            "ItemIds": [ver_id],
                            "StartPositionTicks": 0,
                            "StartIndex": 0,
                            "MediaSourceId": ver_id,
                            "ControllingUserId": self.uid
                        }
                    })
                    sent_play = 0
                    for ws in list(getattr(shim, "ACTIVE_WS", [])):
                        try:
                            ws_tok = (ws.query_params.get("ApiKey") or ws.query_params.get("api_key") or "").strip()
                            ws_ip = (ws.headers.get("x-forwarded-for") or (ws.client.host if ws.client else "")).split(",")[0].strip()
                            if (self.req_tok and ws_tok == self.req_tok) or ((not self.req_tok or not ws_tok) and self.req_ip and ws_ip == self.req_ip):
                                await ws.send_text(play_msg)
                                sent_play += 1
                        except Exception:
                            pass
                    print(f"[SXM] Song changed on {self.sid} ({self.ch_name}): -> {cur_title!r} id={ver_id} (PlayNow sent to {sent_play} ws)")
            except Exception:
                pass

    def subscribe(self, req_tok: str, req_ip: str) -> _aio.Queue:
        if req_tok:
            self.req_tok = req_tok
        if req_ip:
            self.req_ip = req_ip
        if self.idle_task and not self.idle_task.done():
            self.idle_task.cancel()
        self.idle_task = None
        q = _aio.Queue(maxsize=400)
        if self.ring:
            try:
                q.put_nowait(b"".join(self.ring))
            except Exception:
                pass
        print(f"[SXM HUB] Client subscribed sid={self.sid} burst_frames={len(self.ring)}")
        self.clients.add(q)
        return q

    def unsubscribe(self, q: _aio.Queue):
        self.clients.discard(q)
        if not self.clients and not self.closed:
            wait_s = max(0.8, min(10.0, self.reloading_until - time.time()))
            self.idle_task = _aio.create_task(self._idle_close(wait_s))

    async def _idle_close(self, wait_s: float):
        try:
            await _aio.sleep(wait_s)
            if not self.clients:
                await self.shutdown()
        except _aio.CancelledError:
            pass

    async def shutdown(self):
        if self.closed:
            return
        self.closed = True
        self.stop_ev.set()
        if _AUDIO_HUBS.get(self.key) is self:
            _AUDIO_HUBS.pop(self.key, None)
        if self.idle_task and not self.idle_task.done():
            self.idle_task.cancel()
        if self.proc:
            try:
                self.proc.kill()
                await self.proc.wait()
            except Exception:
                pass
        try:
            import shim
            streams = getattr(shim.app.state, "active_streams", None)
            if isinstance(streams, dict):
                for k_del in list(streams.keys()):
                    if f":live_{self.sid}:" in k_del and k_del.startswith(f"{self.uid}:"):
                        streams.pop(k_del, None)
        except Exception:
            pass

@router.api_route("/Audio/{item_id}/stream", methods=["GET", "HEAD"])
@router.api_route("/Audio/{item_id}/stream.{ext}", methods=["GET", "HEAD"])
@router.api_route("/Audio/{item_id}/universal", methods=["GET", "HEAD"])
async def stream_sxm_audio(request: Request, item_id: str, ext: str = "aac"):
    import shim
    session = shim.get_session(request)
    sid = item_id.split("~", 1)[0].replace("sxm_", "").replace("sxmalb_", "").replace("live_", "")
    if request.method == "HEAD":
        return Response(status_code=200, headers={"Cache-Control": "no-cache", "Content-Type": "audio/aac"})
    print(f"[SXM STREAM] sid={sid} ua={request.headers.get('user-agent', '')!r}")
    shim._record_active_stream(request, session, f"live_{sid}")
    req_tok = (shim.extract_token(request) or "").strip()
    req_ip = (request.headers.get("x-forwarded-for") or (request.client.host if request.client else "")).split(",")[0].strip()
    uname = session["username"]
    hkey = (uname, sid)

    async with _HUB_LOCK:
        for k_other, hub_other in list(_AUDIO_HUBS.items()):
            if k_other[0] == uname and k_other[1] != sid:
                await hub_other.shutdown()
        hub = _AUDIO_HUBS.get(hkey)
        if hub and (hub.closed or (hub.proc and hub.proc.returncode is not None)):
            await hub.shutdown()
            hub = None
        if not hub:
            ch_name, ch_num = "", ""
            try:
                chans, _, _ = await shim.fetch_dispatcharr_channels(session)
                ch = next((c for c in chans if c.get("Id") == f"live_{sid}"), None)
                if ch:
                    ch_name, ch_num = ch.get("Name") or "", ch.get("ChannelNumber") or ""
            except Exception:
                pass
            target_url = f"{shim.DISPATCHARR_URL}/live/{uname}/{session['password']}/{sid}.ts"
            hub = _AudioHub(hkey, sid, ch_name, ch_num, target_url, session["user_id"], req_tok, req_ip)
            _AUDIO_HUBS[hkey] = hub
            await hub.start()
        q = hub.subscribe(req_tok, req_ip)

    async def _gen_aac():
        try:
            while True:
                if await request.is_disconnected():
                    break
                try:
                    chunk = await _aio.wait_for(q.get(), timeout=1.0)
                except _aio.TimeoutError:
                    if hub.closed:
                        break
                    continue
                if chunk is None:
                    break
                yield chunk
        finally:
            hub.unsubscribe(q)
    return StreamingResponse(_gen_aac(), headers={"X-Accel-Buffering": "no", "Cache-Control": "no-cache"}, media_type="audio/aac")


# --- SiriusXM Live TV Visualizer (Option A: "Music Choice" Engine) ---
import io
from PIL import Image, ImageDraw, ImageFont

_CARD_CACHE = {} # {sid: {"title": str, "bytes": bytes}}

async def render_visualizer_card(ch_name: str, ch_num: str, np: dict) -> bytes:
    W, H = 1280, 720
    song = (np.get("title") or "Live Music").strip()
    artists = ", ".join(np.get("artists") or [ch_name])
    cover_url = np.get("cover")

    cover_img = None
    if cover_url:
        try:
            async with httpx.AsyncClient(timeout=4.0) as client:
                r = await client.get(cover_url)
                if r.status_code == 200 and r.content:
                    cover_img = Image.open(io.BytesIO(r.content)).convert("RGB")
        except Exception:
            pass

    img = Image.new("RGB", (W, H), (15, 23, 42)) # Slate 900
    draw = ImageDraw.Draw(img)

    # Accent line top
    draw.rectangle([0, 0, W, 8], fill=(56, 189, 248))

    # Cover box (left)
    cx, cy, csz = 80, 110, 500
    if cover_img:
        cover_resized = cover_img.resize((csz, csz), Image.Resampling.LANCZOS)
        img.paste(cover_resized, (cx, cy))
    else:
        draw.rounded_rectangle([cx, cy, cx+csz, cy+csz], radius=16, fill=(30, 41, 59))
        draw.text((cx + csz//2, cy + csz//2), "SXM", fill=(100, 116, 139), font=ImageFont.load_default(size=60), anchor="mm")

    # Text details (right)
    tx = 630
    draw.rounded_rectangle([tx, 140, tx + 250, 185], radius=8, fill=(30, 41, 59), outline=(56, 189, 248), width=2)
    disp_badge = f"SXM • {ch_name.replace('Radio: ', '').upper()}"
    if len(disp_badge) > 22:
        disp_badge = disp_badge[:20] + "..."
    draw.text((tx + 125, 162), disp_badge, fill=(248, 250, 252), font=ImageFont.load_default(size=18), anchor="mm")

    disp_song = song if len(song) <= 25 else song[:23] + "..."
    disp_artist = artists if len(artists) <= 32 else artists[:30] + "..."

    draw.text((tx, 230), disp_song, fill=(255, 255, 255), font=ImageFont.load_default(size=44))
    draw.text((tx, 295), disp_artist, fill=(148, 163, 184), font=ImageFont.load_default(size=30))
    draw.text((tx, 480), "LIVE SATELLITE RADIO • 192 KBPS AAC", fill=(100, 116, 139), font=ImageFont.load_default(size=18))

    buf = io.BytesIO()
    img.save(buf, format="JPEG", quality=85)
    return buf.getvalue()

async def stream_live_visualizer(request, session: dict, stream_id: str, ch_name: str, ch_num: str):
    import shim, subprocess, threading
    disp_url = shim.DISPATCHARR_URL
    uname, pword = session["username"], session["password"]
    audio_source_url = f"{disp_url}/live/{uname}/{pword}/{stream_id}.ts"

    # Pre-render initial card
    try:
        np = await get_now_playing(ch_name, ch_num)
        card_bytes = await render_visualizer_card(ch_name, ch_num, np)
    except Exception:
        np = {"title": ch_name, "artists": ["SiriusXM"]}
        card_bytes = await render_visualizer_card(ch_name, ch_num, np)

    cmd = [
        "ffmpeg", "-v", "warning",
        "-f", "image2pipe", "-c:v", "mjpeg", "-framerate", "1", "-i", "pipe:0",
        "-i", audio_source_url,
        "-map", "0:v:0", "-map", "1:a:0",
        "-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency",
        "-pix_fmt", "yuv420p",
        "-c:a", "copy",
        "-flush_packets", "1", "-muxdelay", "0.1", "-muxpreload", "0.1",
        "-f", "mpegts", "pipe:1"
    ]

    proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    stop_ev = threading.Event()
    cur_card_box = [card_bytes, (np.get("title") or "").strip()]

    # 1. PURE FRAME PUMP: Never makes network calls, never blocks
    def _feeder():
        try:
            # Catchup burst: 8 frames in 10ms
            proc.stdin.write(cur_card_box[0] * 8)
            proc.stdin.flush()
            while not stop_ev.is_set():
                time.sleep(0.9) # 0.9s maintains steady flow without drift
                if proc.stdin and not proc.stdin.closed:
                    proc.stdin.write(cur_card_box[0])
                    proc.stdin.flush()
        except Exception:
            pass

    th = threading.Thread(target=_feeder, daemon=True)
    th.start()

    # 2. ASYNC METADATA POLLER: Runs on Uvicorn main loop
    async def _metadata_poller():
        while not stop_ev.is_set():
            try:
                await _aio.sleep(12.0)
            except _aio.CancelledError:
                break
            if stop_ev.is_set():
                break
            try:
                np_new = await get_now_playing(ch_name, ch_num)
                t_new = (np_new.get("title") or "").strip()
                if t_new and t_new != cur_card_box[1]:
                    new_bytes = await render_visualizer_card(ch_name, ch_num, np_new)
                    cur_card_box[0] = new_bytes
                    cur_card_box[1] = t_new
            except Exception:
                pass

    poller_task = _aio.create_task(_metadata_poller())

    async def _gen_ts():
        try:
            while True:
                if await request.is_disconnected():
                    break
                chunk = await _aio.to_thread(proc.stdout.read, 32768)
                if not chunk:
                    break
                yield chunk
        finally:
            stop_ev.set()
            poller_task.cancel()
            if proc.stdin and not proc.stdin.closed:
                try: proc.stdin.close()
                except Exception: pass
            try:
                proc.kill()
                await _aio.to_thread(proc.wait)
            except Exception:
                pass
            th.join(timeout=1.0)
            try:
                shim._record_active_stream(request, session, f"live_{stream_id}", stopped=True)
            except Exception:
                pass

    hdrs = {
        "X-Accel-Buffering": "no",
        "Cache-Control": "no-cache, no-store, must-revalidate",
        "Connection": "keep-alive"
    }
    return StreamingResponse(_gen_ts(), headers=hdrs, media_type="video/mp2t")
