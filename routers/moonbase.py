"""
routers/moonbase.py - Moonbase Server Plugin Suite
Client Control, SSE Settings Sync, Themes, TMDB API Integration, Overseerr & UserViews
"""

import os
import re
import time
import json
import asyncio
from datetime import datetime, timezone
from difflib import SequenceMatcher
from fastapi import APIRouter, Request, Response, Query
from fastapi.responses import JSONResponse, StreamingResponse
import httpx
import admin_ui
import db
import dvr
import siriusxm
import core

router = APIRouter(tags=["Moonbase & TMDB"])

_TMDB_CACHE = {}
_TMDB_MATCH_FILE = "/data/tmdb_matches.json"
_TMDB_THUMB_FILE = "/data/tmdb_thumbs.json"
_TMDB_MATCH_CACHE = core.load_json(_TMDB_MATCH_FILE) if os.path.exists(_TMDB_MATCH_FILE) else {}
_TMDB_THUMB_CACHE = core.load_json(_TMDB_THUMB_FILE) if os.path.exists(_TMDB_THUMB_FILE) else {}
_NORM_LIB_INDEX = {}

_SYNC_USER_FN = None


def init_moonbase_hooks(sync_user_fn=None):
    global _SYNC_USER_FN
    if sync_user_fn:
        _SYNC_USER_FN = sync_user_fn


def infer_device_type(request: Request, explicit: str = "") -> str:
    ev = (explicit or "").strip().lower()
    if ev in ("mobile", "ios", "android", "phone", "tablet"):
        return "mobile"
    if ev in ("desktop", "web"):
        return "desktop"
    ua = (request.headers.get("user-agent") or "").lower()
    if any(k in ua for k in ("mobile", "iphone", "ipod", "android", "phone")):
        return "mobile"
    if any(k in ua for k in ("ipad", "tablet")):
        return "tablet"
    if any(k in ua for k in ("smart-tv", "smarttv", "googletv", "appletv", "hbbtv", "crkey", "tizen", "webos", "roku", "aft")):
        return "tv"
    return "tv"


def get_tmdb_key() -> str:
    g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG)
    return (g.get("tmdbApiKey") or os.getenv("TMDB_API_KEY", "")).strip()


def _ensure_tmdb_index(conn):
    conn.execute("CREATE TABLE IF NOT EXISTS tmdb_index (user_id TEXT, tmdb_id TEXT, item_id TEXT, PRIMARY KEY (user_id, tmdb_id))")


def _get_norm_lib_index(conn, uid: str) -> dict:
    if uid in _NORM_LIB_INDEX:
        return _NORM_LIB_INDEX[uid]
    idx_map = {}
    rows = conn.execute("SELECT id, type, name FROM items WHERE type IN ('Movie', 'Series')").fetchall()
    for r in rows:
        iid, itype, iname = r[0], r[1], r[2] or ""
        nn = core.norm_title_str(iname)
        if not nn:
            continue
        ym = re.search(r"\((19\d{2}|20\d{2})\)", iname)
        iy = int(ym.group(1)) if ym else None
        raw_u = iname.upper()
        is_en = ("[EN]" in raw_u or "EN -" in raw_u or "US -" in raw_u or "US |" in raw_u or not re.match(r"^\s*[A-Z]{2,3}\s*[-:|/]", raw_u))
        idx_map.setdefault((itype, nn), []).append((iid, iy, is_en))
    _NORM_LIB_INDEX[uid] = idx_map
    return idx_map


def _match_tmdb_batch_sync(uid: str, rows_to_check: list):
    dirty = False
    pending_db = []
    with db.get_conn() as conn:
        _ensure_tmdb_index(conn)
        lib_map = _get_norm_lib_index(conn, uid)
        for item_info in rows_to_check:
            mtype, tid, title, year, b_path = item_info[:5]
            orig_title = item_info[5] if len(item_info) > 5 else ""
            ck = f"{uid}:{mtype}:{tid}"
            if _TMDB_MATCH_CACHE.get(ck):
                continue
            matched_id = None
            wanted_norms = [core.norm_title_str(q) for q in (title, orig_title) if q]
            wanted_norms = [w for w in dict.fromkeys(wanted_norms) if w]
            best_cand = None
            for wn in wanted_norms:
                for iid, iy, is_en in lib_map.get((mtype, wn), []):
                    if year and iy and abs(iy - year) > 2:
                        continue
                    if is_en:
                        best_cand = iid
                        break
                    if not best_cand:
                        best_cand = iid
                if best_cand:
                    break
            if best_cand:
                matched_id = best_cand
                pending_db.append((best_cand, tid, b_path))
            _TMDB_MATCH_CACHE[ck] = matched_id
            dirty = True

        if pending_db:
            img_bd = "https://image.tmdb.org/t/p/w780"
            for item_id_db, tid_val, bp_val in pending_db:
                conn.execute("INSERT OR REPLACE INTO tmdb_index (user_id, tmdb_id, item_id) VALUES (?, ?, ?)", (uid, tid_val, item_id_db))
                r_db = conn.execute("SELECT data_json FROM items WHERE id=?", (item_id_db,)).fetchone()
                if r_db:
                    dj = json.loads(r_db[0])
                    dj.setdefault("ProviderIds", {})["Tmdb"] = tid_val
                    if bp_val:
                        dj["_TmdbBackdropUrl"] = f"{img_bd}{bp_val}"
                        dj.setdefault("BackdropImageTags", ["tmdb"])
                    conn.execute("UPDATE items SET data_json=? WHERE id=?", (json.dumps(dj), item_id_db))
    if dirty:
        core.save_json(_TMDB_MATCH_FILE, _TMDB_MATCH_CACHE)


def _tmdb_to_moonfin_item(row: dict, media_hint: str, rank: int = 1, uid: str = "") -> dict:
    is_tv = (media_hint == "tv" or bool(row.get("first_air_date")) or ("name" in row and "title" not in row))
    mtype = "Series" if is_tv else "Movie"
    title = row.get("title") or row.get("name") or "Untitled"
    rel = row.get("release_date") or row.get("first_air_date") or ""
    year = int(rel[:4]) if len(rel) >= 4 and rel[:4].isdigit() else None
    tid_int = int(row.get("id") or 0)
    tid = str(tid_int)
    p_path = row.get("poster_path") or ""
    b_path = row.get("backdrop_path") or ""
    img_base = "https://image.tmdb.org/t/p/"
    poster_full = f"{img_base}w500{p_path}" if p_path else None
    backdrop_full = f"{img_base}w780{b_path}" if b_path else poster_full
    vote_avg = round(float(row["vote_average"]), 1) if row.get("vote_average") else None

    ck = f"{uid}:{mtype}:{tid}" if uid else ""
    is_matched = bool(_TMDB_MATCH_CACHE.get(ck)) if ck else False

    ov = (row.get("overview") or "").strip()
    if rel:
        ov = f"Release Date: {rel} • {ov}" if ov else f"Release Date: {rel}"

    item = {
        "id": tid_int,
        "name": title,
        "type": mtype,
        "rank": rank,
        "providerIds": {"Tmdb": tid},
        "posterUrl": poster_full,
        "backdropUrl": backdrop_full,
        "thumbUrl": backdrop_full,
        "thumbnailUrl": backdrop_full,
        "releaseDate": rel or None,
        "overview": ov
    }
    if year:
        item["productionYear"] = year
    if vote_avg is not None:
        item["rating"] = vote_avg
    if not is_matched:
        item["userRating"] = "Missing"
        item["officialRating"] = "Missing"
    return item


async def tmdb_get(ep: str, params: dict = None):
    key = get_tmdb_key()
    if not key:
        return None
    qs = dict(params or {})
    headers = {"Accept": "application/json"}
    if len(key) > 45:
        headers["Authorization"] = f"Bearer {key}"
    else:
        qs.setdefault("api_key", key)
    ck = f"ep:{ep}:{sorted(qs.items())}"
    now = time.time()
    if ck in _TMDB_CACHE and now - _TMDB_CACHE[ck]["ts"] < 1800:
        return _TMDB_CACHE[ck]["data"]
    tmdb_base = "https://api.themoviedb.org/3/"
    async with httpx.AsyncClient(timeout=20.0) as client:
        for _attempt in range(4):
            r = await client.get(f"{tmdb_base}{ep}", params=qs, headers=headers)
            if r.status_code == 200:
                data = r.json()
                _TMDB_CACHE[ck] = {"ts": now, "data": data}
                return data
            if r.status_code == 429:
                wait_s = float(r.headers.get("Retry-After") or (2.0 * (_attempt + 1)))
                await asyncio.sleep(min(wait_s, 15.0))
                continue
            break
    return None


def clean_search_query(raw_name: str) -> str:
    s = (raw_name or "").replace(".", " ").replace("_", " ")
    s = re.sub(r"^\s*(?:[A-Z]{2,4}|4K|UHD|FHD|HD|SD|3D|VIP|NEW|TOP|VOD)\s*(?:[-:|/]\s*|\s+)", "", s, flags=re.I)
    s = re.sub(r"\s*[\(\[].*?[\)\]]\s*", " ", s)
    s = re.sub(r"\b(?:4K|UHD|FHD|HD|SD|1080P|720P|2160P|HDR10\+?|HDR|DV|HEVC|H264|H265|X264|X265|WEB-DL|WEBRIP|BLURAY|BDRIP|EXTENDED|UNRATED|REMASTERED|DIRECTORS\s*CUT|MULTI|SUB|DUB)\b", " ", s, flags=re.I)
    return re.sub(r"\s+", " ", s).strip(" -:|/")


async def tmdb_best_match(media_type: str, raw_name: str, year=None):
    mt = "tv" if media_type in ("tv", "Series") else "movie"
    yr_key = "first_air_date_year" if mt == "tv" else "year"
    date_key = "first_air_date" if mt == "tv" else "release_date"
    title_keys = ("name", "original_name") if mt == "tv" else ("title", "original_title")
    yr_int = int(year) if year and str(year).isdigit() else None
    if not yr_int:
        ym = re.search(r"\((19\d{2}|20\d{2})\)", raw_name or "")
        if ym:
            yr_int = int(ym.group(1))
    clean_q = clean_search_query(raw_name)
    if not clean_q:
        return None
    queries = [clean_q]
    if ":" in clean_q:
        sub_q = clean_q.split(":", 1)[0].strip()
        if len(sub_q) >= 8 and sub_q not in queries:
            queries.append(sub_q)
    hits = []
    for qi, q_str in enumerate(queries):
        if yr_int and qi == 0:
            res = await tmdb_get(f"search/{mt}", {"query": q_str, yr_key: str(yr_int)})
            hits = (res or {}).get("results") or []
        if not hits:
            res = await tmdb_get(f"search/{mt}", {"query": q_str})
            hits = (res or {}).get("results") or []
        if hits:
            break
    if not hits:
        return None
    norm_q = core.norm_title_str(clean_q)
    best_hit, best_score = None, 0.0
    for h in hits[:8]:
        cand_norms = [core.norm_title_str(h.get(tk) or "") for tk in title_keys if h.get(tk)]
        sim = max((SequenceMatcher(None, norm_q, cn).ratio() for cn in cand_norms if cn), default=0.0)
        rel = str(h.get(date_key) or "")
        h_yr = int(rel[:4]) if len(rel) >= 4 and rel[:4].isdigit() else None
        bonus = 0.0
        if yr_int and h_yr:
            diff = abs(yr_int - h_yr)
            if diff == 0:
                bonus = 0.12
            elif diff == 1:
                bonus = 0.06
            elif diff > 2:
                bonus = -0.25
        score = sim + bonus
        if score > best_score:
            best_score = score
            best_hit = h
    return best_hit if best_score >= 0.78 else None


async def match_tmdb_to_library(uid: str, tmdb_id: str, mtype: str = "movie") -> tuple[str, dict]:
    tid_s = str(tmdb_id).strip()
    target_type = "Movie" if mtype == "movie" else "Series"
    tmdb_ep = f"movie/{tid_s}" if mtype == "movie" else f"tv/{tid_s}"
    tmdb_data = await tmdb_get(tmdb_ep)
    if not isinstance(tmdb_data, dict):
        tmdb_data = {"id": int(tid_s) if tid_s.isdigit() else 0}

    match_id = None
    with db.get_conn() as conn:
        _ensure_tmdb_index(conn)
        r = conn.execute("SELECT item_id FROM tmdb_index WHERE user_id=? AND tmdb_id=? LIMIT 1", (uid, tid_s)).fetchone()
        if r and r[0]:
            match_id = r[0]

        if not match_id:
            r = conn.execute(
                "SELECT id FROM items WHERE user_id=? AND type=? AND (data_json LIKE ? OR data_json LIKE ?) LIMIT 1",
                (uid, target_type, f'%"Tmdb": "{tid_s}"%', f'%"Tmdb": {tid_s}%')
            ).fetchone()
            if r and r[0]:
                match_id = r[0]

        if not match_id and (tmdb_data.get("title") or tmdb_data.get("name")):
            t_title = core.norm_title_str(tmdb_data.get("title") or tmdb_data.get("name") or "")
            t_rel = tmdb_data.get("release_date") or tmdb_data.get("first_air_date") or ""
            t_year = int(t_rel[:4]) if len(t_rel) >= 4 and t_rel[:4].isdigit() else None

            rows = conn.execute("SELECT id, name, year FROM items WHERE user_id=? AND type=?", (uid, target_type)).fetchall()
            for iid, iname, iyear in rows:
                if core.norm_title_str(iname) == t_title:
                    if t_year is None or iyear is None or abs(int(iyear) - t_year) <= 1:
                        match_id = iid
                        break

        if match_id:
            conn.execute("INSERT OR REPLACE INTO tmdb_index (user_id, tmdb_id, item_id) VALUES (?, ?, ?)", (uid, tid_s, match_id))
            conn.commit()

    return match_id, tmdb_data


# ---------------------------------------------------------
# MOONBASE CLIENT CONTROL & SETTINGS ENDPOINTS
# ---------------------------------------------------------
@router.get("/Moonfin/Ping")
@router.get("/Moonfin/ping")
async def moonfin_ping():
    key = get_tmdb_key()
    has_tmdb = bool(key)
    return {
        "status": "ok",
        "version": "3.1.1.0",
        "settingsSyncEnabled": True,
        "adminSettingsEnabled": True,
        "liveTvChannelGroups": True,
        "liveTvChannelGroupsSupported": True,
        "channelGroupsSupported": True,
        "tmdbAvailable": has_tmdb,
        "tmdbDetailsSupported": has_tmdb,
        "tmdbPersonLinksSupported": has_tmdb,
        "tmdbReviewsSupported": has_tmdb,
        "tmdbThumbsSupported": has_tmdb,
        "tmdbEnabled": has_tmdb,
        "tmdbApiKey": key
    }


@router.get("/Moonfin/Settings/Stream")
async def moonfin_settings_stream(request: Request):
    q = asyncio.Queue()
    admin_ui.SSE_SUBSCRIBERS.add(q)

    async def event_generator():
        try:
            yield "event: connected\ndata: {\"status\":\"ok\"}\n\n"
            await asyncio.sleep(0.8)
            for _pt in ("tv", "desktop", "mobile", "tablet", "global"):
                yield f"event: settings_updated\ndata: {{\"type\":\"settings_updated\",\"profile\":\"{_pt}\",\"profileType\":\"{_pt}\"}}\n\n"
            while True:
                if await request.is_disconnected():
                    break
                try:
                    msg = await asyncio.wait_for(q.get(), timeout=25.0)
                    for _pt in ("tv", "desktop", "mobile", "tablet", "global"):
                        _pl = json.dumps({"type": "settings_updated", "event": "settings_updated", "profile": _pt, "profileType": _pt, "timestamp": datetime.now(timezone.utc).isoformat()})
                        yield f"event: settings_updated\ndata: {_pl}\n\ndata: {_pl}\n\n"
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            admin_ui.SSE_SUBSCRIBERS.discard(q)

    return StreamingResponse(event_generator(), media_type="text/event-stream", headers={"X-Accel-Buffering": "no", "Cache-Control": "no-cache", "Connection": "keep-alive"})


@router.get("/Moonfin/Settings/Resolved/{device_type}")
@router.get("/Moonfin/Settings")
async def get_moonfin_settings(request: Request, device_type: str = ""):
    session = core.get_session(request)
    return admin_ui.resolve_settings_for_user(session["user_id"], infer_device_type(request, device_type))


@router.post("/Moonfin/Settings")
@router.post("/Moonfin/Settings/Sync")
@router.post("/Moonfin/Settings/Profile/{device_type}")
@router.post("/Moonfin/Settings/{device_type}")
async def save_moonfin_settings(request: Request, device_type: str = "tv"):
    session = core.get_session(request)
    payload = await request.json()
    prof = payload.get("profile", payload) if isinstance(payload, dict) else {}
    print("[MOONFIN SYNC] recommendationSystemSource =", repr(prof.get("recommendationSystemSource")))
    uid_s = session["user_id"]
    dev_s = infer_device_type(request, device_type)
    u_all = admin_ui.load_json(admin_ui.USER_SETTINGS_FILE, {})
    if not isinstance(u_all, dict):
        u_all = {}
    g_cfg = admin_ui._ensure_v2_config(admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG))
    u_locks_m = ((g_cfg.get("userLocks") or {}).get(uid_s) or {}).get(dev_s) or (g_cfg.get("globalLocks") or {}).get(dev_s) or {}
    clean_prof = {
        k: v for k, v in prof.items()
        if not k.startswith("tmdb") and k not in ("homeSections", "homeRowOrder", "enforcedByAdmin", "enforcedFields", "lockedFields", "profile", "settings")
        and not bool(u_locks_m.get(k, False))
    } if isinstance(prof, dict) else {}
    cur_u_rec = u_all.setdefault(uid_s, {})
    cur_u_rec.setdefault(dev_s, {}).update(clean_prof)
    if dev_s == "tv":
        cur_u_rec["profile"] = dict(cur_u_rec[dev_s])
    u_all[uid_s] = cur_u_rec
    if clean_prof and g_cfg.get("_pushedKeys"):
        g_cfg["_pushedKeys"] = [x for x in g_cfg["_pushedKeys"] if x not in clean_prof]
    admin_ui.save_json(admin_ui.USER_SETTINGS_FILE, u_all)
    admin_ui.save_json(admin_ui.ADMIN_CONFIG_FILE, g_cfg)
    resolved = admin_ui.resolve_settings_for_user(session["user_id"], device_type)
    return {"status": "saved", **resolved}


@router.get("/Moonfin/Themes")
async def moonfin_themes():
    return {"themes": [], "activeTheme": None}


@router.get("/Moonfin/CustomRows/Items")
async def moonfin_custom_rows_items(
    request: Request,
    source: str = Query(default=""),
    type: str = Query(default=""),
    params: str = Query(default="{}"),
    language: str = Query(default="en"),
    limit: int = Query(default=20)
):
    key = get_tmdb_key()
    if not key:
        return {"Items": [], "items": [], "TotalRecordCount": 0, "error": "TMDB API key not configured"}
    try:
        session = core.get_session(request)
        uid = session["user_id"]
    except Exception:
        s_all = core.load_json(core.SESSIONS_FILE)
        first_s = next(iter(s_all.values()), {}) if isinstance(s_all, dict) else {}
        uid = first_s.get("user_id", "default")
    try:
        extra = json.loads(params) if params else {}
    except Exception:
        extra = {}

    clean_type = (type or "").strip("/")
    if source == "tmdb_list" and clean_type:
        ep = f"list/{clean_type}" if not clean_type.startswith("list/") else clean_type
    elif source == "tmdb_discover" and clean_type in ("movie", "tv"):
        ep = f"discover/{clean_type}"
    else:
        ep = clean_type or "trending/all/week"

    qs = {"language": language or "en-US", "page": "1"}
    if isinstance(extra, dict):
        for k, v in extra.items():
            if v is not None and v != "":
                qs[str(k)] = str(v)

    headers = {"Accept": "application/json"}
    if len(key) > 45:
        headers["Authorization"] = f"Bearer {key}"
    else:
        qs["api_key"] = key

    cache_key = f"custom:{ep}:{sorted(qs.items())}"
    now = time.time()
    if cache_key in _TMDB_CACHE and now - _TMDB_CACHE[cache_key]["ts"] < 1800:
        raw_results = _TMDB_CACHE[cache_key]["data"]
    else:
        async with httpx.AsyncClient(timeout=15.0) as client:
            r = await client.get(f"https://api.themoviedb.org/3/{ep}", params=qs, headers=headers)
            body = r.json() if r.status_code == 200 else {}
            raw_results = body.get("results") or body.get("items") or []
            if r.status_code == 200:
                _TMDB_CACHE[cache_key] = {"ts": now, "data": raw_results}

    hint = "tv" if ("tv" in ep and "movie" not in ep) else "movie"
    to_check = []
    for row in raw_results[:limit]:
        is_tv_r = (hint == "tv" or bool(row.get("first_air_date")) or ("name" in row and "title" not in row))
        mt_r = "Series" if is_tv_r else "Movie"
        rel_r = row.get("release_date") or row.get("first_air_date") or ""
        yr_r = int(rel_r[:4]) if len(rel_r) >= 4 and rel_r[:4].isdigit() else None
        to_check.append((mt_r, str(int(row.get("id") or 0)), row.get("title") or row.get("name") or "", yr_r, row.get("backdrop_path") or "", row.get("original_title") or row.get("original_name") or ""))
    await asyncio.to_thread(_match_tmdb_batch_sync, uid, to_check)
    items = [_tmdb_to_moonfin_item(row, hint, idx + 1, uid) for idx, row in enumerate(raw_results[:limit])]
    return {"success": True, "error": None, "items": items}


@router.get("/Moonfin/Tmdb/Details")
async def moonfin_tmdb_details(tmdbId: str = Query(default=""), mediaType: str = Query(default="movie"), type: str = Query(default=""), language: str = Query(default="en-US")):
    mt = "tv" if (mediaType or type).lower() in ("tv", "series") else "movie"
    data = await tmdb_get(f"{mt}/{tmdbId}", {"language": language, "append_to_response": "credits,videos,external_ids"})
    return data or {}


@router.get("/Moonfin/Tmdb/EpisodeRating")
async def moonfin_tmdb_ep_rating(tmdbId: str = Query(default=""), season: int = Query(default=1), episode: int = Query(default=1)):
    data = await tmdb_get(f"tv/{tmdbId}/season/{season}/episode/{episode}")
    if not data:
        return {}
    return {"rating": data.get("vote_average"), "voteAverage": data.get("vote_average"), "voteCount": data.get("vote_count"), "name": data.get("name"), "overview": data.get("overview"), "stillPath": data.get("still_path")}


@router.get("/Moonfin/Tmdb/NextEpisode")
async def moonfin_tmdb_next_ep(tmdbId: str = Query(default="")):
    data = await tmdb_get(f"tv/{tmdbId}")
    return (data or {}).get("next_episode_to_air") or {}


@router.get("/Moonfin/Tmdb/Reviews")
async def moonfin_tmdb_reviews(tmdbId: str = Query(default=""), mediaType: str = Query(default="movie"), type: str = Query(default="")):
    mt = "tv" if (mediaType or type).lower() in ("tv", "series") else "movie"
    data = await tmdb_get(f"{mt}/{tmdbId}/reviews")
    return {"results": (data or {}).get("results", []), "reviews": (data or {}).get("results", [])}


@router.get("/Moonfin/Tmdb/Thumb")
async def moonfin_tmdb_thumb(tmdbId: str = Query(default=""), mediaType: str = Query(default="movie"), type: str = Query(default="")):
    mt = "tv" if (mediaType or type).lower() in ("tv", "series") else "movie"
    tk = f"{mt}:{tmdbId}"
    if tk in _TMDB_THUMB_CACHE and _TMDB_THUMB_CACHE[tk]:
        url = _TMDB_THUMB_CACHE[tk]
        return {"url": url, "imageUrl": url, "thumbUrl": url}
    img_base = "https://image.tmdb.org/t/p/w500"
    fp = ""
    det = await tmdb_get(f"{mt}/{tmdbId}")
    if isinstance(det, dict):
        fp = det.get("backdrop_path") or ""
    if not fp:
        data = await tmdb_get(f"{mt}/{tmdbId}/images", {"include_image_language": "en,null"})
        bds = (data or {}).get("backdrops") or []
        if bds and isinstance(bds, list):
            first_bd = next(iter(bds), {})
            fp = first_bd.get("file_path") or ""
    if not fp and isinstance(det, dict):
        fp = det.get("poster_path") or ""
    url = f"{img_base}{fp}" if fp else ""
    if url:
        _TMDB_THUMB_CACHE[tk] = url
        core.save_json(_TMDB_THUMB_FILE, _TMDB_THUMB_CACHE)
    return {"url": url, "imageUrl": url, "thumbUrl": url}


@router.get("/Moonfin/Tmdb/ProductionCompanies")
@router.get("/Moonfin/Tmdb/StudioLogos")
async def moonfin_tmdb_studios(tmdbId: str = Query(default=""), mediaType: str = Query(default="movie"), type: str = Query(default="")):
    mt = "tv" if (mediaType or type).lower() in ("tv", "series") else "movie"
    data = await tmdb_get(f"{mt}/{tmdbId}")
    companies = (data or {}).get("production_companies") or []
    img_base = "https://image.tmdb.org/t/p/w300"
    logos = [{"id": c.get("id"), "name": c.get("name"), "logoPath": c.get("logo_path"), "logoUrl": f"{img_base}{c['logo_path']}" if c.get("logo_path") else ""} for c in companies]
    return {"companies": logos, "logos": logos}


@router.get("/Moonfin/Tmdb/PersonLinks")
async def moonfin_tmdb_person_links(tmdbId: str = Query(default=""), personId: str = Query(default="")):
    pid = personId or tmdbId
    data = await tmdb_get(f"person/{pid}/external_ids")
    return data or {}


@router.get("/Moonfin/Tmdb/Config")
@router.get("/Moonfin/Tmdb/Status")
async def moonfin_tmdb_status():
    key = get_tmdb_key()
    return {"enabled": bool(key), "configured": bool(key), "hasApiKey": bool(key), "apiKey": key}


@router.get("/Moonfin/Tmdb/{subpath:path}")
async def moonfin_tmdb_proxy(request: Request, subpath: str):
    key = get_tmdb_key()
    if not key:
        return JSONResponse(status_code=404, content={"error": "TMDB API key not configured"})
    qs = dict(request.query_params)
    headers = {"Accept": "application/json"}
    if len(key) > 45:
        headers["Authorization"] = f"Bearer {key}"
    else:
        qs.setdefault("api_key", key)
    cache_key = f"{subpath}?{sorted(qs.items())}"
    now = time.time()
    if cache_key in _TMDB_CACHE and now - _TMDB_CACHE[cache_key]["ts"] < 1800:
        return _TMDB_CACHE[cache_key]["data"]
    async with httpx.AsyncClient(timeout=15.0) as client:
        r = await client.get(f"https://api.themoviedb.org/3/{subpath}", params=qs, headers=headers)
        data = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
        if r.status_code == 200:
            _TMDB_CACHE[cache_key] = {"ts": now, "data": data}
        return JSONResponse(status_code=r.status_code, content=data)


# ---------------------------------------------------------
# OVERSEERR / JELLYSEERR ENDPOINTS
# ---------------------------------------------------------
@router.get("/Moonfin/Seerr/Config")
@router.get("/Moonfin/Seerr/Status")
async def moonfin_seerr():
    return {"enabled": True, "connected": True, "version": "1.0.0"}


@router.get("/Moonfin/Seerr/Api/settings/public")
async def moonfin_seerr_settings():
    return {"initialized": True, "applicationTitle": "Overseerr", "localLogin": True}


@router.get("/Moonfin/Seerr/Api/auth/me")
@router.post("/Moonfin/Seerr/Login")
@router.post("/Moonfin/Seerr/Api/auth/login")
async def moonfin_seerr_auth_me():
    return {
        "id": 1,
        "email": "admin@moonfin.local",
        "username": "admin",
        "userType": 1,
        "permissions": 2097151,
        "avatar": "",
        "createdAt": "2024-01-01T00:00:00.000Z",
        "updatedAt": "2024-01-01T00:00:00.000Z"
    }


@router.get("/Moonfin/Seerr/Api/movie/{tmdb_id}")
async def moonfin_seerr_movie(request: Request, tmdb_id: int):
    session = core.get_session(request)
    uid = session.get("user_id", "")
    match_id, tmdb_data = await match_tmdb_to_library(uid, str(tmdb_id), "movie")
    out = dict(tmdb_data)
    out["mediaInfo"] = {
        "id": tmdb_id,
        "tmdbId": tmdb_id,
        "status": 5 if match_id else 1,
        "mediaType": "movie",
        "jellyfinMediaId": match_id,
        "createdAt": "2024-01-01T00:00:00.000Z",
        "updatedAt": "2024-01-01T00:00:00.000Z"
    }
    return out


@router.get("/Moonfin/Seerr/Api/tv/{tmdb_id}")
async def moonfin_seerr_tv(request: Request, tmdb_id: int):
    session = core.get_session(request)
    uid = session.get("user_id", "")
    match_id, tmdb_data = await match_tmdb_to_library(uid, str(tmdb_id), "tv")
    out = dict(tmdb_data)
    out["mediaInfo"] = {
        "id": tmdb_id,
        "tmdbId": tmdb_id,
        "status": 5 if match_id else 1,
        "mediaType": "tv",
        "jellyfinMediaId": match_id,
        "createdAt": "2024-01-01T00:00:00.000Z",
        "updatedAt": "2024-01-01T00:00:00.000Z"
    }
    return out


@router.get("/Moonfin/Seerr/Api/search")
async def moonfin_seerr_search(request: Request, query: str = Query(default=""), page: int = Query(default=1)):
    session = core.get_session(request)
    uid = session.get("user_id", "")
    q = query.strip()
    if q.isdigit():
        mid, data = await match_tmdb_to_library(uid, q, "movie")
        if not mid:
            mid, data = await match_tmdb_to_library(uid, q, "tv")
        if data:
            data_copy = dict(data)
            data_copy["mediaInfo"] = {
                "id": int(q),
                "tmdbId": int(q),
                "status": 5 if mid else 1,
                "jellyfinMediaId": mid,
                "createdAt": "2024-01-01T00:00:00.000Z",
                "updatedAt": "2024-01-01T00:00:00.000Z"
            }
            return {"page": 1, "totalPages": 1, "totalResults": 1, "results": [data_copy]}
        return {"page": 1, "totalPages": 0, "totalResults": 0, "results": []}

    norm_q = core.norm_title_str(q)
    results = []
    with db.get_conn() as conn:
        _ensure_tmdb_index(conn)
        rows = conn.execute(
            "SELECT id, type, name, year, data_json FROM items WHERE user_id=? AND type IN ('Movie', 'Series')",
            (uid,)
        ).fetchall()
        for iid, itype, iname, iyear, dj_str in rows:
            if core.norm_title_str(iname) == norm_q:
                t_row = conn.execute("SELECT tmdb_id FROM tmdb_index WHERE user_id=? AND item_id=? LIMIT 1", (uid, iid)).fetchone()
                tid = t_row[0] if t_row and t_row[0] else ""
                if not tid:
                    dj = json.loads(dj_str) if dj_str else {}
                    tid = (dj.get("ProviderIds") or {}).get("Tmdb") or ""

                tid_int = int(tid) if str(tid).isdigit() else 0
                mtype = "movie" if itype == "Movie" else "tv"
                results.append({
                    "id": tid_int,
                    "mediaType": mtype,
                    "title": iname,
                    "name": iname,
                    "releaseDate": f"{iyear}-01-01" if iyear else "",
                    "mediaInfo": {
                        "id": tid_int,
                        "tmdbId": tid_int,
                        "status": 5,
                        "mediaType": mtype,
                        "jellyfinMediaId": iid,
                        "createdAt": "2024-01-01T00:00:00.000Z",
                        "updatedAt": "2024-01-01T00:00:00.000Z"
                    }
                })
    return {"page": page, "totalPages": 1, "totalResults": len(results), "results": results}


@router.get("/Moonfin/AnimeMarkers/Items")
@router.get("/Moonfin/PosterBadges/Items")
async def moonfin_item_overlays(request: Request, ids: str = Query(default="")):
    out = {}
    id_list = [x.strip() for x in ids.split(",") if x.strip()]
    rec_ids = [x for x in id_list if x.startswith("rec_")]
    if rec_ids:
        try:
            session = core.get_session(request)
            recs = await dvr._build_enriched_recordings(session)
            by_id = {r.get("Id"): r for r in recs}
            for rid in rec_ids:
                if (by_id.get(rid) or {}).get("Status") == "InProgress":
                    out[rid] = {
                        "badges": [{"text": "REC", "label": "REC", "type": "recording", "color": "#dc2626", "bgColor": "#dc2626", "textColor": "#ffffff"}],
                        "text": "REC",
                        "color": "#dc2626"
                    }
        except Exception:
            pass
    return {"items": out}


@router.get("/Moonfin/Notifications/Prefs")
@router.get("/Moonfin/WatchParty/Config")
@router.get("/Moonfin/Games/Libraries")
@router.get("/Moonfin/Pin")
async def moonfin_stubs():
    return {"enabled": False, "items": []}


# ---------------------------------------------------------
# USER VIEWS
# ---------------------------------------------------------
@router.get("/UserViews")
async def get_user_views(request: Request, user_id: str = ""):
    session = core.get_session(request)
    if _SYNC_USER_FN:
        asyncio.create_task(_SYNC_USER_FN(session))
    g_cfg = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG)
    views = []
    if g_cfg.get("enableLiveTv", True):
        views.append({"Name": "Live TV", "ServerId": core.SERVER_ID, "Id": core.LIVETV_VIEW_ID, "Type": "CollectionFolder", "CollectionType": "livetv", "IsFolder": True})
    if g_cfg.get("enableVodMovies", True):
        views.append({"Name": "Movies", "ServerId": core.SERVER_ID, "Id": core.MOVIES_VIEW_ID, "Type": "CollectionFolder", "CollectionType": "movies", "IsFolder": True})
    if g_cfg.get("enableVodSeries", True):
        views.append({"Name": "Shows", "ServerId": core.SERVER_ID, "Id": core.SERIES_VIEW_ID, "Type": "CollectionFolder", "CollectionType": "tvshows", "IsFolder": True})
    if get_tmdb_key():
        if g_cfg.get("enableTopTmdbMovies", True):
            views.append({"Name": "Top TMDB Movies", "ServerId": core.SERVER_ID, "Id": core.TOP_MOVIES_VIEW_ID, "Type": "CollectionFolder", "CollectionType": "movies", "IsFolder": True})
        if g_cfg.get("enableTopTmdbSeries", True):
            views.append({"Name": "Top TMDB Shows", "ServerId": core.SERVER_ID, "Id": core.TOP_SERIES_VIEW_ID, "Type": "CollectionFolder", "CollectionType": "tvshows", "IsFolder": True})
    if siriusxm.is_enabled():
        views.append({"Name": "SiriusXM", "ServerId": core.SERVER_ID, "Id": siriusxm.MUSIC_VIEW_ID, "Type": "CollectionFolder", "CollectionType": "music", "IsFolder": True})
    return {"Items": views, "TotalRecordCount": len(views)}
# Backward compatibility alias
_get_tmdb_key = get_tmdb_key
