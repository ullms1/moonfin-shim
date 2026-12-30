
TMDB_GENRE_NAMES = {
    28: "Action", 12: "Adventure", 16: "Animation", 35: "Comedy", 80: "Crime",
    99: "Documentary", 18: "Drama", 10751: "Family", 14: "Fantasy", 36: "History",
    27: "Horror", 10402: "Music", 9648: "Mystery", 10749: "Romance", 878: "Science Fiction",
    10770: "TV Movie", 53: "Thriller", 10752: "War", 37: "Western",
    10759: "Action & Adventure", 10762: "Kids", 10763: "News", 10764: "Reality",
    10765: "Sci-Fi & Fantasy", 10766: "Soap", 10767: "Talk", 10768: "War & Politics"
}

import time
import base64, json, os, secrets
from datetime import datetime, timezone
from fastapi import APIRouter, Request, HTTPException, Depends
from fastapi.responses import HTMLResponse

router = APIRouter()
ADMIN_CONFIG_FILE = "/data/moonbase_global_admin.json"
USER_SETTINGS_FILE = "/data/moonbase_user_settings.json"
SESSIONS_FILE = "/data/sessions.json"
SSE_SUBSCRIBERS = set()

import ipaddress

_DOCKER_NET = ipaddress.ip_network("172.16.0.0/12")

def is_lan_request(request: Request) -> bool:
    if request.headers.get("x-forwarded-for") or request.headers.get("x-real-ip") or request.headers.get("cf-connecting-ip") or request.headers.get("forwarded"):
        return False
    host = (request.client.host if request.client else "").strip()
    try:
        ip = ipaddress.ip_address(host)
        if ip in _DOCKER_NET:
            return False
        return ip.is_private or ip.is_loopback
    except Exception:
        return False

def check_admin_auth(request: Request):
    if not is_lan_request(request):
        raise HTTPException(status_code=403, detail="Admin interface is restricted to local LAN access only")
    u = os.getenv("ADMIN_USER", "").strip()
    p = os.getenv("ADMIN_PASS", "").strip()
    if not u and not p:
        return True
    auth = request.headers.get("Authorization", "")
    if not auth.startswith("Basic "):
        raise HTTPException(status_code=401, detail="Unauthorized", headers={"WWW-Authenticate": "Basic"})
    try:
        user, pw = base64.b64decode(auth[6:]).decode("utf-8").split(":", 1)
    except Exception:
        raise HTTPException(status_code=401, detail="Unauthorized", headers={"WWW-Authenticate": "Basic"})
    if not (secrets.compare_digest(user, u) and secrets.compare_digest(pw, p)):
        raise HTTPException(status_code=401, detail="Invalid credentials", headers={"WWW-Authenticate": "Basic"})
    return True

DEFAULT_GLOBAL_CONFIG = {
    "enforceGlobal": True, "allowUserOverrides": False,
    "enableLiveTv": True, "enableVodMovies": True, "enableVodSeries": True, "enableSiriusXmMusic": True, "sxmAutoReloadOnSongChange": True, "sxmSongDelaySec": 55, "enableTopTmdbMovies": True, "enableTopTmdbSeries": True, "watchedThresholdPct": 85, "nextUpOutroSeconds": 45, "tmdbMinVotes": 400, "tmdbTopLimit": 1000,
    "profile": {
        "visualTheme": "moonfin", "oledMode": "off", "navbarPosition": "top",
        "detailScreenStyle": "frost", "homeRowsStyle": "v2",
        "liveTvChannelSortBy": "number", "liveTvCategoryDisplay": "both",
        "liveTvChannelGroups": True, "maxBitrate": "120", "subtitleMode": "none",
        "stillWatchingBehavior": "disabled", "skipBackLength": 10000, "skipForwardLength": 30000,
        "screensaverEnabled": True, "screensaverTimeout": "m5", "use24HourClock": False,
        "updateNotificationsEnabled": True, "mediaBarEnabled": False,
        "mergeContinueWatchingNextUp": True, "autoplayNextEpisode": True,
        "showPosterLabels": True, "libraryCardTitles": True,
        "homeSections": [
            {"id": "resume", "type": "resume", "title": "Continue Watching", "enabled": True, "order": 0},
            {"id": "smalllibrarytiles", "type": "smalllibrarytiles", "title": "My Media", "enabled": True, "order": 1},
            {"id": "favoriteseries", "type": "favoriteseries", "title": "Favorite Series", "enabled": True, "order": 2},
            {"id": "tmdb_popular_tv", "type": "tmdb_popular_tv", "title": "Popular Shows (TMDB)", "enabled": True, "order": 3},
            {"id": "tmdb_popular_movies", "type": "tmdb_popular_movies", "title": "Popular Movies (TMDB)", "enabled": True, "order": 4}
        ],
        "homeRowOrder": [
            "resume", "smalllibrarytiles", "favoriteseries", "tmdb_popular_tv", "tmdb_popular_movies"
        ]
    }
}

def load_json(path, fallback):
    if os.path.exists(path):
        try:
            with open(path, "r") as f:
                return json.load(f)
        except Exception:
            pass
    return fallback

def save_json(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        json.dump(data, f, indent=2)
def _ensure_v2_config(g: dict) -> dict:
    if not isinstance(g, dict): g = {}
    if "globalDefaults" not in g or not isinstance(g.get("globalDefaults"), dict):
        bp = dict(g.get("profile") or DEFAULT_GLOBAL_CONFIG["profile"])
        mp = dict(bp, **(g.get("mobileProfile") or {}))
        g["globalDefaults"] = {"tv": dict(bp), "desktop": dict(bp), "mobile": mp}
    for d in ("tv", "desktop", "mobile"): g["globalDefaults"].setdefault(d, dict(DEFAULT_GLOBAL_CONFIG["profile"]))
    if "globalLocks" not in g or not isinstance(g.get("globalLocks"), dict):
        bl = dict(g.get("lockedFields") or {})
        ml = dict(bl, **(g.get("mobileLockedFields") or {}))
        g["globalLocks"] = {"tv": dict(bl), "desktop": dict(bl), "mobile": ml}
    for d in ("tv", "desktop", "mobile"): g["globalLocks"].setdefault(d, {})
    up = g.get("userProfiles") if isinstance(g.get("userProfiles"), dict) else {}
    for uid, val in list(up.items()):
        if isinstance(val, dict) and not any(k in val for k in ("tv", "desktop", "mobile")):
            mu = dict(val, **((g.get("userMobileProfiles") or {}).get(uid) or {}))
            up[uid] = {"tv": dict(val), "desktop": dict(val), "mobile": mu}
        elif isinstance(val, dict):
            for d in ("tv", "desktop", "mobile"): val.setdefault(d, dict(g["globalDefaults"][d]))
    g["userProfiles"] = up
    ul = g.get("userLocks") if isinstance(g.get("userLocks"), dict) else {}
    lul = g.get("userLockedFields") or {}
    for uid in set(list(up.keys()) + list(lul.keys())):
        cu = ul.get(uid)
        if not isinstance(cu, dict) or not any(k in cu for k in ("tv", "desktop", "mobile")):
            bu = dict(lul.get(uid) or {})
            ul[uid] = {d: dict(g["globalLocks"][d], **bu) for d in ("tv", "desktop", "mobile")}
        else:
            for d in ("tv", "desktop", "mobile"): cu.setdefault(d, dict(g["globalLocks"][d]))
    g["userLocks"] = ul
    return g

def resolve_settings_for_user(user_id: str, device_type: str = "tv"):
    global_cfg = _ensure_v2_config(load_json(ADMIN_CONFIG_FILE, DEFAULT_GLOBAL_CONFIG))
    user_all = load_json(USER_SETTINGS_FILE, {})
    dev_key = (device_type or "tv").lower()
    if dev_key not in ("tv", "desktop", "mobile"): dev_key = "tv"
    u_dev_prof = dict(global_cfg["globalDefaults"].get(dev_key) or {})
    u_dev_locks = dict(global_cfg["globalLocks"].get(dev_key) or {})
    u_dev_map = (global_cfg.get("userProfiles") or {}).get(user_id)
    if isinstance(u_dev_map, dict):
        if isinstance(u_dev_map.get(dev_key), dict): u_dev_prof.update(u_dev_map[dev_key])
        u_lock_map = (global_cfg.get("userLocks") or {}).get(user_id) or {}
        if isinstance(u_lock_map.get(dev_key), dict): u_dev_locks.update(u_lock_map[dev_key])
    u_saved_raw = user_all.get(user_id) if isinstance(user_all, dict) else {}
    if isinstance(u_saved_raw, dict):
        if isinstance(u_saved_raw.get(dev_key), dict):
            u_saved_dev = u_saved_raw[dev_key]
        elif dev_key == "tv" and isinstance(u_saved_raw.get("profile"), dict):
            u_saved_dev = u_saved_raw["profile"]
        else:
            u_saved_dev = {}
    else:
        u_saved_dev = {}
    _pushed_keys = set(global_cfg.get("_pushedKeys") or []) if time.time() < float(global_cfg.get("_pushedUntil") or 0) else set()
    merged, enf_list = dict(u_dev_prof), []
    for k in (set(merged.keys()) | set(u_saved_dev.keys()) | set(u_dev_locks.keys())):
        if bool(u_dev_locks.get(k, False)):
            if k in u_dev_prof: merged[k] = u_dev_prof[k]
            enf_list.append(k)
        elif k in _pushed_keys and k in u_dev_prof:
            merged[k] = u_dev_prof[k]; enf_list.append(k)
        elif k in u_saved_dev: merged[k] = u_saved_dev[k]
        elif k in u_dev_prof: merged[k] = u_dev_prof[k]
    if isinstance(merged.get("homeSections"), list):
        merged["homeSections"] = [s for s in merged["homeSections"] if not (isinstance(s, dict) and s.get("type") == "onnow")]
        for idx_s, sec in enumerate(merged["homeSections"]):
            if isinstance(sec, dict):
                if sec.get("type") and not sec.get("id"): sec["id"] = sec["type"]
                sec["order"] = idx_s; sec["serverId"] = "d15p4tch-m00n-f1n0-5h1m-000000000001"
                if sec.get("kind") != "custom": sec["kind"] = "builtin"
        merged["homeRowOrder"] = [s["type"] for s in merged["homeSections"] if isinstance(s, dict) and s.get("type") and s.get("enabled")]
        if "homeSections" in enf_list:
            for _rk in ("homeRowOrder", "homeRows", "rows"):
                if _rk not in enf_list: enf_list.append(_rk)
        _on = set(merged["homeRowOrder"])
        merged["displayFavoritesRows"] = any(t.startswith("favorite") for t in _on)
        merged["displayCollectionsRows"] = "collections" in _on
        merged["displayGenresRows"] = "genres" in _on
        merged["displayPlaylistsRows"] = "playlists" in _on
        merged["displayStudiosRows"] = "studios" in _on
        merged["displayRewatchRow"] = "rewatch" in _on
        merged["displayActiveRecordingsRow"] = "activerecordings" in _on
    if (global_cfg.get("mdblistApiKey") or "").strip():
        merged["mdblistApiKey"] = global_cfg["mdblistApiKey"].strip(); merged["mdblistEnabled"] = True
    for gf in ("enableSettingsSync", "enableSocketRelay", "studioLogosEnabled", "recommendationsProviderEnabled", "smartSearchEnabled"):
        if gf in global_cfg: merged[gf] = bool(global_cfg[gf])
    tmdb_k = (global_cfg.get("tmdbApiKey") or "").strip()
    if tmdb_k:
        merged["tmdbApiKey"] = tmdb_k; merged["tmdbEnabled"] = True; merged["tmdbConfigured"] = True; merged["hasTmdbApiKey"] = True; merged["tmdbAvailable"] = True
    merged["liveTvChannelGroups"] = True; merged["liveTvChannelGroupsSupported"] = True; merged.setdefault("liveTvCategoryDisplay", "both")
    for _gk in ("liveTvChannelGroups", "liveTvChannelGroupsSupported"):
        if _gk not in enf_list: enf_list.append(_gk)
    for _str_k in ("browsingBlur", "detailsScreenBlur"):
        if _str_k in merged and merged[_str_k] not in ("", None):
            merged[_str_k] = str(merged[_str_k])
    ts = global_cfg.get("_updatedAt") or datetime.now(timezone.utc).isoformat()
    rev = int(global_cfg.get("_revision", 1))
    _mw = {**merged, "enforcedByAdmin": len(enf_list) > 0, "enforcedFields": enf_list, "lockedFields": enf_list}
    return {**_mw, "tmdbApiKey": tmdb_k, "tmdbEnabled": bool(tmdb_k), "profile": _mw, "settings": _mw, "profileType": dev_key, "deviceType": dev_key, "clientId": "moonfin-admin", "updatedAt": ts, "timestamp": ts, "version": rev, "revision": rev, "enforcedByAdmin": len(enf_list) > 0, "enforcedFields": enf_list, "lockedFields": enf_list}

async def broadcast_settings_update():
    for q in list(SSE_SUBSCRIBERS):
        try: q.put_nowait("settings_updated")
        except Exception: pass

@router.get("/admin/api/state", dependencies=[Depends(check_admin_auth)])
async def get_admin_state():
    g = _ensure_v2_config(load_json(ADMIN_CONFIG_FILE, DEFAULT_GLOBAL_CONFIG))
    if not (g.get("dispatcharrUrl") or "").strip(): g["dispatcharrUrl"] = os.getenv("DISPATCHARR_URL", "").strip()
    if not (g.get("serverName") or "").strip(): g["serverName"] = os.getenv("SERVER_NAME", "Moonfin Dispatcharr").strip()
    if not (g.get("serverPublicUrl") or "").strip(): g["serverPublicUrl"] = os.getenv("SHIM_PUBLIC_URL", "").strip()
    if not (g.get("dispatcharrApiKey") or "").strip(): g["dispatcharrApiKey"] = os.getenv("DISPATCHARR_API_KEY", "").strip()
    if not (g.get("dispatcharrUser") or "").strip(): g["dispatcharrUser"] = os.getenv("DISPATCHARR_USER", "").strip()
    if not (g.get("dispatcharrPass") or "").strip(): g["dispatcharrPass"] = os.getenv("DISPATCHARR_PASS", "").strip()
    u_all = load_json(USER_SETTINGS_FILE, {})
    sess = load_json(SESSIONS_FILE, {})
    users = {uid: uid for uid in u_all.keys()}
    for s in (sess.values() if isinstance(sess, dict) else []):
        if isinstance(s, dict) and (s.get("user_id") or s.get("UserId")):
            uid = s.get("user_id") or s.get("UserId")
            users[uid] = s.get("username") or s.get("Name") or uid
    dirty_g = False
    for uid in users.keys():
        if uid not in g["userProfiles"]: g["userProfiles"][uid] = {d: dict(g["globalDefaults"][d]) for d in ("tv", "desktop", "mobile")}; dirty_g = True
        if uid not in g["userLocks"]: g["userLocks"][uid] = {d: dict(g["globalLocks"][d]) for d in ("tv", "desktop", "mobile")}; dirty_g = True
    if dirty_g: save_json(ADMIN_CONFIG_FILE, g)
    g_view = json.loads(json.dumps(g))
    for uid, u_rec in (u_all.items() if isinstance(u_all, dict) else []):
        if not isinstance(u_rec, dict) or uid not in g_view["userProfiles"]: continue
        for d in ("tv", "desktop", "mobile"):
            c_prof = u_rec.get(d) if isinstance(u_rec.get(d), dict) else (u_rec.get("profile") if d == "tv" and isinstance(u_rec.get("profile"), dict) else {})
            u_lk = ((g_view.get("userLocks") or {}).get(uid) or {}).get(d) or {}
            for k, v in (c_prof or {}).items():
                if not u_lk.get(k, False): g_view["userProfiles"][uid][d][k] = v
    return {"global": g_view, "users": users, "userProfiles": u_all}

@router.post("/admin/api/global", dependencies=[Depends(check_admin_auth)])
async def save_admin_global(request: Request, push: bool = True):
    payload = _ensure_v2_config(await request.json())
    cur = _ensure_v2_config(load_json(ADMIN_CONFIG_FILE, DEFAULT_GLOBAL_CONFIG))
    payload["_revision"] = int(cur.get("_revision", 1)) + 1
    payload["_updatedAt"] = datetime.now(timezone.utc).isoformat()
    payload["profile"] = dict(payload["globalDefaults"]["tv"])
    payload["mobileProfile"] = dict(payload["globalDefaults"]["mobile"])
    payload["lockedFields"] = dict(payload["globalLocks"]["tv"])
    payload["mobileLockedFields"] = dict(payload["globalLocks"]["mobile"])
    _pk = set()
    for d in ("tv", "desktop", "mobile"):
        od, nd = cur["globalDefaults"].get(d) or {}, payload["globalDefaults"].get(d) or {}
        for k in (set(od.keys()) | set(nd.keys())):
            if od.get(k) != nd.get(k): _pk.add(k)
    for uid in (set((cur.get("userProfiles") or {}).keys()) | set((payload.get("userProfiles") or {}).keys())):
        for d in ("tv", "desktop", "mobile"):
            od = ((cur.get("userProfiles") or {}).get(uid) or {}).get(d) or {}
            nd = ((payload.get("userProfiles") or {}).get(uid) or {}).get(d) or {}
            for k in (set(od.keys()) | set(nd.keys())):
                if od.get(k) != nd.get(k): _pk.add(k)
    if push and _pk:
        payload["_pushedKeys"] = sorted(_pk); payload["_pushedUntil"] = time.time() + 300.0
    save_json(ADMIN_CONFIG_FILE, payload)
    try:
        u_sync_all = load_json(USER_SETTINGS_FILE, {})
        if not isinstance(u_sync_all, dict): u_sync_all = {}
        for uid, u_profs in (payload.get("userProfiles") or {}).items():
            if not isinstance(u_profs, dict): continue
            u_rec = u_sync_all.setdefault(uid, {})
            for d in ("tv", "desktop", "mobile"):
                d_prof, d_locks = u_profs.get(d) or {}, ((payload.get("userLocks") or {}).get(uid) or {}).get(d) or {}
                u_rec.setdefault(d, {})
                for k, v in d_prof.items():
                    if d_locks.get(k, False): u_rec[d].pop(k, None)
                    elif k in _pk: u_rec[d][k] = v
                if d == "tv": u_rec["profile"] = dict(u_rec[d])
        save_json(USER_SETTINGS_FILE, u_sync_all)
    except Exception: pass
    try:
        import shim
        if (payload.get("dispatcharrUrl") or "").strip(): shim.DISPATCHARR_URL = payload["dispatcharrUrl"].strip().rstrip("/")
        if payload.get("dispatcharrApiKey") is not None: os.environ["DISPATCHARR_API_KEY"] = payload["dispatcharrApiKey"].strip()
        if payload.get("dispatcharrUser") is not None: os.environ["DISPATCHARR_USER"] = payload["dispatcharrUser"].strip()
        if payload.get("dispatcharrPass") is not None: os.environ["DISPATCHARR_PASS"] = payload["dispatcharrPass"].strip()
        _u_bs = (payload.get("dispatcharrUser") or os.getenv("DISPATCHARR_USER") or "").strip()
        _p_bs = (payload.get("dispatcharrPass") or os.getenv("DISPATCHARR_PASS") or "").strip()
        if _u_bs and _p_bs:
            try:
                import shim
                _s_all = shim.load_json(shim.SESSIONS_FILE, {})
                if not isinstance(_s_all, dict): _s_all = {}
                if not any(s.get("username") == _u_bs for s in _s_all.values() if isinstance(s, dict)):
                    _s_all["admin_bootstrap_session"] = {"user_id": "563a127d-87fe-5d90-bc5e-a719a2965f50", "username": _u_bs, "password": _p_bs}
                    shim.save_json(shim.SESSIONS_FILE, _s_all)
            except Exception: pass
    except Exception: pass
    if push: await broadcast_settings_update()
    return {"status": "ok", "pushed": push, "subscribersNotified": len(SSE_SUBSCRIBERS) if push else 0}

@router.post("/admin/api/promote/{user_id}", dependencies=[Depends(check_admin_auth)])
async def promote_user_to_global(user_id: str):
    u_all = load_json(USER_SETTINGS_FILE, {})
    if user_id not in u_all:
        raise HTTPException(status_code=404, detail="No saved TV settings")
    raw = u_all[user_id]
    inner = raw.get("profile", raw) if isinstance(raw, dict) else {}
    g = load_json(ADMIN_CONFIG_FILE, DEFAULT_GLOBAL_CONFIG)
    g["profile"] = dict(inner) if isinstance(inner, dict) else {}
    g["_revision"] = int(g.get("_revision", 1)) + 1
    g["_updatedAt"] = datetime.now(timezone.utc).isoformat()
    save_json(ADMIN_CONFIG_FILE, g)
    await broadcast_settings_update()
    return {"status": "promoted"}

_WATCH_IMPORT_STATUS = {"running": False, "text": ""}

@router.get("/admin/api/import-status", dependencies=[Depends(check_admin_auth)])
async def get_watch_import_status():
    return _WATCH_IMPORT_STATUS

async def _run_watch_import_task(target_uid: str, srv_url: str, api_key: str, src_user: str, sess: dict):
    global _WATCH_IMPORT_STATUS
    import asyncio, httpx, db, shim
    from datetime import datetime, timezone
    _WATCH_IMPORT_STATUS = {"running": True, "ok": None, "text": "Connecting to Emby/Jellyfin..."}
    try:
        hdrs = {"X-Emby-Token": api_key, "Accept": "application/json"}
        async with httpx.AsyncClient(timeout=90.0, follow_redirects=True) as client:
            api_base = srv_url
            ur = await client.get(f"{api_base}/Users", params={"api_key": api_key}, headers=hdrs)
            if ur.status_code != 200 and not api_base.lower().endswith("/emby"):
                ur2 = await client.get(f"{api_base}/emby/Users", params={"api_key": api_key}, headers=hdrs)
                if ur2.status_code == 200:
                    api_base = f"{api_base}/emby"
                    ur = ur2
            if ur.status_code != 200:
                _WATCH_IMPORT_STATUS = {"running": False, "ok": False, "text": f"Failed to query {api_base}/Users (HTTP {ur.status_code})"}
                return
            ulist = ur.json() if isinstance(ur.json(), list) else []
            matched_u = next((u for u in ulist if not src_user or str(u.get("Id", "")).lower() == src_user.lower() or str(u.get("Name", "")).lower() == src_user.lower()), None)
            if not matched_u:
                _WATCH_IMPORT_STATUS = {"running": False, "ok": False, "text": f"User '{src_user}' not found on Emby/Jellyfin"}
                return
            src_uid, src_name = matched_u["Id"], matched_u.get("Name", matched_u["Id"])

            # 1. Fetch Emby Series Metadata (detect HideFromResume and ProductionYear)
            emby_ser_info = {}
            hidden_series_names = set()
            sr_h = await client.get(f"{api_base}/Users/{src_uid}/Items", params={"api_key": api_key, "Recursive": "true", "IncludeItemTypes": "Series", "Fields": "ProviderIds,UserData,ProductionYear", "EnableImages": "false"}, headers=hdrs)
            if sr_h.status_code == 200:
                for s_it in ((sr_h.json() or {}).get("Items") or []):
                    es_id = str(s_it.get("Id") or "")
                    s_tid = str((s_it.get("ProviderIds") or {}).get("Tmdb") or "")
                    s_name = s_it.get("Name") or ""
                    s_yr = s_it.get("ProductionYear")
                    ud_s = s_it.get("UserData") or {}
                    if es_id:
                        emby_ser_info[es_id] = {"tmdb": s_tid, "name": s_name, "year": s_yr, "hide": bool(ud_s.get("HideFromResume"))}
                    if ud_s.get("HideFromResume") and s_name:
                        hidden_series_names.add(shim._norm_title_str(s_name))

            # 2. Fetch Active Resume Items (In-progress movies and episodes)
            active_resume_ids = set()
            resume_rank_map = {}
            by_ext_id = {}
            rr = await client.get(f"{api_base}/Users/{src_uid}/Items/Resume", params={"api_key": api_key, "MediaTypes": "Video", "Limit": 150, "Fields": "ProviderIds,UserData,SeriesName,ParentIndexNumber,IndexNumber,ProductionYear,SeriesId"}, headers=hdrs)
            if rr.status_code == 200:
                for r_idx, r_it in enumerate((rr.json() or {}).get("Items") or []):
                    if r_it.get("Id"):
                        active_resume_ids.add(r_it["Id"])
                        resume_rank_map[r_it["Id"]] = r_idx
                        by_ext_id[r_it["Id"]] = r_it

            # 3. Fetch Active NextUp Items (The next unwatched episode of in-progress series)
            active_nextup_ep_ids = set()
            active_nextup_series_ids = set()
            direct_cw_norms = set()
            for r_it in by_ext_id.values():
                nm_c = r_it.get("SeriesName") or r_it.get("Name")
                if nm_c: direct_cw_norms.add(shim._norm_title_str(nm_c))

            for nu_url in (f"{api_base}/Users/{src_uid}/Items/NextUp", f"{api_base}/Shows/NextUp"):
                nu_r = await client.get(nu_url, params={"api_key": api_key, "UserId": src_uid, "Limit": 150, "Fields": "ProviderIds,UserData,SeriesName,ParentIndexNumber,IndexNumber,ProductionYear,SeriesId"}, headers=hdrs)
                if nu_r.status_code == 200:
                    for n_it in ((nu_r.json() or {}).get("Items") or []):
                        nid = n_it.get("Id")
                        if nid:
                            active_nextup_ep_ids.add(nid)
                            by_ext_id.setdefault(nid, n_it)
                        if n_it.get("SeriesId"):
                            active_nextup_series_ids.add(str(n_it["SeriesId"]))
                        if n_it.get("SeriesName"):
                            direct_cw_norms.add(shim._norm_title_str(n_it["SeriesName"]))
                    if active_nextup_series_ids:
                        break

            # 3b. Fetch Favorite Live TV Channels from Emby
            emby_fav_chans = []
            try:
                _WATCH_IMPORT_STATUS["text"] = f"Fetching favorite channels from {src_name}..."
                cr = await client.get(f"{api_base}/LiveTv/Channels", params={"api_key": api_key, "UserId": src_uid}, headers=hdrs)
                if cr.status_code == 200:
                    emby_chans = (cr.json() or {}).get("Items") or []
                    emby_fav_chans = [c for c in emby_chans if (c.get("UserData") or {}).get("IsFavorite")]
            except Exception as ex_fc:
                print("[WATCH IMPORT CHANNELS FETCH WARN]", ex_fc)

            # 4. Fetch All Played and Favorite Items
            for flt in ("IsPlayed", "IsFavorite"):
                _WATCH_IMPORT_STATUS["text"] = f"Fetching {flt} items from {src_name}..."
                ir = await client.get(f"{api_base}/Users/{src_uid}/Items", params={"api_key": api_key, "Recursive": "true", "IncludeItemTypes": "Movie,Episode", "Filters": flt, "Fields": "ProviderIds,UserData,SeriesName,ParentIndexNumber,IndexNumber,ProductionYear,SeriesId", "EnableImages": "false"}, headers=hdrs)
                if ir.status_code != 200:
                    _WATCH_IMPORT_STATUS = {"running": False, "ok": False, "text": f"Failed fetching {flt} (HTTP {ir.status_code})"}
                    return
                for row_it in ((ir.json() or {}).get("Items") or []):
                    if row_it.get("Id"):
                        by_ext_id.setdefault(row_it["Id"], row_it)

            ext_items = list(by_ext_id.values())

        # 5. Calculate real series last played dates from watched episode history
        series_last_played = {}
        for it in ext_items:
            if it.get("Type") == "Episode":
                es_id = str(it.get("SeriesId") or "")
                ud_it = it.get("UserData") or {}
                lp = ud_it.get("LastPlayedDate") or ""
                if es_id and lp:
                    if es_id not in series_last_played or lp > series_last_played[es_id]:
                        series_last_played[es_id] = lp

        _WATCH_IMPORT_STATUS["text"] = f"Matching {len(ext_items)} items against Dispatcharr library..."
        movies, _ = await shim.fetch_dispatcharr_vod(sess)
        series, _ = await shim.fetch_dispatcharr_series(sess)
        
        tmdb_to_id = {}
        with db.get_conn() as conn:
            shim._ensure_tmdb_index(conn)
            for r in conn.execute("SELECT tmdb_id, item_id FROM tmdb_index").fetchall():
                tmdb_to_id[str(r[0])] = r[1]

        mov_by_norm, ser_by_key = {}, {}
        for m in movies:
            nn = shim._norm_title_str(m.get("Name", ""))
            if nn: mov_by_norm.setdefault(nn, []).append(m)
        for s in series:
            s_name = s.get("Name", "")
            s_yr = s.get("ProductionYear")
            sk = shim._series_identity_key(s_name, s_yr) if hasattr(shim, "_series_identity_key") else shim._norm_title_str(s_name)
            if sk: ser_by_key.setdefault(sk, []).append(s)

        def _resolve_emby_series(ep_it):
            es_id = str(ep_it.get("SeriesId") or "")
            s_meta = emby_ser_info.get(es_id, {})
            ser_tid = str(s_meta.get("tmdb") or (ep_it.get("ProviderIds") or {}).get("TmdbSeries") or "")
            sid = tmdb_to_id.get(ser_tid) if ser_tid else None
            if sid and str(sid).startswith("series_"):
                return [sid]

            s_name = ep_it.get("SeriesName") or s_meta.get("name") or ""
            s_yr = s_meta.get("year") or ep_it.get("ProductionYear")
            sk = shim._series_identity_key(s_name, s_yr)
            cands = ser_by_key.get(sk) or []
            # Strict year matching: If year was provided, do not fall back to other years!
            if not cands and not s_yr and s_name:
                sk_loose = shim._norm_title_str(s_name)
                for k, v in ser_by_key.items():
                    if k.startswith(sk_loose):
                        cands = v
                        break
            if not cands and s_name:
                sk_loose = shim._norm_title_str(s_name)
                for k, v in ser_by_key.items():
                    if k.startswith(sk_loose):
                        cands = v
                        break
            return [c["Id"] for c in cands if c.get("Id")]

        needed_sids = set()
        for it in ext_items:
            if it.get("Type") == "Episode":
                for sid in _resolve_emby_series(it):
                    needed_sids.add(sid)

        series_ep_cache, sem, done_s, total_s = {}, asyncio.Semaphore(16), 0, len(needed_sids)
        async def _load_ser(sid_val):
            nonlocal done_s
            s_num_str = sid_val.replace("series_", "")
            hyd = await asyncio.to_thread(shim._hydrate_series_sqlite_sync, s_num_str)
            if hyd and hyd[1]:
                series_ep_cache[sid_val] = {(int(e.get("ParentIndexNumber") or 1), int(e.get("IndexNumber") or 0)): e for e in hyd[1]}
                done_s += 1
                return
            async with sem:
                try:
                    async with httpx.AsyncClient(timeout=20.0) as cl:
                        sr = await cl.get(f"{shim.DISPATCHARR_URL}/player_api.php", params={"username": sess["username"], "password": sess["password"], "action": "get_series_info", "series_id": s_num_str})
                        sdata = sr.json() if sr.status_code == 200 and isinstance(sr.json(), dict) else {}
                    s_name = (sdata.get("info") or {}).get("name") or sid_val
                    s_cov = (sdata.get("info") or {}).get("cover") or ""
                    ep_map_fast = {}
                    for sk, elist in (sdata.get("episodes") or {}).items():
                        if not isinstance(elist, list): continue
                        sn_i = int(sk) if str(sk).isdigit() else 1
                        for ep in elist:
                            eid = ep.get("id")
                            en_i = int(ep.get("episode_num") or 1)
                            if not eid: continue
                            ep_map_fast[(sn_i, en_i)] = {
                                "Name": ep.get("title") or f"Episode {en_i}", "ServerId": shim.SERVER_ID,
                                "Id": f"ep_{eid}", "Type": "Episode", "MediaType": "Video", "IsFolder": False,
                                "SeriesId": sid_val, "SeriesName": s_name, "SeasonId": f"season_{s_num_str}_{sn_i}",
                                "SeasonName": f"Season {sn_i}", "ParentIndexNumber": sn_i, "IndexNumber": en_i,
                                "RunTimeTicks": 2700 * 10_000_000, "_ContainerExt": ep.get("container_extension") or "mp4",
                                **({"ImageTags": {"Primary": "thumb"}, "_LogoUrl": s_cov} if s_cov else {})
                            }
                    series_ep_cache[sid_val] = ep_map_fast
                except Exception:
                    series_ep_cache[sid_val] = {}
                done_s += 1
                if done_s % 20 == 0 or done_s == total_s:
                    _WATCH_IMPORT_STATUS["text"] = f"Loading episodes ({done_s}/{total_s} series)..."

        if needed_sids:
            await asyncio.gather(*(_load_ser(s_id) for s_id in needed_sids))

        imported_movies = imported_eps = imported_favs = imported_fav_chans = skipped = 0
        emby_nu_ep_ids = []
        unmatched_names = []
        pb_all = shim._get_pb_mem()
        u_pb = pb_all.setdefault(target_uid, {})
        ws_rows, ep_item_rows = [], []
        seen_ep_insert_ids = set()

        # Insert ALL episodes of active series into SQLite so total episode counts and unplayed badges are 100% accurate!
        for sid_cached, ep_dict in series_ep_cache.items():
            for ep_obj_full in ep_dict.values():
                eid_full = ep_obj_full.get("Id")
                if eid_full and eid_full not in seen_ep_insert_ids:
                    seen_ep_insert_ids.add(eid_full)
                    ep_item_rows.append((
                        target_uid,
                        eid_full,
                        ep_obj_full.get("Type", "Episode"),
                        ep_obj_full.get("Name", ""),
                        ep_obj_full.get("ProductionYear"),
                        ep_obj_full.get("PremiereDate", ""),
                        ep_obj_full.get("DateCreated", ""),
                        json.dumps(ep_obj_full)
                    ))

        for it in ext_items:
            itype, ud = it.get("Type"), (it.get("UserData") or {})
            played = bool(ud.get("Played"))
            es_id = str(it.get("SeriesId") or "")
            s_meta = emby_ser_info.get(es_id, {})
            
            # Explicit HideFromResume check
            hide_res = bool(ud.get("HideFromResume")) or bool(s_meta.get("hide")) or (itype == "Episode" and shim._norm_title_str(it.get("SeriesName") or "") in hidden_series_names)
            in_emby_resume = (it.get("Id") in active_resume_ids) and (not hide_res)
            is_nextup = (it.get("Id") in active_nextup_ep_ids) and (not hide_res)
            
            ticks = int(ud.get("PlaybackPositionTicks") or 0) if (not played and in_emby_resume) else 0
            is_fav = bool(ud.get("IsFavorite"))
            
            # True Chronological Timestamp matching Emby home screen order
            from datetime import timedelta as _td
            _base_now = datetime.now(timezone.utc)
            last_dt = ud.get("LastPlayedDate") or ""
            if in_emby_resume:
                # Emby returns resume items in exact chronological order (item 0 = newest)
                r_rank = resume_rank_map.get(it.get("Id"), 0) if "resume_rank_map" in locals() else 0
                last_dt = last_dt or (_base_now - _td(minutes=r_rank * 15)).isoformat()
            elif is_nextup:
                if es_id in series_last_played:
                    last_dt = series_last_played[es_id]
                else:
                    n_rank = nextup_rank_map.get(it.get("Id"), 0) if "nextup_rank_map" in locals() else 0
                    last_dt = (_base_now - _td(minutes=60 + n_rank * 15)).isoformat()
            if not last_dt:
                last_dt = "1970-01-01T00:00:00+00:00"

            if not (played or ticks > 0 or is_fav or in_emby_resume or is_nextup):
                continue

            if itype == "Movie":
                pids = it.get("ProviderIds") or {}
                tid = str(pids.get("Tmdb") or "")
                target_id = tmdb_to_id.get(tid) if tid else None
                if not target_id or not str(target_id).startswith("vod_"):
                    yr = it.get("ProductionYear")
                    cands = mov_by_norm.get(shim._norm_title_str(it.get("Name", ""))) or []
                    hit = next((c for c in cands if not yr or not c.get("ProductionYear") or abs(int(c["ProductionYear"]) - int(yr)) <= 1), None)
                    target_id = hit["Id"] if hit else None

                if not target_id:
                    skipped += 1
                    unmatched_names.append(f"Movie: {it.get('Name', '')} ({it.get('ProductionYear', '')})")
                    continue

                ws_rows.append((target_uid, target_id, ticks, 1 if played else 0, last_dt))
                u_pb[target_id] = {"PlaybackPositionTicks": ticks, "PlayCount": (1 if played else 0), "IsFavorite": is_fav, "Played": played, "HideFromResume": hide_res, "LastPlayedDate": last_dt}
                imported_movies += 1
                if is_fav: imported_favs += 1

            elif itype == "Episode":
                cand_sids = _resolve_emby_series(it)
                if not cand_sids:
                    skipped += 1
                    unmatched_names.append(f"Episode: {it.get('SeriesName', '')} - {it.get('Name', '')}")
                    continue

                s_num_e = int(it.get("ParentIndexNumber") or 1)
                e_num_e = int(it.get("IndexNumber") or 0)
                ser_id = cand_sids[0]
                ep_obj = None
                ep_title_norm = shim._norm_title_str(it.get("Name") or "")
                
                for c_sid in cand_sids:
                    s_map = series_ep_cache.get(c_sid) or {}
                    found_ep = s_map.get((s_num_e, e_num_e))
                    if not found_ep and ep_title_norm:
                        found_ep = next((ev for ev in s_map.values() if shim._norm_title_str(ev.get("Name") or "") == ep_title_norm), None)
                    if found_ep:
                        ser_id = c_sid
                        ep_obj = found_ep
                        break

                if not ep_obj:
                    skipped += 1
                    unmatched_names.append(f"Episode: {it.get('SeriesName', '')} S{s_num_e}E{e_num_e} - {it.get('Name', '')}")
                    continue

                ep_id = ep_obj["Id"]
                ep_item_rows.append((target_uid, ep_id, ep_obj.get("Type", "Episode"), ep_obj.get("Name", ""), ep_obj.get("ProductionYear"), ep_obj.get("PremiereDate", ""), ep_obj.get("DateCreated", ""), json.dumps(ep_obj)))
                ws_rows.append((target_uid, ep_id, ticks, 1 if played else 0, last_dt))
                u_pb[ep_id] = {"PlaybackPositionTicks": ticks, "PlayCount": (1 if played else 0), "IsFavorite": is_fav, "Played": played, "HideFromResume": hide_res, "LastPlayedDate": last_dt}
                
                if is_nextup and not played:
                    if ep_id not in emby_nu_ep_ids:
                        emby_nu_ep_ids.append(ep_id)
                    s_map_cur = series_ep_cache.get(ser_id) or {}
                    prev_ep = s_map_cur.get((s_num_e, e_num_e - 1)) if e_num_e > 1 else None
                    if prev_ep and prev_ep.get("Id"):
                        pid_prev = prev_ep["Id"]
                        ep_item_rows.append((target_uid, pid_prev, prev_ep.get("Type", "Episode"), prev_ep.get("Name", ""), prev_ep.get("ProductionYear"), prev_ep.get("PremiereDate", ""), prev_ep.get("DateCreated", ""), json.dumps(prev_ep)))
                        ws_rows.append((target_uid, pid_prev, 0, 1, last_dt))
                        u_pb[pid_prev] = {"PlaybackPositionTicks": 0, "PlayCount": 1, "IsFavorite": False, "Played": True, "HideFromResume": False, "LastPlayedDate": last_dt}

                if hide_res:
                    u_pb.setdefault(ser_id, {})["HideFromResume"] = True

                imported_eps += 1
                if is_fav: imported_favs += 1

        for _k, _v in u_pb.items():
            if isinstance(_v, dict):
                _v["PlaybackPositionTicks"] = 0
        for _row in ws_rows:
            if _row[2] > 0 and _row[1] in u_pb:
                u_pb[_row[1]]["PlaybackPositionTicks"] = _row[2]

        with db.get_conn() as conn:
            conn.execute("UPDATE watch_state SET ticks = 0 WHERE user_id = ?", (target_uid,))
            if ep_item_rows: conn.executemany("INSERT OR REPLACE INTO items VALUES (?,?,?,?,?,?,?,?)", ep_item_rows)
            if ws_rows: conn.executemany("INSERT OR REPLACE INTO watch_state VALUES (?,?,?,?,?)", ws_rows)
            conn.commit()

        try:
            with open("/data/unmatched_watch_import.txt", "w", encoding="utf-8") as uf:
                uf.write("\n".join(sorted(set(unmatched_names))))
        except Exception:
            pass

        u_pb["__emby_cw_norms__"] = sorted(direct_cw_norms)
        u_pb["__emby_hidden_norms__"] = sorted(set(u_pb.get("__emby_hidden_norms__") or []) | hidden_series_names)
        u_pb["__emby_nu_ep_ids__"] = emby_nu_ep_ids
        
        # Also sync to Moonfin native user profile hidden lists
        try:
            g_adm = shim.admin_ui.load_json(shim.admin_ui.ADMIN_CONFIG_FILE, {})
            u_profs = g_adm.get("userProfiles", {}).get(target_uid, {})
            for dev_k in ("tv", "desktop", "mobile"):
                if dev_k in u_profs:
                    u_profs[dev_k].setdefault("hiddenNextUpSeries", {})
                    for h_sn in hidden_series_names:
                        u_profs[dev_k]["hiddenNextUpSeries"][h_sn] = datetime.now(timezone.utc).isoformat()
            shim.admin_ui.save_json(shim.admin_ui.ADMIN_CONFIG_FILE, g_adm)
        except Exception:
            pass

        shim.save_json(shim.PLAYBACK_FILE, pb_all)
        shim.app.state.nextup_cache = {}
        # Match and restore favorite Live TV channels
        if emby_fav_chans:
            try:
                disp_chans, _, _ = await shim.fetch_dispatcharr_channels(sess)
                disp_by_num = {}
                disp_by_norm = {}
                for dc in disp_chans:
                    cid = dc.get("Id")
                    if not cid: continue
                    cnum = str(dc.get("ChannelNumber") or "").strip()
                    if cnum:
                        disp_by_num.setdefault(cnum, []).append(cid)
                        if "." in cnum:
                            disp_by_num.setdefault(cnum.split(".")[0], []).append(cid)
                    cnm_norm = shim._norm_title_str(dc.get("Name") or "")
                    if cnm_norm:
                        disp_by_norm.setdefault(cnm_norm, []).append(cid)

                for ef in emby_fav_chans:
                    ef_num = str(ef.get("ChannelNumber") or "").strip()
                    ef_name = ef.get("Name") or ""
                    ef_norm = shim._norm_title_str(ef_name)
                    matched_cid = None
                    if ef_num and ef_num in disp_by_num:
                        cands = disp_by_num[ef_num]
                        matched_cid = cands[0]
                    if not matched_cid and ef_norm:
                        if ef_norm in disp_by_norm:
                            matched_cid = disp_by_norm[ef_norm][0]
                        else:
                            for word in ef_norm.split():
                                if len(word) >= 3:
                                    hit = next((c for c in disp_chans if word in shim._norm_title_str(c.get("Name") or "")), None)
                                    if hit:
                                        matched_cid = hit.get("Id")
                                        break
                    if matched_cid:
                        u_pb.setdefault(matched_cid, {})["IsFavorite"] = True
                        imported_fav_chans += 1
                shim.save_json(shim.PLAYBACK_FILE, pb_all)
                shim.app.state.livetv_resp_cache = {}
                shim.app.state.cg_resp_cache = {}
            except Exception as ex_fcm:
                print("[WATCH IMPORT CHANNEL MATCH WARN]", ex_fcm)

        _done_txt = f"Done! Imported from {src_name}: {imported_movies} movies, {imported_eps} episodes, {imported_favs} media favorites, {imported_fav_chans} favorite channels ({skipped} unmatched)."
        _WATCH_IMPORT_STATUS = {"running": False, "ok": True, "text": _done_txt}
    except Exception as ex:
        _WATCH_IMPORT_STATUS = {"running": False, "ok": False, "text": f"Import error: {type(ex).__name__}: {ex}"}

@router.post("/admin/api/import-watch-history", dependencies=[Depends(check_admin_auth)])
async def import_emby_jellyfin_watch_history(request: Request):
    import asyncio
    if _WATCH_IMPORT_STATUS.get("running"): return {"ok": True, "started": False, "status": _WATCH_IMPORT_STATUS}
    body = await request.json()
    target_uid, srv_url, api_key, src_user = (body.get("targetUserId") or "").strip(), (body.get("serverUrl") or "").strip().rstrip("/"), (body.get("apiKey") or "").strip(), (body.get("sourceUser") or "").strip()
    if not (target_uid and srv_url and api_key): raise HTTPException(status_code=400, detail="Target user, Server URL, and API Key are required")
    sess_all = load_json(SESSIONS_FILE, {})
    sess = next((s for s in sess_all.values() if isinstance(s, dict) and s.get("user_id") == target_uid), None) or (next((s for s in sess_all.values() if isinstance(s, dict)), None) if isinstance(sess_all, dict) else None)
    if not sess: raise HTTPException(status_code=400, detail="Target user must sign into Moonfin at least once first")
    try:
        g_cur = load_json(ADMIN_CONFIG_FILE, DEFAULT_GLOBAL_CONFIG)
        g_cur["watchImport"] = {"targetUserId": target_uid, "serverUrl": srv_url, "apiKey": api_key, "sourceUser": src_user}
        save_json(ADMIN_CONFIG_FILE, g_cur)
    except Exception: pass
    asyncio.create_task(_run_watch_import_task(target_uid, srv_url, api_key, src_user, sess))
    return {"ok": True, "started": True}

_TMDB_ENRICH_STATUS = {"running": False, "text": ""}

@router.get("/admin/api/enrich-status", dependencies=[Depends(check_admin_auth)])
async def get_tmdb_enrich_status():
    return _TMDB_ENRICH_STATUS

async def _run_tmdb_enrich_task(active_only: bool = False, scope: str = ""):
    global _TMDB_ENRICH_STATUS
    import asyncio, httpx, db, shim
    key = shim._get_tmdb_key()
    if not key:
        _TMDB_ENRICH_STATUS = {"running": False, "ok": False, "text": "TMDB API Key is not configured above."}
        return

    eff_scope = scope or ("active" if active_only else "all")
    _TMDB_ENRICH_STATUS = {"running": True, "ok": None, "text": "Scanning library for TMDB metadata..."}

    try:
        sess_all = load_json(SESSIONS_FILE, {})
        sess = next((s for s in sess_all.values() if isinstance(s, dict) and s.get("username")), None)
        if not sess:
            _TMDB_ENRICH_STATUS = {"running": False, "ok": False, "text": "No active user session found."}
            return

        with db.get_conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS tmdb_genre_cache (
                    media_type TEXT,
                    tmdb_id TEXT,
                    genres_json TEXT,
                    PRIMARY KEY (media_type, tmdb_id)
                )
            """)
            conn.commit()

            if eff_scope == "active":
                s_rows = conn.execute("SELECT DISTINCT json_extract(i.data_json, '$.SeriesId') FROM watch_state w JOIN items i ON w.item_id=i.id WHERE i.type='Episode' AND (w.ticks > 0 OR w.last_played > '1970-01-02')").fetchall()
                m_rows = conn.execute("SELECT DISTINCT i.id, i.name, i.year, i.data_json FROM watch_state w JOIN items i ON w.item_id=i.id WHERE i.type='Movie'").fetchall()
            elif eff_scope == "watched":
                s_rows = conn.execute("SELECT DISTINCT json_extract(i.data_json, '$.SeriesId') FROM watch_state w JOIN items i ON w.item_id=i.id WHERE i.type='Episode'").fetchall()
                m_rows = conn.execute("SELECT DISTINCT i.id, i.name, i.year, i.data_json FROM watch_state w JOIN items i ON w.item_id=i.id WHERE i.type='Movie'").fetchall()
            else:
                s_rows = conn.execute("SELECT DISTINCT id, data_json FROM items WHERE type='Series'").fetchall()
                m_rows = conn.execute("SELECT id, name, year, data_json FROM items WHERE type='Movie' GROUP BY id").fetchall()

        # Load local genre cache
        genre_cache = {}
        with db.get_conn() as conn:
            for cr in conn.execute("SELECT media_type, tmdb_id, genres_json FROM tmdb_genre_cache").fetchall():
                genre_cache[(cr[0], str(cr[1]))] = json.loads(cr[2])

        sem = asyncio.Semaphore(35)
        headers = {"Accept": "application/json"}
        if len(key) > 45:
            headers["Authorization"] = f"Bearer {key}"

        async def fetch_tmdb_genres(client, mtype, tid):
            if (mtype, tid) in genre_cache:
                return (mtype, tid, genre_cache[(mtype, tid)])
            url = f"https://api.themoviedb.org/3/{mtype}/{tid}"
            params = {} if len(key) > 45 else {"api_key": key}
            async with sem:
                for attempt in range(3):
                    try:
                        r = await client.get(url, params=params)
                        if r.status_code == 200:
                            data = r.json()
                            g_names = [g["name"] for g in data.get("genres", []) if "name" in g]
                            return (mtype, tid, g_names)
                        elif r.status_code == 429:
                            await asyncio.sleep(float(r.headers.get("Retry-After", 1.5)))
                        elif r.status_code == 404:
                            return (mtype, tid, [])
                    except Exception:
                        await asyncio.sleep(0.5 * (attempt + 1))
            return (mtype, tid, [])

        # Categorize movies
        movies_need_match = []
        movies_have_tmdb = {}
        for r in m_rows:
            mid, mname, myear, raw_dj = r[0], r[1] or "", r[2], r[3]
            try:
                dj = json.loads(raw_dj)
            except Exception:
                continue
            tid = str((dj.get("ProviderIds") or {}).get("Tmdb") or "").strip()
            if tid and tid.isdigit():
                # Skip if already has official TMDB genres and GenreItems
                cur_g = dj.get("Genres") or []
                has_tmdb_g = any(g in TMDB_GENRE_NAMES.values() for g in cur_g)
                if has_tmdb_g and dj.get("GenreItems"):
                    continue
                movies_have_tmdb.setdefault(tid, []).append((mid, dj))
            else:
                movies_need_match.append((mid, mname, myear, dj))

        limits = httpx.Limits(max_connections=50, max_keepalive_connections=25)
        async with httpx.AsyncClient(headers=headers, limits=limits, timeout=12.0) as client:
            # 1. Fetch missing genres for movies with TMDB IDs
            uncached_movie_tids = [tid for tid in movies_have_tmdb if ("movie", tid) not in genre_cache]
            if uncached_movie_tids:
                total_uncached = len(uncached_movie_tids)
                chunk_size = 300
                done_fetch = 0
                for i in range(0, total_uncached, chunk_size):
                    batch = uncached_movie_tids[i:i + chunk_size]
                    results = await asyncio.gather(*(fetch_tmdb_genres(client, "movie", tid) for tid in batch))
                    db_cache = []
                    for mt, tid, g_list in results:
                        genre_cache[(mt, tid)] = g_list
                        db_cache.append((mt, tid, json.dumps(g_list)))
                    with db.get_conn() as conn:
                        conn.executemany("INSERT OR REPLACE INTO tmdb_genre_cache VALUES (?, ?, ?)", db_cache)
                        conn.commit()
                    done_fetch += len(batch)
                    _TMDB_ENRICH_STATUS["text"] = f"Fetching TMDB movie genres ({done_fetch:,}/{total_uncached:,})..."

            # 2. Write genres back to movies
            _TMDB_ENRICH_STATUS["text"] = f"Updating {len(m_rows):,} movies in database..."
            pending_updates = []
            m_count = 0
            for tid, items_list in movies_have_tmdb.items():
                g_list = genre_cache.get(("movie", tid), [])
                for mid, dj in items_list:
                    if g_list:
                        dj["Genres"] = g_list
                        dj["GenreItems"] = [{"Name": g, "Id": f"genre_{g.lower().replace(' ', '_').replace('&', 'and')}"} for g in g_list]
                    pending_updates.append((json.dumps(dj), mid))
                    m_count += 1
                    if len(pending_updates) >= 2000:
                        with db.get_conn() as cn:
                            cn.executemany("UPDATE items SET data_json=? WHERE id=?", pending_updates)
                            cn.commit()
                        pending_updates.clear()
                        _TMDB_ENRICH_STATUS["text"] = f"Saved {m_count:,}/{len(m_rows):,} movies..."

            # 3. Match movies without TMDB IDs
            if movies_need_match:
                img_bd = "https://image.tmdb.org/t/p/w1280"
                img_ps = "https://image.tmdb.org/t/p/w500"
                _TMDB_ENRICH_STATUS["text"] = f"Matching {len(movies_need_match):,} movies with TMDB..."

                async def _enrich_mov(row_m):
                    mid, mname, myear, dj = row_m
                    async with sem:
                        try:
                            h0 = await shim._tmdb_best_match("movie", mname, myear)
                            if h0:
                                tid_found = str(h0.get("id") or "")
                                dj.setdefault("ProviderIds", {})["Tmdb"] = tid_found
                                if h0.get("backdrop_path"):
                                    dj["_TmdbBackdropUrl"] = f"{img_bd}{h0['backdrop_path']}"
                                if h0.get("poster_path") and not dj.get("_LogoUrl"):
                                    dj["_LogoUrl"] = f"{img_ps}{h0['poster_path']}"
                                    dj["ImageTags"] = {"Primary": "poster"}
                                if h0.get("overview") and not dj.get("Overview"):
                                    dj["Overview"] = h0["overview"]
                                if h0.get("vote_average") and not dj.get("CommunityRating"):
                                    dj["CommunityRating"] = round(float(h0["vote_average"]), 1)
                                if h0.get("genre_ids"):
                                    tmdb_g = [TMDB_GENRE_NAMES[gid] for gid in h0["genre_ids"] if gid in TMDB_GENRE_NAMES]
                                    if tmdb_g:
                                        dj["Genres"] = tmdb_g
                                        dj["GenreItems"] = [{"Name": g, "Id": f"genre_{g.lower().replace(' ', '_').replace('&', 'and')}"} for g in tmdb_g]
                            else:
                                dj.setdefault("ProviderIds", {})["Tmdb"] = ""
                            pending_updates.append((json.dumps(dj), mid))
                        except Exception:
                            pass

                await asyncio.gather(*(_enrich_mov(r) for r in movies_need_match))

            if pending_updates:
                with db.get_conn() as cn:
                    cn.executemany("UPDATE items SET data_json=? WHERE id=?", pending_updates)
                    cn.commit()
                pending_updates.clear()

            # 4. Enrich TV Series genres directly from TMDB
            _TMDB_ENRICH_STATUS["text"] = "Scanning TV Series for TMDB genres..."
            series_to_update = []
            uncached_tv_tids = []

            for r in s_rows:
                sid = r[0] if isinstance(r, (list, tuple)) else r
                if not sid or not str(sid).startswith("series_"):
                    continue
                raw_dj = r[1] if (isinstance(r, (list, tuple)) and len(r) > 1) else None
                if not raw_dj:
                    with db.get_conn() as conn:
                        q = conn.execute("SELECT data_json FROM items WHERE id=?", (sid,)).fetchone()
                        raw_dj = q[0] if q else None
                if not raw_dj:
                    continue
                try:
                    dj_s = json.loads(raw_dj)
                except Exception:
                    continue

                ser_pids = dj_s.get("ProviderIds") or {}
                ser_tid = str(ser_pids.get("Tmdb") or ser_pids.get("tmdb") or "").strip()
                if ser_tid and ser_tid.isdigit():
                    cur_sg = dj_s.get("Genres") or []
                    has_tmdb_sg = any(g in TMDB_GENRE_NAMES.values() for g in cur_sg)
                    if has_tmdb_sg and dj_s.get("GenreItems"):
                        continue
                    series_to_update.append((sid, ser_tid, dj_s))
                    if ("tv", ser_tid) not in genre_cache and ser_tid not in uncached_tv_tids:
                        uncached_tv_tids.append(ser_tid)

            if uncached_tv_tids:
                _TMDB_ENRICH_STATUS["text"] = f"Fetching genres for {len(uncached_tv_tids):,} TV Series..."
                chunk_size = 200
                for i in range(0, len(uncached_tv_tids), chunk_size):
                    batch = uncached_tv_tids[i:i + chunk_size]
                    results = await asyncio.gather(*(fetch_tmdb_genres(client, "tv", tid) for tid in batch))
                    db_cache = []
                    for mt, tid, g_list in results:
                        genre_cache[(mt, tid)] = g_list
                        db_cache.append((mt, tid, json.dumps(g_list)))
                    with db.get_conn() as conn:
                        conn.executemany("INSERT OR REPLACE INTO tmdb_genre_cache VALUES (?, ?, ?)", db_cache)
                        conn.commit()

            # Write genres to Series
            ser_updates = []
            for sid, ser_tid, dj_s in series_to_update:
                g_tv = genre_cache.get(("tv", ser_tid), [])
                if g_tv:
                    dj_s["Genres"] = g_tv
                    dj_s["GenreItems"] = [{"Name": g, "Id": f"genre_{g.lower().replace(' ', '_').replace('&', 'and')}"} for g in g_tv]
                    ser_updates.append((json.dumps(dj_s), sid))

            if ser_updates:
                _TMDB_ENRICH_STATUS["text"] = f"Saving {len(ser_updates):,} TV Series genres..."
                with db.get_conn() as conn:
                    conn.executemany("UPDATE items SET data_json=? WHERE id=?", ser_updates)
                    conn.commit()

        # Flush caches
        shim.VOD_CACHE.clear()
        shim.SERIES_CACHE.clear()
        shim._GENRE_CACHE["genres"] = []
        shim._GENRE_CACHE["ts"] = 0
        if hasattr(shim.app.state, "lib_pool_cache") and isinstance(shim.app.state.lib_pool_cache, dict):
            shim.app.state.lib_pool_cache.clear()
        shim.app.state.nextup_cache = {}

        from zoneinfo import ZoneInfo as _ZIE
        _ets = datetime.now(_ZIE(os.getenv("TZ") or "America/Chicago")).strftime("%Y-%m-%d %I:%M %p")
        _edone = f"Last enriched: {_ets} ({len(m_rows):,} movies, {len(series_to_update):,} series)"
        try:
            _gce = load_json(ADMIN_CONFIG_FILE, DEFAULT_GLOBAL_CONFIG)
            _gce["lastEnrichRun"] = _edone
            save_json(ADMIN_CONFIG_FILE, _gce)
        except Exception:
            pass
        _TMDB_ENRICH_STATUS = {"running": False, "ok": True, "text": _edone}
    except Exception as ex:
        _TMDB_ENRICH_STATUS = {"running": False, "ok": False, "text": f"Enrich error: {type(ex).__name__}: {ex}"}


@router.post("/admin/api/enrich-tmdb", dependencies=[Depends(check_admin_auth)])
async def trigger_tmdb_enrich(scope: str = "all"):
    import asyncio
    if _TMDB_ENRICH_STATUS.get("running"):
        return {"ok": True, "started": False}
    asyncio.create_task(_run_tmdb_enrich_task(active_only=(scope == "active"), scope=scope))
    return {"ok": True, "started": True}

@router.post("/admin/api/reload-cache", dependencies=[Depends(check_admin_auth)])
async def admin_reload_cache():
    import shim
    shim.clear_all_caches(clear_images=True)
    return {"status": "reloaded"}

@router.get("/admin/api/streams", dependencies=[Depends(check_admin_auth)])
async def get_admin_active_streams():
    import time as _ts, shim
    raw = getattr(shim.app.state, "active_streams", None) or {}
    now = _ts.time()
    active = []
    for k, v in list(raw.items()):
        ttl = 20
        if now - float(v.get("updatedAt") or 0) > ttl:
            raw.pop(k, None)
            continue
        active.append(v)
    return {"streams": active}

@router.post("/admin/api/compact-db", dependencies=[Depends(check_admin_auth)])
async def admin_compact_db():
    import asyncio, db
    from zoneinfo import ZoneInfo as _ZIC
    res = await asyncio.to_thread(db.compact_db)
    _cts = datetime.now(_ZIC(os.getenv("TZ") or "America/Chicago")).strftime("%Y-%m-%d %I:%M %p")
    _cdone = f"Last compacted: {_cts} ({res['beforeMb']} MB → {res['afterMb']} MB, freed {res['savedMb']} MB)"
    try:
        _gcc = load_json(ADMIN_CONFIG_FILE, DEFAULT_GLOBAL_CONFIG)
        _gcc["lastCompactRun"] = _cdone
        save_json(ADMIN_CONFIG_FILE, _gcc)
    except Exception:
        pass
    res["lastRun"] = _cdone
    return res

@router.get("/admin/api/channels", dependencies=[Depends(check_admin_auth)])
async def admin_get_channels():
    import shim
    sess_all = load_json(SESSIONS_FILE, {})
    sess = next(iter(sess_all.values()), None) if isinstance(sess_all, dict) else None
    if not sess and os.getenv("DISPATCHARR_USER") and os.getenv("DISPATCHARR_PASS"):
        sess = {"username": os.getenv("DISPATCHARR_USER"), "password": os.getenv("DISPATCHARR_PASS"), "user_id": "admin"}
    if not sess:
        return {"categories": [], "channels": []}
    items, _, _ = await shim.fetch_dispatcharr_channels(sess)
    cats, chans = {}, []
    for c in items:
        cid = c.get("_CategoryId") or "0"
        cname = c.get("_CategoryName") or "General"
        cats[cid] = cname
        chans.append({"id": c["Id"], "name": c.get("Name", ""), "num": c.get("ChannelNumber", ""), "catId": cid, "catName": cname})
    return {"categories": [{"id": k, "name": v} for k, v in cats.items()], "channels": chans}
@router.post("/admin/api/factory-reset", dependencies=[Depends(check_admin_auth)])
async def admin_factory_reset(request: Request):
    import asyncio, shutil, shim, db
    body = await request.json()
    if (body.get("confirm") or "").strip() != "RESET":
        raise HTTPException(status_code=400, detail="Confirmation text must be exactly RESET")

    data_dir = os.path.dirname(ADMIN_CONFIG_FILE) or "/data"
    deleted = 0
    errors = []
    if os.path.exists(data_dir):
        for entry in os.listdir(data_dir):
            full_path = os.path.join(data_dir, entry)
            try:
                if os.path.isfile(full_path) or os.path.islink(full_path):
                    os.unlink(full_path)
                elif os.path.isdir(full_path):
                    shutil.rmtree(full_path)
                deleted += 1
            except Exception as ex:
                errors.append(f"{entry}: {ex}")

    try:
        db.init_db()
    except Exception as ex:
        errors.append(f"db.init_db: {ex}")

    try:
        shim.clear_all_caches(clear_images=True)
    except Exception:
        pass

    async def _restart_container():
        await asyncio.sleep(0.6)
        os._exit(0)

    asyncio.create_task(_restart_container())
    return {"ok": True, "deleted": deleted, "errors": errors, "restarting": True}

@router.get("/admin/api/schema", dependencies=[Depends(check_admin_auth)])
async def get_admin_schema():
    return load_json("/app/admin_schema.json", {"tabs": []})

@router.get("/admin", response_class=HTMLResponse, dependencies=[Depends(check_admin_auth)])
async def admin_dashboard():
    return r"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Moonfin Control Center</title>
<style>
  *{box-sizing:border-box}
  body{font-family:system-ui,sans-serif;background:#0b1120;color:#e2e8f0;margin:0;padding:0 0 76px}
  .top{background:#0f172a;border-bottom:1px solid #1e293b;padding:13px 24px;position:sticky;top:0;z-index:45;box-shadow:0 4px 12px #00000066}
  .top-in{max-width:1320px;margin:0 auto;display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:12px}
  h1{font-size:1.22rem;margin:0;color:#38bdf8}
  .scope-bar{display:flex;flex-wrap:wrap;align-items:center;gap:10px}
  .seg-group{display:inline-flex;background:#0b1120;border:1px solid #334155;border-radius:9px;padding:3px;gap:3px}
  .seg-btn{background:transparent;color:#94a3b8;border:none;border-radius:6px;padding:6px 13px;font-size:.83rem;font-weight:600;cursor:pointer}
  .seg-btn:hover{color:#e2e8f0}
  .seg-btn.active{background:#0284c7;color:#fff}
  .dev-subbar{background:#111827;border-bottom:1px solid #1e293b;padding:9px 24px;position:sticky;top:51px;z-index:40;display:none;box-shadow:0 6px 14px #00000077}
  .dev-subbar-in{max-width:1320px;margin:0 auto;display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:10px}
  .nav-toggle{background:#111827;color:#38bdf8;border:1px solid #1e293b;border-radius:9px;padding:10px 13px;font-weight:700;font-size:.82rem;letter-spacing:.04em;text-transform:uppercase;cursor:pointer;display:flex;align-items:center;justify-content:space-between;width:100%}
  .nav-toggle:hover{border-color:#0284c7;background:#1e293b}
  .layout{max-width:1320px;margin:20px auto;padding:0 24px;display:flex;align-items:flex-start;gap:20px}
  .tabs{width:235px;flex-shrink:0;background:#0f172a;border:1px solid #1e293b;border-radius:14px;padding:10px;display:flex;flex-direction:column;gap:4px;position:sticky;top:118px}
  .nav-lbl{font-size:.71rem;font-weight:700;letter-spacing:.06em;text-transform:uppercase;color:#64748b;padding:6px 12px 3px}
  .nav-div{height:1px;background:#1e293b;margin:8px 6px}
  .tab{background:transparent;color:#94a3b8;border:none;border-left:3px solid transparent;border-radius:9px;padding:10px 13px;font-weight:600;font-size:.88rem;cursor:pointer;text-align:left}
  .tab:hover{background:#1e293b66;color:#e2e8f0}
  .tab.active{background:#0284c726;color:#38bdf8;border-left-color:#38bdf8}
  .wrap{flex:1;min-width:0;overflow:hidden;background:#0f172a;border:1px solid #1e293b;border-radius:14px;padding:20px}
  .pane{display:none}.pane.active{display:block}
  .card{background:#111827;border:1px solid #1f2937;border-radius:10px;padding:16px;margin-bottom:14px}
  .card h3{margin:0 0 12px;font-size:.96rem;color:#f8fafc;border-bottom:1px solid #1f2937;padding-bottom:8px}
  .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(265px,1fr));gap:10px}
  .item{background:#0b1120;border:1px solid #1e293b;border-radius:8px;padding:9px 11px;display:flex;align-items:center;justify-content:space-between;gap:8px;min-width:0}
  .item-l{display:flex;flex-direction:column;gap:4px;flex:1;min-width:0}
  .item-l span{font-size:.83rem;color:#cbd5e1;font-weight:500;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
  .chk-row{display:flex;align-items:center;gap:8px;cursor:pointer;font-size:.84rem;color:#e2e8f0;min-width:0}
  select,input[type=text],input[type=password],input[type=time],textarea{background:#0f172a;color:#f8fafc;border:1px solid #334155;padding:6px 8px;border-radius:6px;font-size:.84rem;width:100%;min-width:0}
  textarea{height:240px;font-family:monospace;font-size:.82rem}
  .lock{border:1px solid #334155;border-radius:999px;padding:4px 9px;font-size:.73rem;font-weight:700;cursor:pointer;white-space:nowrap;flex-shrink:0}
  .lock.adm{background:#0369a133;color:#38bdf8;border-color:#0284c7}
  .lock.usr{background:#16a34a22;color:#4ade80;border-color:#16a34a66}
  .row{display:flex;align-items:center;justify-content:space-between;padding:8px 12px;background:#0b1120;border:1px solid #1e293b;border-radius:7px;margin-bottom:6px;gap:8px}
  button.btn{background:#0284c7;color:#fff;border:none;padding:9px 16px;border-radius:7px;font-weight:600;cursor:pointer}
  button.sec{background:#1e293b;color:#e2e8f0;border:1px solid #334155;padding:6px 11px;border-radius:6px;font-size:.82rem;cursor:pointer}
  .bar{position:fixed;bottom:0;left:0;right:0;background:#0f172af2;border-top:1px solid #1e293b;padding:11px 24px;z-index:50}
  .bar-in{max-width:1320px;margin:0 auto;display:flex;align-items:center;justify-content:space-between;gap:10px}
  .toast{color:#4ade80;font-weight:600;font-size:.88rem;margin-left:10px}
  .info-tip{display:inline-flex;align-items:center;justify-content:center;width:16px;height:16px;border-radius:999px;background:#1e293b;color:#38bdf8;border:1px solid #334155;font-size:.7rem;font-weight:700;cursor:pointer;margin-left:5px;position:relative;vertical-align:middle}
  body.setup-scope .wrap{background:#0d1f1c;border-color:#134e4a}
  body.setup-scope .card{background:#112925;border-color:#115e59}
  body.setup-scope .item,body.setup-scope .row{background:#091715;border-color:#134e4a}
  body.setup-scope .tab.active{background:#0d948833;color:#2dd4bf;border-left-color:#14b8a6}
  body.setup-scope .card h3{border-bottom-color:#134e4a;color:#ccfbf1}
  body.user-scope .dev-subbar{background:#1b1533;border-bottom-color:#4c1d95}
  body.user-scope .wrap{background:#151129;border-color:#3b2768}
  body.user-scope .card{background:#1c1636;border-color:#312257}
  body.user-scope .item,body.user-scope .row{background:#110d22;border-color:#2c1f4f}
  body.user-scope .seg-group{background:#110d22;border-color:#4c1d95}
  body.user-scope .seg-btn.active{background:#7c3aed;color:#fff}
  body.user-scope .tab.active{background:#7c3aed2e;color:#c4b5fd;border-left-color:#8b5cf6}
  body.user-scope #userSel{border-color:#7c3aed;background:#110d22;color:#ede9fe}
</style></head><body>
<div class="top"><div class="top-in">
  <h1>Moonfin × Dispatcharr Control Center</h1>
  <span id="scopeDesc" style="font-size:.83rem;color:#94a3b8">Server Administration &amp; Global Configuration</span>
</div></div>
<div class="dev-subbar" id="devSubBar"><div class="dev-subbar-in">
  <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">
    <div class="seg-group">
      <button type="button" id="modeGlobalBtn" class="seg-btn active" onclick="setScopeMode('global')">Global Defaults</button>
      <button type="button" id="modeUserBtn" class="seg-btn" onclick="setScopeMode('user')">User Profile</button>
    </div>
    <select id="userSel" onchange="onScopeChange()" style="display:none;width:auto;min-width:165px"></select>
    <div class="seg-group">
      <button type="button" id="dev_tv" class="seg-btn active" onclick="setDeviceTab('tv')">TV</button>
      <button type="button" id="dev_desktop" class="seg-btn" onclick="setDeviceTab('desktop')">Desktop</button>
      <button type="button" id="dev_mobile" class="seg-btn" onclick="setDeviceTab('mobile')">Mobile</button>
    </div>
    <button type="button" id="resetUserBtn" class="sec" onclick="resetUserScope()" style="display:none;color:#fbbf24">Reset Tab</button>
  </div>
  <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">
    <span style="font-size:.77rem;color:#64748b">🔒 Admin &nbsp;|&nbsp; 🔓 User</span>
    <button type="button" class="sec" onclick="setAllLocks(true)">🔒 Lock All</button>
    <button type="button" class="sec" onclick="setAllLocks(false)">🔓 Unlock All</button>
  </div>
</div></div>
<div class="layout"><div class="tabs" id="tabBar"></div><div class="wrap" id="paneWrap"></div></div>
<div class="bar"><div class="bar-in">
  <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap"><button class="btn" onclick="saveAll(false)">Save</button><button class="sec" style="padding:9px 14px;font-weight:600;color:#38bdf8;border-color:#0284c7" onclick="saveAll(true)">Save &amp; Push to All Clients</button><span id="msg" class="toast"></span></div>
  <button class="sec" onclick="reloadCache()">Reload Caches</button>
</div></div>
<script>
let state = {}, schema = {tabs:[]}, homeRows = [], chanData = {categories:[], channels:[]};
let scopeMode = "global", activeDevice = "tv", showAllPerRowImages = false;
const SRV_GROUPS = [
  ["Library Visibility", [
    ["enableLiveTv","Enable Live TV Library","Shows or hides the Live TV library across all connected clients."],
    ["enableVodMovies","Enable Movies Library","Shows or hides the Movies VOD library across all connected clients."],
    ["enableVodSeries","Enable TV Shows Library","Shows or hides the TV Shows VOD library across all connected clients."],
    ["enableSiriusXmMusic","Enable SiriusXM Music Library","Exposes SiriusXM radio channels as a dedicated Music library with live song/artist metadata and hides them from the TV Guide."],
    ["enableTopTmdbMovies","Enable Top TMDB Movies Library (Requires TMDB API Key)","Shows or hides the Top TMDB Movies (1,000 movies with 400+ reviews) library on the navbar and My Media. Must have a TMDB API Key configured above to function."],
    ["enableTopTmdbSeries","Enable Top TMDB Shows Library (Requires TMDB API Key)","Shows or hides the Top TMDB Shows (1,000 series with 400+ reviews) library on the navbar and My Media. Must have a TMDB API Key configured above to function."]
  ]],
  ["Server & Client Features", [
    ["enableSettingsSync","Enable Settings Sync","Allows Moonfin clients to sync their profile settings (TV, Mobile, Desktop) with the server so preferences follow a user across devices."],
    ["enableSocketRelay","Enable Socket Relay","Enables real-time WebSocket push notifications so clicking Save & Push to All Clients immediately updates connected clients without restarting the app."],
    ["studioLogosEnabled","Enable Studio Logos","Enables studio and network badge logos on Details screens and Studio rows."],
    ["recommendationsProviderEnabled","Recommendations","Enables the More Like This / similar titles provider on movie and TV show Details screens."],
    ["smartSearchEnabled","Enable Smart Search","Enables enhanced multi-type search results combining Live TV channels, VOD movies, and TV series."],
    ["sxmAutoReloadOnSongChange","SiriusXM Auto-Reload on Song Change","Automatically reloads the active SiriusXM station when a new song starts so the Now Playing title, cover art, and lyrics update (causes a brief player rebuffer)."]
  ]]
];
const ALL_ROWS = [
  ["smalllibrarytiles","My Media","Basics"],["resume","Continue Watching","Basics"],
  ["nextup","Next Up","Basics"],["latestmovies","Latest Movies","Basics"],
  ["latestshows","Latest Shows","Basics"],["livetv","Live TV (On Now)","Basics"],["activerecordings","Active Recordings","Basics"],
  ["newreleases","Recently Released","Basics"],["rewatch","Watch Again","Basics"],
  ["favorites","Favorites (All)","Lists"],["favoritemovies","Favorite Movies","Lists"],
  ["favoriteseries","Favorite Series","Lists"],["favoriteepisodes","Favorite Episodes","Lists"],
  ["favoritepeople","Favorite People","Lists"],["favoritechannels","Favorite Channels","Lists"],
  ["collections","Collections","Lists"],["playlists","Playlists","Lists"],
  ["genres","Genres","Lists"],["studios","Studios","Lists"],
  ["tmdb_popular_movies","Popular Movies (TMDB)","TMDB"],["tmdb_popular_tv","Popular Shows (TMDB)","TMDB"],
  ["tmdb_trending_movie_weekly","Trending Movies (Weekly)","TMDB"],["tmdb_trending_tv_weekly","Trending Shows (Weekly)","TMDB"],
  ["tmdb_trending_movie_daily","Trending Movies (Today)","TMDB"],["tmdb_trending_tv_daily","Trending Shows (Today)","TMDB"],
  ["tmdb_trending_all_weekly","Trending All (Weekly)","TMDB"],["tmdb_top_rated_movies","Top Rated Movies (TMDB)","TMDB"],
  ["tmdb_top_rated_tv","Top Rated Shows (TMDB)","TMDB"],["tmdb_now_playing_movies","Now Playing Movies (TMDB)","TMDB"],
  ["tmdb_upcoming_movies","Upcoming Movies (TMDB)","TMDB"],["tmdb_airing_today_tv","Airing Today TV (TMDB)","TMDB"],
  ["tmdb_on_the_air_tv","On The Air TV (TMDB)","TMDB"],
  ["seasonal","Seasonal Row","Discovery"],["sinceyouwatched1","Since You Watched 1","Discovery"],
  ["sinceyouwatched2","Since You Watched 2","Discovery"],["sinceyouwatched3","Since You Watched 3","Discovery"],
  ["sinceyouwatched4","Since You Watched 4","Discovery"],["sinceyouwatched5","Since You Watched 5","Discovery"]
];
const ROW_TYPE_TO_IMG_KEYS = {
  smalllibrarytiles: ["homeImageTypeMyMedia"], resume: ["homeImageTypeContinueWatching"],
  nextup: ["homeImageTypeNextUp"], latestmovies: ["homeImageTypeRecentlyAdded"],
  latestshows: ["homeImageTypeRecentlyAdded"], newreleases: ["homeImageTypeRecentlyReleased"],
  livetv: ["homeImageTypeLiveTv", "homeImageTypeOnNow"], activerecordings: ["homeImageTypeActiveRecordings"], collections: ["homeImageTypeCollections"],
  favorites: ["homeImageTypeFavoriteMovies","homeImageTypeFavoriteSeries","homeImageTypeFavoriteEpisodes","homeImageTypeFavoritePeople"],
  favoritemovies: ["homeImageTypeFavoriteMovies"], favoriteseries: ["homeImageTypeFavoriteSeries"],
  favoriteepisodes: ["homeImageTypeFavoriteEpisodes"], favoritepeople: ["homeImageTypeFavoritePeople"],
  genres: ["homeImageTypeGenres"], studios: ["homeImageTypeStudios"], playlists: ["homeImageTypePlaylists"],
  sinceyouwatched1: ["homeImageTypeSinceYouWatched1"], sinceyouwatched2: ["homeImageTypeSinceYouWatched2"],
  sinceyouwatched3: ["homeImageTypeSinceYouWatched3"], sinceyouwatched4: ["homeImageTypeSinceYouWatched4"],
  sinceyouwatched5: ["homeImageTypeSinceYouWatched5"], rewatch: ["homeImageTypeRewatch"], seasonal: ["homeImageTypeSeasonal"],
  tmdb_popular_movies: ["homeImageTypeTmdbPopularMovies"], tmdb_top_rated_movies: ["homeImageTypeTmdbTopRatedMovies"],
  tmdb_now_playing_movies: ["homeImageTypeTmdbNowPlayingMovies"], tmdb_upcoming_movies: ["homeImageTypeTmdbUpcomingMovies"],
  tmdb_popular_tv: ["homeImageTypeTmdbPopularTv"], tmdb_top_rated_tv: ["homeImageTypeTmdbTopRatedTv"],
  tmdb_airing_today_tv: ["homeImageTypeTmdbAiringTodayTv"], tmdb_on_the_air_tv: ["homeImageTypeTmdbOnTheAirTv"],
  tmdb_trending_movie_daily: ["homeImageTypeTmdbTrendingMoviesDaily"], tmdb_trending_movie_weekly: ["homeImageTypeTmdbTrendingMoviesWeekly"],
  tmdb_trending_tv_daily: ["homeImageTypeTmdbTrendingTvDaily"], tmdb_trending_tv_weekly: ["homeImageTypeTmdbTrendingTvWeekly"],
  tmdb_trending_all_weekly: ["homeImageTypeTmdbTrendingAllWeekly"]
};
let rowCatFilter = "All", rowSearchTerm = "";
function el(tag, cls, ch){
  const n = document.createElement(tag);
  if(cls) n.className = cls;
  (ch||[]).forEach(c => n.appendChild(typeof c === "string" ? document.createTextNode(c) : c));
  return n;
}
function getSelectedUserId(){ const s = document.getElementById("userSel"); return s ? s.value : ""; }
function setScopeMode(m){
  scopeMode = m;
  document.getElementById("modeGlobalBtn").classList.toggle("active", m === "global");
  document.getElementById("modeUserBtn").classList.toggle("active", m === "user");
  document.getElementById("userSel").style.display = (m === "user") ? "inline-block" : "none";
  document.getElementById("resetUserBtn").style.display = (m === "user") ? "inline-block" : "none";
  onScopeChange();
}
function setDeviceTab(d){
  activeDevice = d;
  ["tv","desktop","mobile"].forEach(x => document.getElementById("dev_" + x).classList.toggle("active", x === d));
  onScopeChange();
}
function getLockMap(){
  if(scopeMode === "global"){
    state.global.globalLocks = state.global.globalLocks || {tv:{},desktop:{},mobile:{}};
    state.global.globalLocks[activeDevice] = state.global.globalLocks[activeDevice] || {};
    return state.global.globalLocks[activeDevice];
  }
  const uid = getSelectedUserId();
  state.global.userLocks = state.global.userLocks || {};
  state.global.userLocks[uid] = state.global.userLocks[uid] || {tv:{},desktop:{},mobile:{}};
  state.global.userLocks[uid][activeDevice] = state.global.userLocks[uid][activeDevice] || {};
  return state.global.userLocks[uid][activeDevice];
}
function isLocked(k){ return !!getLockMap()[k]; }
function setAllLocks(v){
  const devLbl = activeDevice === "tv" ? "TV" : (activeDevice === "desktop" ? "Desktop" : "Mobile");
  const scopeLbl = scopeMode === "global" ? ("Global Defaults (" + devLbl + ")") : (((state.users && state.users[getSelectedUserId()]) || getSelectedUserId()) + " (" + devLbl + ")");
  const msg = v
    ? ("Lock ALL settings for " + scopeLbl + "?\n\nAdmin values will override client settings and prevent users from changing them.")
    : ("Unlock ALL settings for " + scopeLbl + "?\n\nUsers will be able to modify and 2-way sync all settings on their devices.");
  if(!confirm(msg)) return;
  const lm = getLockMap();
  (schema.tabs||[]).forEach(t => (t.sections||[]).forEach(s => s.fields.forEach(f => lm[f[0]] = v)));
  lm["homeSections"] = v; lm["bottomNavbarTabs"] = v; lm["mediaSegmentActions"] = v;
  renderAll();
}
function makeLockBtn(k){
  const lk = isLocked(k);
  const b = el("button", "lock " + (lk ? "adm" : "usr"), [lk ? "🔒 Admin" : "🔓 User"]);
  b.type = "button";
  b.onclick = () => { const lm = getLockMap(); lm[k] = !isLocked(k); renderAll(); };
  return b;
}
function getEffectiveProfile(){
  if(scopeMode === "global"){
    state.global.globalDefaults = state.global.globalDefaults || {tv:{},desktop:{},mobile:{}};
    state.global.globalDefaults[activeDevice] = state.global.globalDefaults[activeDevice] || {};
    return state.global.globalDefaults[activeDevice];
  }
  const uid = getSelectedUserId();
  state.global.userProfiles = state.global.userProfiles || {};
  state.global.userProfiles[uid] = state.global.userProfiles[uid] || {tv:{},desktop:{},mobile:{}};
  state.global.userProfiles[uid][activeDevice] = state.global.userProfiles[uid][activeDevice] || {};
  return state.global.userProfiles[uid][activeDevice];
}
function setProf(k, v){
  const tgt = getEffectiveProfile();
  if(v === "" || v === null || v === undefined || (Array.isArray(v) && !v.length)) delete tgt[k];
  else tgt[k] = v;
  const rj = document.getElementById("rawJson");
  if(rj) rj.value = JSON.stringify(tgt, null, 2);
}
function syncHomeRowsForScope(){ const eff = getEffectiveProfile(); homeRows = Array.isArray(eff.homeSections) ? eff.homeSections.map(x => Object.assign({}, x)) : []; }
function commitHomeRowsToScope(){
  const rows = homeRows.map((r,i)=>Object.assign({}, r, {enabled:true, order:i}));
  const tgt = getEffectiveProfile();
  if(rows.length){ tgt.homeSections = rows; tgt.homeRowOrder = rows.map(r=>r.type); }
  else { delete tgt.homeSections; delete tgt.homeRowOrder; }
  const rj = document.getElementById("rawJson");
  if(rj) rj.value = JSON.stringify(tgt, null, 2);
  renderAll();
}
function onScopeChange(){
  const desc = document.getElementById("scopeDesc");
  const devLbl = activeDevice === "tv" ? "TV" : (activeDevice === "desktop" ? "Desktop" : "Mobile");
  const isSetupActive = document.getElementById("p0")?.classList.contains("active");
  document.body.classList.toggle("setup-scope", !!isSetupActive);
  document.body.classList.toggle("user-scope", !isSetupActive && scopeMode === "user");
  if(desc){
    if(isSetupActive) desc.innerHTML = "<span style='color:#2dd4bf'>Server Administration &amp; Global Configuration</span>";
    else if(scopeMode === "global") desc.innerHTML = "<span style='color:#38bdf8'>Editing <b>Global Default (" + devLbl + ")</b> template for new users</span>";
    else { const uid = getSelectedUserId(); const uname = (state.users && state.users[uid]) || uid; desc.innerHTML = "<span style='color:#c4b5fd'>Editing User Profile: <b>" + uname + " (" + devLbl + ")</b></span>"; }
  }
  syncHomeRowsForScope(); renderRows(); renderAll();
  const rj = document.getElementById("rawJson");
  if(rj){ rj.dataset.dirty = "0"; rj.value = JSON.stringify(getEffectiveProfile(), null, 2); }
}
function resetUserScope(){
  if(scopeMode !== "user") return;
  const uid = getSelectedUserId(), uname = (state.users && state.users[uid]) || uid, devLbl = activeDevice.toUpperCase();
  if(!confirm("Reset " + uname + " (" + devLbl + ") back to Global Default (" + devLbl + ")?")) return;
  state.global.userProfiles[uid][activeDevice] = JSON.parse(JSON.stringify((state.global.globalDefaults || {})[activeDevice] || {}));
  state.global.userLocks[uid][activeDevice] = JSON.parse(JSON.stringify((state.global.globalLocks || {})[activeDevice] || {}));
  onScopeChange();
}
let moonfinMenuOpen = false;
function selectAdminTab(idx, isSetup){
  document.querySelectorAll(".tab").forEach((x,i)=>x.classList.toggle("active",i===idx));
  document.querySelectorAll(".pane").forEach((x,i)=>x.classList.toggle("active",i===idx));
  if(isSetup){
    moonfinMenuOpen = false;
    const sub = document.getElementById("moonfinSubMenu");
    const arr = document.getElementById("moonfinMenuArrow");
    if(sub) sub.style.display = "none";
    if(arr) arr.innerText = "▸";
  }
  const dsb = document.getElementById("devSubBar");
  if(dsb) dsb.style.display = isSetup ? "none" : "block";
  document.body.classList.toggle("setup-scope", !!isSetup);
  document.body.classList.toggle("user-scope", !isSetup && scopeMode === "user");
  const desc = document.getElementById("scopeDesc");
  if(desc && isSetup) desc.innerHTML = "<span style='color:#2dd4bf'>Server Administration &amp; Global Configuration</span>";
  else if(desc) onScopeChange();
}
function toggleMoonfinMenu(){
  moonfinMenuOpen = !moonfinMenuOpen;
  const sub = document.getElementById("moonfinSubMenu");
  const arr = document.getElementById("moonfinMenuArrow");
  if(sub) sub.style.display = moonfinMenuOpen ? "flex" : "none";
  if(arr) arr.innerText = moonfinMenuOpen ? "▾" : "▸";
  if(moonfinMenuOpen){
    const firstMf = document.querySelector("#moonfinSubMenu .tab");
    if(firstMf && !document.querySelector("#moonfinSubMenu .tab.active")) firstMf.click();
  }
}
function buildShell(){
  const tb = document.getElementById("tabBar"), pw = document.getElementById("paneWrap");
  tb.innerHTML = ""; pw.innerHTML = "";
  const setupTabs = (schema.tabs||[]).filter(t => t.custom === "setup");
  const moonfinTabs = (schema.tabs||[]).filter(t => t.custom !== "setup");
  const orderedTabs = [...setupTabs, ...moonfinTabs];
  let mfBox = null;
  orderedTabs.forEach((t, idx) => {
    const isSetup = (t.custom === "setup");
    if(!isSetup && !mfBox){
      tb.appendChild(el("div", "nav-div"));
      const tog = el("button", "nav-toggle", [el("span", "", ["Moonfin Settings"]), el("span", "", ["▸"])]);
      tog.type = "button";
      tog.lastChild.id = "moonfinMenuArrow";
      tog.onclick = toggleMoonfinMenu;
      tb.appendChild(tog);
      mfBox = el("div", "");
      mfBox.id = "moonfinSubMenu";
      mfBox.style.cssText = "display:none;flex-direction:column;gap:4px;margin-top:4px;padding-left:6px";
      tb.appendChild(mfBox);
    }
    const b = el("button", "tab" + (idx===0?" active":""), [t.title]);
    b.onclick = () => selectAdminTab(idx, isSetup);
    (isSetup ? tb : mfBox).appendChild(b);
    const pane = el("div", "pane" + (idx===0?" active":"")); pane.id = "p" + idx;
    if(t.custom === "setup"){
      pane.innerHTML =
        '<div id="setupBanner" class="card" style="display:none;border-color:#f59e0b;background:#451a0366"><h3 style="color:#fbbf24;border-bottom-color:#78350f">First-Time Shim Setup Required</h3><p style="margin:0;font-size:.86rem;color:#fde68a">Enter your <b>Dispatcharr URL</b> (and optional API key) below, then click <b>Save &amp; Push to All Clients</b> to activate your server.</p></div>' +
        '<div class="card"><div style="display:flex;align-items:center;justify-content:space-between;border-bottom:1px solid #1f2937;padding-bottom:8px;margin-bottom:12px"><h3 style="margin:0;border:none;padding:0">Active Streams <span id="streamCountBadge" style="color:#38bdf8;font-size:.84rem">(0)</span></h3><button type="button" class="sec" onclick="refreshStreams()">Refresh</button></div><div id="activeStreamsBox" style="font-size:.84rem;color:#94a3b8">No active streams right now.</div></div>' +
        '<div class="card"><h3>Connection &amp; API Keys</h3><div class="grid">' +
        '<div class="item"><div class="item-l"><span>Dispatcharr URL (e.g. http://192.168.0.211:9191)</span><input type="text" id="dispatcharrUrl" placeholder="http://192.168.0.211:9191"></div></div>' +
        '<div class="item"><div class="item-l"><span>Server Broadcast Name</span><input type="text" id="serverName" placeholder="Moonfin Dispatcharr"></div></div>' +
        '<div class="item"><div class="item-l"><span>Server Public URL (optional for discovery)</span><input type="text" id="serverPublicUrl" placeholder="http://192.168.0.x:8097"></div></div>' +
        '<div class="item"><div class="item-l"><span>Dispatcharr API Key</span><div style="display:flex;gap:6px"><input type="password" id="dispatcharrApiKey"><button type="button" class="sec" onclick="toggleKeyVis(\'dispatcharrApiKey\',this)">👁</button></div></div></div>' +
        '<div class="item"><div class="item-l"><span>Dispatcharr Username</span><input type="text" id="dispatcharrUser" placeholder="username"></div></div>' +
        '<div class="item"><div class="item-l"><span>Dispatcharr Password</span><div style="display:flex;gap:6px"><input type="password" id="dispatcharrPass"><button type="button" class="sec" onclick="toggleKeyVis(\'dispatcharrPass\',this)">👁</button></div></div></div>' +
        '<div class="item"><div class="item-l"><span>TMDB Key (optional)<button type="button" class="info-tip" onclick="showInfoModal(\'TMDB API Key (Optional)\',\'Unlocks rich movie &amp; TV show metadata, cast profiles, trailers, episode thumbnails, and TMDB discovery rows matched against your Dispatcharr library.\')">i</button></span><div style="display:flex;gap:6px"><input type="password" id="tmdbApiKey" oninput="updTmdbDependentToggles()"><button type="button" class="sec" onclick="toggleKeyVis(\'tmdbApiKey\',this)">👁</button></div></div></div>' +
        '<div class="item"><div class="item-l"><span>MDBList Key (optional)<button type="button" class="info-tip" onclick="showInfoModal(\'MDBList API Key (Optional)\',\'Displays aggregated critic and audience ratings (IMDb, Rotten Tomatoes, Metacritic, Trakt) on the Media Bar, Home Rows, and Details screens.\')">i</button></span><div style="display:flex;gap:6px"><input type="password" id="mdblistApiKey"><button type="button" class="sec" onclick="toggleKeyVis(\'mdblistApiKey\',this)">👁</button></div></div></div>' +
        '<div class="item"><div class="item-l"><span>OpenSubtitles Key (optional)<button type="button" class="info-tip" onclick="showInfoModal(\'OpenSubtitles API Key (Optional)\',\'Enables searching and downloading external subtitles directly inside the player when a movie or episode lacks embedded captions.\')">i</button></span><div style="display:flex;gap:6px"><input type="password" id="openSubtitlesApiKey"><button type="button" class="sec" onclick="toggleKeyVis(\'openSubtitlesApiKey\',this)">👁</button></div></div></div>' +
        '</div></div>' +
        '<div class="card"><h3>Library Sync</h3>' +
        '<p style="margin:0 0 12px;font-size:.84rem;color:#94a3b8;line-height:1.45">Syncing pulls your Live TV channels, VOD movies, and TV series from Dispatcharr into the shim\'s local SQLite cache.</p>' +
        '<div class="grid">' +
        '<div class="item"><div class="item-l"><span>Auto-Sync Mode</span><select id="syncMode" onchange="onSyncMode()">' +
        '<option value="off">Off (Manual Only)</option><option value="interval">Interval</option>' +
        '<option value="daily">Daily Time</option><option value="custom">Custom Cron</option></select></div></div>' +
        '<div class="item" id="syncPresetBox"><div class="item-l"><span id="syncPresetLbl">Interval</span>' +
        '<select id="syncInt" onchange="applyPreset()"><option value="*/15 * * * *">Every 15 Min</option>' +
        '<option value="*/30 * * * *">Every 30 Min</option><option value="0 * * * *">Every 1 Hour</option>' +
        '<option value="0 */6 * * *">Every 6 Hours</option><option value="0 */12 * * *">Every 12 Hours</option></select>' +
        '<input type="time" id="syncDaily" value="04:00" onchange="applyDaily()" style="display:none"></div></div>' +
        '<div class="item"><div class="item-l"><span>Cron Expression</span><input type="text" id="autoSyncCron" value="*/30 * * * *"></div></div>' +
        '<div class="item"><div class="item-l"><span>Max Library Items: <b id="maxLibLbl" style="color:#38bdf8">500</b></span>' +
        '<input type="range" id="maxLibraryItems" min="500" max="200000" step="500" value="500" oninput="updMaxLib()" style="width:100%"></div></div>' +
        '</div><div style="margin-top:12px;display:flex;flex-direction:column;gap:8px">' +
        '<div class="row" style="margin:0;justify-content:flex-start;gap:12px;flex-wrap:wrap"><button type="button" class="sec" style="min-width:195px" onclick="syncNow()">Sync Library Now</button><span id="syncMsg" style="color:#38bdf8;font-size:.84rem"></span></div>' +
        '<div class="row" style="margin:0;flex-direction:column;align-items:stretch;gap:6px"><div style="display:flex;align-items:center;gap:10px;flex-wrap:wrap"><button type="button" class="sec" style="min-width:195px" onclick="runTmdbEnrich()">Enrich Library with TMDB</button><select id="enrichScope" style="width:auto;padding:5px 8px;font-size:.82rem"><option value="all">Scope: Entire Library</option><option value="watched">Scope: Watched Only</option><option value="active">Scope: Active Continue Watching</option></select><span id="enrichMsg" style="color:#38bdf8;font-size:.84rem"></span></div><div style="font-size:.78rem;color:#fbbf24;line-height:1.35">Note: Running <b>Entire Library</b> on an initial scan can take a long time depending on catalog size and TMDB rate limits (subsequent runs skip already-enriched items). Use <b>Watched Only</b> or <b>Active Continue Watching</b> for a quick update.</div></div>' +
        '<div class="row" style="margin:0;justify-content:flex-start;gap:12px;flex-wrap:wrap"><button type="button" class="sec" style="min-width:195px" onclick="runCompactDb()">Compact &amp; Optimize DB</button><span id="compactMsg" style="color:#38bdf8;font-size:.84rem"></span></div>' +
        '</div></div>' +
        '<div class="card"><h3>Server Features &amp; Visibility</h3><div id="srvGrid"></div><div class="grid" style="margin-top:10px"><div class="item"><div class="item-l"><span>Mark Watched Threshold: <b id="watchThreshLbl" style="color:#38bdf8">85%</b><button type="button" class="info-tip" onclick="showInfoModal(\'Mark Watched Threshold (%)\',\'Automatically marks movies and episodes as watched once playback reaches this percentage (useful when stopping playback during end credits).\')">i</button></span><input type="range" id="watchedThresholdPct" min="50" max="99" step="1" value="85" oninput="updWatchThresh()" style="width:100%"></div></div><div class="item"><div class="item-l"><span>Play Next Episode Trigger: <b id="nextOutroLbl" style="color:#38bdf8">45s before end</b><button type="button" class="info-tip" onclick="showInfoModal(\'Play Next Episode Trigger\',\'Sets how many seconds before the end of an episode the Play Next overlay appears (via MediaSegments Outro). Set to 0s to disable.\')">i</button></span><input type="range" id="nextUpOutroSeconds" min="0" max="600" step="5" value="45" oninput="updNextOutro()" style="width:100%"></div></div><div class="item"><div class="item-l"><span>TMDB Min Reviews (Votes): <b id="tmdbVotesLbl" style="color:#38bdf8">400</b><button type="button" class="info-tip" onclick="showInfoModal(\'TMDB Minimum Reviews (Votes)\',\'Minimum TMDB user votes required to qualify for Top TMDB Movies and Top TMDB Shows (Requires TMDB API Key).\')">i</button></span><input type="range" id="tmdbMinVotes" min="50" max="2500" step="50" value="400" oninput="updTmdbVotes()" style="width:100%"></div></div><div class="item"><div class="item-l"><span>TMDB Collection Limit: <b id="tmdbLimitLbl" style="color:#38bdf8">1,000</b><button type="button" class="info-tip" onclick="showInfoModal(\'TMDB Top Collection Limit\',\'Maximum matched movies or shows in Top TMDB Movies and Top TMDB Shows (Requires TMDB API Key).\')">i</button></span><input type="range" id="tmdbTopLimit" min="250" max="5000" step="250" value="1000" oninput="updTmdbLimit()" style="width:100%"></div></div><div class="item"><div class="item-l"><span>SiriusXM Song Delay: <b id="sxmDelayLbl" style="color:#38bdf8">55s</b><button type="button" class="info-tip" onclick="showInfoModal(\'SiriusXM Song Change Delay\',\'Seconds to wait after xmplaylist detects a new song before reloading Moonfin, to align with your IPTV broadcast delay.\')">i</button></span><input type="range" id="sxmSongDelaySec" min="0" max="120" step="1" value="55" oninput="updSxmDelay()" style="width:100%"></div></div></div></div>' +
        '<div class="card"><h3>Users &amp; DVR Permissions</h3><div id="usersList"></div></div>' +
        '<div class="card"><h3>Watch History Import (Emby / Jellyfin)</h3>' +
        '<div class="grid">' +
        '<div class="item"><div class="item-l"><span>Target Moonfin User</span><select id="impTargetUser"></select></div></div>' +
        '<div class="item"><div class="item-l"><span>Emby / Jellyfin URL</span><input type="text" id="impSrvUrl" placeholder="http://192.168.0.200:8096"></div></div>' +
        '<div class="item"><div class="item-l"><span>Emby / Jellyfin API Key</span><div style="display:flex;gap:6px"><input type="password" id="impApiKey"><button type="button" class="sec" onclick="toggleKeyVis(\'impApiKey\',this)">👁</button></div></div></div>' +
        '<div class="item"><div class="item-l"><span>Source Emby / Jellyfin Username</span><input type="text" id="impSrcUser" placeholder="e.g. Charles"></div></div>' +
        '</div><div style="margin-top:10px;display:flex;align-items:center;gap:10px;flex-wrap:wrap"><button type="button" class="sec" onclick="runWatchImport()">Import Watch History Now</button>' +
        '<span id="impMsg" style="color:#38bdf8;font-size:.84rem"></span></div></div>' +
        '<div class="card"><h3>Raw Profile JSON (Current Scope)</h3><textarea id="rawJson" oninput="this.dataset.dirty=\'1\'"></textarea></div>' +
        '<div class="card" style="border-color:#7f1d1d;background:#2a0f1266">' +
        '<h3 style="color:#f87171;border-bottom-color:#7f1d1d">Danger Zone — Factory Reset</h3>' +
        '<p style="margin:0 0 12px;font-size:.84rem;color:#fca5a5;line-height:1.45">Deletes all files inside <code>/data</code> (settings, sessions, watch history, playback state, and SQLite database) to completely reset the program.</p>' +
        '<div style="display:flex;align-items:center;gap:12px;flex-wrap:wrap">' +
        '<button type="button" class="btn" style="background:#dc2626" onclick="openResetModal()">Reset Program (/data)</button>' +
        '<span id="resetMsg" style="font-size:.84rem;color:#fca5a5"></span>' +
        '</div></div>';
    }
    if(t.custom === "home"){
      const c = el("div", "card");
      c.innerHTML = '<div style="display:flex;align-items:center;justify-content:space-between;border-bottom:1px solid #1f2937;padding-bottom:8px;margin-bottom:12px"><h3 style="margin:0;border:none;padding:0">Rows</h3><span id="rowsLockSlot"></span></div><p style="margin:0 0 12px;font-size:.84rem;color:#94a3b8">Choose active home sections and their order for the selected scope.</p>' +
        '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(310px,1fr));gap:14px">' +
        '<div style="background:#0b1120;border:1px solid #1e293b;border-radius:10px;padding:14px"><div style="display:flex;justify-content:space-between;margin-bottom:10px"><b style="font-size:.9rem">Current Layout</b><button type="button" class="sec" onclick="clearAllRows()">Clear All</button></div><div id="activeRowsBox" style="min-height:220px"></div></div>' +
        '<div style="background:#0b1120;border:1px solid #1e293b;border-radius:10px;padding:14px"><b style="display:block;font-size:.9rem;margin-bottom:10px">Available Rows</b><div id="rowCatTabs" style="display:flex;flex-wrap:wrap;gap:6px;margin-bottom:8px"></div><input type="text" id="rowSearchInp" placeholder="Search rows..." oninput="rowSearchTerm=this.value;renderRows()" style="margin-bottom:10px"><div id="availRowsBox" style="max-height:300px;overflow-y:auto"></div></div></div>';
      pane.appendChild(c);
    }
    (t.sections||[]).forEach((sec, sidx) => {
      const c = el("div", "card"), g = el("div", "grid"); g.id = `sec_${idx}_${sidx}`;
      c.appendChild(el("h3", "", [sec.title])); c.appendChild(g); pane.appendChild(c);
    });
    if(t.custom === "livetv"){
      const c = el("div", "card");
      c.innerHTML = '<h3>Live TV Channels &amp; Categories</h3><div style="margin-bottom:10px">' +
        '<button class="sec" onclick="loadChannels()">Load Channels</button> ' +
        '<input type="text" id="chanSearch" placeholder="Filter..." oninput="renderChannels()" style="width:200px">' +
        '</div><div id="catBox"></div><div id="chanBox" style="max-height:360px;overflow-y:auto"></div>';
      pane.appendChild(c);
    }
    pw.appendChild(pane);
  });
}
function getActivePerRowImgKeys(prof){
  const s = new Set();
  (homeRows || []).forEach(r => { if(r && r.enabled !== false && r.type) (ROW_TYPE_TO_IMG_KEYS[r.type] || []).forEach(k => s.add(k)); });
  Object.keys(prof || {}).forEach(k => { if(k.startsWith("homeImageType") && prof[k] !== "" && prof[k] !== null && prof[k] !== undefined) s.add(k); });
  return s;
}
function renderAll(){
  const p = getEffectiveProfile();
  const rls = document.getElementById("rowsLockSlot"); if(rls){ rls.innerHTML = ""; rls.appendChild(makeLockBtn("homeSections")); }
  const setupTabs = (schema.tabs||[]).filter(t => t.custom === "setup"), moonfinTabs = (schema.tabs||[]).filter(t => t.custom !== "setup");
  [...setupTabs, ...moonfinTabs].forEach((t, idx) => {
    (t.sections||[]).forEach((sec, sidx) => {
      const box = document.getElementById(`sec_${idx}_${sidx}`); if(!box) return;
      box.innerHTML = "";
      let fieldsToRender = sec.fields;
      if(sec.title === "Per-Row Image Types"){
        const cardEl = box.parentElement, h3El = cardEl ? cardEl.querySelector("h3") : null;
        if(h3El){
          h3El.style.cssText = "display:flex;align-items:center;justify-content:space-between"; h3El.innerHTML = "";
          h3El.appendChild(document.createTextNode("Per-Row Image Types "));
          const togBtn = el("button", "sec", [showAllPerRowImages ? "Show Active Rows Only" : ("Show All Rows (" + sec.fields.length + ")")]);
          togBtn.type = "button"; togBtn.onclick = () => { showAllPerRowImages = !showAllPerRowImages; renderAll(); };
          h3El.appendChild(togBtn);
        }
        if(!showAllPerRowImages){
          const actKeys = getActivePerRowImgKeys(p);
          fieldsToRender = sec.fields.filter(([k]) => actKeys.has(k));
          if(!fieldsToRender.length){ const em = el("div", "", ["No active home rows mapped yet. Add rows above or click Show All Rows."]); em.style.cssText = "color:#64748b;font-size:.84rem;padding:8px 4px;grid-column:1/-1"; box.appendChild(em); }
        }
      }
      fieldsToRender.forEach(([k, lbl, typ, opts]) => {
        if(typ === "pct"){
          const [mn, mx, stp, defv, unit] = opts, isSet = (p[k] !== undefined && p[k] !== null && p[k] !== ""), valNow = isSet ? parseInt(p[k], 10) : defv;
          const valSpan = el("b", "", [isSet ? (valNow + unit) : "Not set"]); valSpan.style.color = isSet ? "#38bdf8" : "#64748b";
          const rng = el("input"); rng.type = "range"; rng.min = mn; rng.max = mx; rng.step = stp; rng.value = valNow; rng.style.flex = "1";
          rng.oninput = () => { const nv = parseInt(rng.value, 10); valSpan.innerText = nv + unit; valSpan.style.color = "#38bdf8"; setProf(k, nv); };
          const rst = el("button", "sec", ["×"]); rst.type = "button"; rst.style.padding = "2px 7px";
          rst.onclick = () => { setProf(k, ""); valSpan.innerText = "Not set"; valSpan.style.color = "#64748b"; rng.value = defv; };
          const rowIn = el("div", "", [rng, rst]); rowIn.style.cssText = "display:flex;align-items:center;gap:6px";
          box.appendChild(el("div", "item", [el("div", "item-l", [el("span", "", [lbl + ": ", valSpan]), rowIn]), makeLockBtn(k)]));
          return;
        }
        const cur = (p[k] !== undefined && p[k] !== null) ? String(p[k]) : "", sel = el("select");
        opts.forEach(([ov, ot]) => { const o = el("option", "", [ot]); o.value = ov; if(String(ov) === cur) o.selected = true; sel.appendChild(o); });
        sel.onchange = () => { if(sel.value === "") setProf(k, ""); else if(typ === "yn") setProf(k, sel.value === "true"); else if(typ === "num") setProf(k, parseInt(sel.value, 10)); else setProf(k, sel.value); };
        box.appendChild(el("div", "item", [el("div", "item-l", [el("span", "", [lbl]), sel]), makeLockBtn(k)]));
      });
      if(sec.title === "Segments"){
        const SEG_TYPES = [["intro","Intro"],["outro","Outro (Credits)"],["recap","Recap"],["preview","Preview"],["commercial","Commercial"]];
        const SEG_OPTS = [["","Not set (user decides)"],["askToSkip","Prompt User"],["autoSkip","Skip"],["none","Do Nothing"]];
        const curMap = {};
        String(p.mediaSegmentActions || "").split(",").forEach(pair => { const [sk, sv] = pair.split(":"); if(sk && sv) curMap[sk.trim()] = sv.trim(); });
        SEG_TYPES.forEach(([stKey, stLbl]) => {
          const s = el("select");
          SEG_OPTS.forEach(([ov, ot]) => { const o = el("option", "", [ot]); o.value = ov; if((curMap[stKey] || "") === ov) o.selected = true; s.appendChild(o); });
          s.onchange = () => {
            const nxt = Object.assign({}, curMap);
            if(s.value) nxt[stKey] = s.value; else delete nxt[stKey];
            const strVal = Object.entries(nxt).map(([k,v]) => k + ":" + v).join(",");
            setProf("mediaSegmentActions", strVal);
            renderAll();
          };
          box.appendChild(el("div", "item", [el("div", "item-l", [el("span", "", [stLbl + " Action"]), s]), makeLockBtn("mediaSegmentActions")]));
        });
      }
      if(sec.title === "Navigation Bar" && activeDevice === "mobile"){
        const TAB_OPTS = [["search","Search"],["livetv","Live TV"],["movies","Movies"],["shows","Shows"],["favorites","Favorites"],["genres","Genres"],["calendar","Calendar"],["downloads","Downloads"],["libraries","Libraries"],["shuffle","Shuffle"],["syncplay","SyncPlay"],["seerr","Seerr"],["friends","Friends"],["messages","Messages"],["cast","Cast"]];
        const curTabs = Array.isArray(p.bottomNavbarTabs) ? p.bottomNavbarTabs.slice(0, 3) : [];
        const cardWrap = el("div", "item"); cardWrap.style.cssText = "grid-column:1/-1;flex-direction:column;align-items:stretch;gap:8px";
        const hdrRow = el("div", "", [el("span", "", ["Bottom Bar Tabs (Mobile)"]), makeLockBtn("bottomNavbarTabs")]); hdrRow.style.cssText = "display:flex;align-items:center;justify-content:space-between"; cardWrap.appendChild(hdrRow);
        const selRow = el("div", ""); selRow.style.cssText = "display:grid;grid-template-columns:repeat(3,1fr);gap:8px";
        [0, 1, 2].forEach(slotIdx => {
          const s = el("select"), firstOpt = el("option", "", [slotIdx === 0 ? "Not set (automatic)" : "None"]); firstOpt.value = ""; s.appendChild(firstOpt);
          TAB_OPTS.forEach(([tv, tl]) => { const o = el("option", "", [tl]); o.value = tv; if(curTabs[slotIdx] === tv) o.selected = true; s.appendChild(o); });
          s.onchange = () => { const vals = [0, 1, 2].map(i => (i === slotIdx ? s.value : (curTabs[i] || ""))).filter(Boolean); setProf("bottomNavbarTabs", vals); renderAll(); };
          selRow.appendChild(s);
        });
        cardWrap.appendChild(selRow); box.appendChild(cardWrap);
      }
    });
  });
}
function clearAllRows(){ homeRows = []; commitHomeRowsToScope(); renderRows(); }
function addHomeRow(rt){ const m = ALL_ROWS.find(x => x[0] === rt); if(!m || homeRows.some(r => r.type === rt)) return; homeRows.push({id: rt, type: rt, title: m[1], enabled: true, order: homeRows.length}); commitHomeRowsToScope(); renderRows(); }
function moveHomeRow(i, d){ const n = i + d; if(n < 0 || n >= homeRows.length) return; [homeRows[i], homeRows[n]] = [homeRows[n], homeRows[i]]; homeRows.forEach((r, idx) => r.order = idx); commitHomeRowsToScope(); renderRows(); }
function removeHomeRow(i){ homeRows.splice(i, 1); homeRows.forEach((r, idx) => r.order = idx); commitHomeRowsToScope(); renderRows(); }
function renderRows(){
  const ab = document.getElementById("activeRowsBox"), av = document.getElementById("availRowsBox"), ct = document.getElementById("rowCatTabs"); if(!ab || !av || !ct) return;
  homeRows = (Array.isArray(homeRows) ? homeRows : []).filter(r => r && r.type && r.enabled !== false);
  homeRows.forEach((r, i) => { r.enabled = true; r.order = i; });
  const rls = document.getElementById("rowsLockSlot"); if(rls){ rls.innerHTML = ""; rls.appendChild(makeLockBtn("homeSections")); }
  ab.innerHTML = "";
  if(!homeRows.length){ const e = el("div", "", ["No rows configured. Add rows from the catalog."]); e.style.cssText = "color:#64748b;font-size:.85rem;padding:24px 12px;text-align:center"; ab.appendChild(e); }
  else { homeRows.forEach((r, i) => { const m = ALL_ROWS.find(x => x[0] === r.type), lbl = (m ? m[1] : r.title) || r.type; const up = el("button","sec",["↑"]); up.type="button"; up.disabled = i===0; up.onclick = ()=>moveHomeRow(i,-1); const dn = el("button","sec",["↓"]); dn.type="button"; dn.disabled = i===homeRows.length-1; dn.onclick = ()=>moveHomeRow(i,1); const rm = el("button","sec",["Remove"]); rm.type="button"; rm.style.color="#f87171"; rm.onclick = ()=>removeHomeRow(i); const bg = el("div","",[up,dn,rm]); bg.style.cssText="display:flex;gap:4px"; ab.appendChild(el("div","row",[el("span","",[(i+1)+". "+lbl]),bg])); }); }
  ct.innerHTML = "";
  ["All","Basics","Lists","TMDB","Discovery"].forEach(c => { const b = el("button","sec",[c]); b.type="button"; if(rowCatFilter===c){ b.style.background="#0284c733"; b.style.color="#38bdf8"; b.style.borderColor="#0284c7"; } b.onclick = ()=>{ rowCatFilter=c; renderRows(); }; ct.appendChild(b); });
  const act = new Set(homeRows.map(r => r.type)), q = (rowSearchTerm||"").toLowerCase().trim(); av.innerHTML = "";
  ALL_ROWS.filter(([rt,t,c]) => (rowCatFilter==="All"||c===rowCatFilter) && (!q||t.toLowerCase().includes(q)||rt.includes(q))).forEach(([rt,t]) => { const added = act.has(rt), b = el("button","sec",[added?"Added":"Add"]); b.type="button"; b.disabled = added; if(!added) b.onclick = ()=>addHomeRow(rt); av.appendChild(el("div","row",[el("span","",[t]),b])); });
}
async function load(){
  schema = await (await fetch("/admin/api/schema")).json();
  buildShell();
  state = await (await fetch("/admin/api/state")).json();
  const g = state.global, sg = document.getElementById("srvGrid");
  if(sg){ sg.innerHTML = ""; SRV_GROUPS.forEach(([gTitle, items], gi) => { const subH = el("div", "", [gTitle]); subH.style.cssText = "font-size:.82rem;font-weight:700;color:#38bdf8;text-transform:uppercase;letter-spacing:.04em;margin:" + (gi===0?"2px":"14px") + " 0 8px"; sg.appendChild(subH); const grpGrid = el("div", "grid"); items.forEach(([k, lbl, desc]) => { const cb = el("input"); cb.type = "checkbox"; cb.id = k; cb.checked = (g[k]!==false && !!g[k]); const tipBtn = el("button", "info-tip", ["i"]); tipBtn.type = "button"; tipBtn.onclick = (e) => { e.preventDefault(); e.stopPropagation(); showInfoModal(lbl, desc); }; grpGrid.appendChild(el("div", "item", [el("label", "chk-row", [cb, " " + lbl]), tipBtn])); }); sg.appendChild(grpGrid); }); }
  if(document.getElementById("dispatcharrUrl")) document.getElementById("dispatcharrUrl").value = g.dispatcharrUrl || "";
  if(document.getElementById("serverName")) document.getElementById("serverName").value = g.serverName || "";
  if(document.getElementById("serverPublicUrl")) document.getElementById("serverPublicUrl").value = g.serverPublicUrl || "";
  if(document.getElementById("dispatcharrApiKey")) document.getElementById("dispatcharrApiKey").value = g.dispatcharrApiKey || "";
  if(document.getElementById("dispatcharrUser")) document.getElementById("dispatcharrUser").value = g.dispatcharrUser || "";
  if(document.getElementById("dispatcharrPass")) document.getElementById("dispatcharrPass").value = g.dispatcharrPass || "";
  const sb = document.getElementById("setupBanner"); if(sb) sb.style.display = !(g.dispatcharrUrl || "").trim() ? "block" : "none";
  if(document.getElementById("tmdbApiKey")) document.getElementById("tmdbApiKey").value = g.tmdbApiKey || "";
  updTmdbDependentToggles();
  if(document.getElementById("mdblistApiKey")) document.getElementById("mdblistApiKey").value = g.mdblistApiKey || "";
  if(document.getElementById("openSubtitlesApiKey")) document.getElementById("openSubtitlesApiKey").value = g.openSubtitlesApiKey || "";
  if(document.getElementById("maxLibraryItems")){ document.getElementById("maxLibraryItems").value = parseInt(g.maxLibraryItems || 500, 10); updMaxLib(); }
  if(document.getElementById("watchedThresholdPct")){ document.getElementById("watchedThresholdPct").value = parseInt(g.watchedThresholdPct || 85, 10); updWatchThresh(); }
  if(document.getElementById("nextUpOutroSeconds")){ document.getElementById("nextUpOutroSeconds").value = parseInt(g.nextUpOutroSeconds !== undefined ? g.nextUpOutroSeconds : 45, 10); updNextOutro(); }
  if(document.getElementById("tmdbMinVotes")){ document.getElementById("tmdbMinVotes").value = parseInt(g.tmdbMinVotes || 400, 10); updTmdbVotes(); }
  if(document.getElementById("tmdbTopLimit")){ document.getElementById("tmdbTopLimit").value = parseInt(g.tmdbTopLimit || 1000, 10); updTmdbLimit(); }
  if(document.getElementById("sxmSongDelaySec")){ document.getElementById("sxmSongDelaySec").value = parseInt(g.sxmSongDelaySec !== undefined ? g.sxmSongDelaySec : 55, 10); updSxmDelay(); }
  const cv = g.autoSyncCron || "*/30 * * * *"; if(document.getElementById("autoSyncCron")) document.getElementById("autoSyncCron").value = cv;
  const me = document.getElementById("syncMode"), pe = document.getElementById("syncInt");
  if(me && pe){ if(g.autoSyncEnabled === false) me.value = "off"; else if(Array.from(pe.options).some(o => o.value === cv)){ me.value = "interval"; pe.value = cv; } else if(/^\d{1,2} \d{1,2} \* \* \*$/.test(cv)){ me.value = "daily"; const [m,h] = cv.split(" "); document.getElementById("syncDaily").value = h.padStart(2,"0") + ":" + m.padStart(2,"0"); } else me.value = "custom"; onSyncMode(true); }
  fetch("/admin/api/sync-status").then(r=>r.json()).then(st => { if(st.lastSync && document.getElementById("syncMsg")) document.getElementById("syncMsg").innerText = "Last synced: " + st.lastSync + " (" + (st.channels||0) + " ch, " + (st.movies||0) + " movies, " + (st.series||0) + " series)"; }).catch(()=>{});
  if(g.lastEnrichRun && document.getElementById("enrichMsg")) document.getElementById("enrichMsg").innerText = g.lastEnrichRun;
  pollTmdbEnrich();
  if(g.lastCompactRun && document.getElementById("compactMsg")) document.getElementById("compactMsg").innerText = g.lastCompactRun;
  refreshStreams();
  if(!window._streamPollTimer) window._streamPollTimer = setInterval(refreshStreams, 5000);
  const prevU = getSelectedUserId(), uSel = document.getElementById("userSel"); uSel.innerHTML = "";
  Object.entries(state.users || {}).forEach(([uid, u]) => { const o = el("option", "", [u]); o.value = uid; uSel.appendChild(o); });
  if(prevU && Array.from(uSel.options).some(o => o.value === prevU)) uSel.value = prevU;
  onScopeChange();
  const wi = g.watchImport || {}, impSel = document.getElementById("impTargetUser");
  if(impSel){ impSel.innerHTML = ""; Object.entries(state.users || {}).forEach(([uid, u]) => { const o = el("option", "", [u]); o.value = uid; impSel.appendChild(o); }); if(wi.targetUserId) impSel.value = wi.targetUserId; }
  if(document.getElementById("impSrvUrl")) document.getElementById("impSrvUrl").value = wi.serverUrl || "";
  if(document.getElementById("impApiKey")) document.getElementById("impApiKey").value = wi.apiKey || "";
  if(document.getElementById("impSrcUser")) document.getElementById("impSrcUser").value = wi.sourceUser || "";
  if(wi.lastRun && document.getElementById("impMsg")) document.getElementById("impMsg").innerText = wi.lastRun;
  const ul = document.getElementById("usersList");
  if(ul){ ul.innerHTML = ""; Object.entries(state.users || {}).forEach(([uid, u]) => { const dvrMap = g.dvrUsers || {}, dvrSel = el("select"); dvrSel.style.cssText = "width:auto;padding:4px 8px;font-size:.8rem"; [["auto","DVR: Auto (Dispatcharr)"],["true","DVR: Enabled"],["false","DVR: Disabled"]].forEach(([ov, ot]) => { const o = el("option", "", [ot]); o.value = ov; if((ov === "auto" && !(uid in dvrMap)) || (ov === "true" && dvrMap[uid] === true) || (ov === "false" && dvrMap[uid] === false)) o.selected = true; dvrSel.appendChild(o); }); dvrSel.onchange = () => { state.global.dvrUsers = state.global.dvrUsers || {}; if(dvrSel.value === "auto") delete state.global.dvrUsers[uid]; else state.global.dvrUsers[uid] = (dvrSel.value === "true"); }; ul.appendChild(el("div", "row", [el("span", "", [el("b", "", [u]), " (" + uid + ")"]), dvrSel])); }); }
}
async function saveAll(push = false){
  const rjEl = document.getElementById("rawJson");
  if(rjEl && rjEl.dataset.dirty === "1"){ try { const parsed = JSON.parse(rjEl.value || "{}"); if(scopeMode === "global") state.global.globalDefaults[activeDevice] = parsed; else state.global.userProfiles[getSelectedUserId()][activeDevice] = parsed; } catch(e) {} rjEl.dataset.dirty = "0"; }
  ["enableLiveTv","enableVodMovies","enableVodSeries","enableSiriusXmMusic","enableTopTmdbMovies","enableTopTmdbSeries","enableSettingsSync","enableSocketRelay","studioLogosEnabled","recommendationsProviderEnabled","smartSearchEnabled","sxmAutoReloadOnSongChange"].forEach(k => { if(document.getElementById(k)) state.global[k] = document.getElementById(k).checked; });
  state.global.dispatcharrUrl = (document.getElementById("dispatcharrUrl")?.value || "").trim().replace(/\/+$/, "");
  state.global.serverName = (document.getElementById("serverName")?.value || "").trim();
  state.global.serverPublicUrl = (document.getElementById("serverPublicUrl")?.value || "").trim().replace(/\/+$/, "");
  state.global.dispatcharrApiKey = (document.getElementById("dispatcharrApiKey")?.value || "").trim();
  state.global.dispatcharrUser = (document.getElementById("dispatcharrUser")?.value || "").trim();
  state.global.dispatcharrPass = (document.getElementById("dispatcharrPass")?.value || "").trim();
  const sb2 = document.getElementById("setupBanner"); if(sb2) sb2.style.display = !state.global.dispatcharrUrl ? "block" : "none";
  state.global.tmdbApiKey = (document.getElementById("tmdbApiKey")?.value || "").trim();
  state.global.mdblistApiKey = (document.getElementById("mdblistApiKey")?.value || "").trim();
  state.global.openSubtitlesApiKey = (document.getElementById("openSubtitlesApiKey")?.value || "").trim();
  state.global.watchImport = { targetUserId: document.getElementById("impTargetUser")?.value || "", serverUrl: (document.getElementById("impSrvUrl")?.value || "").trim().replace(/\/+$/, ""), apiKey: (document.getElementById("impApiKey")?.value || "").trim(), sourceUser: (document.getElementById("impSrcUser")?.value || "").trim() };
  state.global.autoSyncEnabled = document.getElementById("syncMode")?.value !== "off";
  state.global.autoSyncCron = (document.getElementById("autoSyncCron")?.value || "*/30 * * * *").trim();
  state.global.maxLibraryItems = parseInt(document.getElementById("maxLibraryItems")?.value || 500, 10);
  state.global.watchedThresholdPct = parseInt(document.getElementById("watchedThresholdPct")?.value || 85, 10);
  state.global.nextUpOutroSeconds = parseInt(document.getElementById("nextUpOutroSeconds")?.value ?? 45, 10);
  state.global.tmdbMinVotes = parseInt(document.getElementById("tmdbMinVotes")?.value || 400, 10);
  state.global.tmdbTopLimit = parseInt(document.getElementById("tmdbTopLimit")?.value || 1000, 10);
  state.global.sxmSongDelaySec = parseInt(document.getElementById("sxmSongDelaySec")?.value ?? 55, 10);
  const res = await (await fetch("/admin/api/global?push=" + (push ? "true" : "false"),{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(state.global)})).json();
  if(rjEl) rjEl.value = JSON.stringify(getEffectiveProfile(), null, 2);
  document.getElementById("msg").innerText = push ? ("Saved & pushed to " + res.subscribersNotified + " online client(s)!") : "Saved! Clients will pull changes on next open.";
  setTimeout(()=>document.getElementById("msg").innerText="", 4000);
}
async function reloadCache(){ const r = await fetch("/admin/api/reload-cache",{method:"POST"}); document.getElementById("msg").innerText = r.ok ? "Caches cleared!" : "Failed."; setTimeout(()=>document.getElementById("msg").innerText="", 3000); }
function showInfoModal(title, body){ let ov = document.getElementById("infoModalOv"); if(!ov){ ov = document.createElement("div"); ov.id = "infoModalOv"; ov.style.cssText = "position:fixed;inset:0;background:#00000099;display:flex;align-items:center;justify-content:center;z-index:200;padding:16px"; ov.onclick = (e) => { if(e.target === ov) ov.style.display = "none"; }; ov.innerHTML = '<div style="background:#0f172a;border:1px solid #38bdf8;border-radius:12px;max-width:420px;width:100%;padding:18px;box-shadow:0 12px 32px #000000cc"><div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:10px"><b id="infoModalTitle" style="color:#38bdf8;font-size:.98rem"></b><button type="button" class="sec" onclick="document.getElementById(\'infoModalOv\').style.display=\'none\'">✕</button></div><p id="infoModalBody" style="margin:0;color:#e2e8f0;font-size:.88rem;line-height:1.45"></p></div>'; document.body.appendChild(ov); } document.getElementById("infoModalTitle").textContent = title; document.getElementById("infoModalBody").textContent = body; ov.style.display = "flex"; }
function toggleKeyVis(id, btn){ const elIn = document.getElementById(id); if(!elIn) return; const show = elIn.type === "password"; elIn.type = show ? "text" : "password"; btn.textContent = show ? "🙈" : "👁"; }
function updTmdbDependentToggles(){
  const hasKey = !!(document.getElementById("tmdbApiKey")?.value || "").trim();
  ["enableTopTmdbMovies","enableTopTmdbSeries","tmdbMinVotes","tmdbTopLimit"].forEach(id => {
    const cb = document.getElementById(id);
    if(!cb) return;
    cb.disabled = !hasKey;
    const card = cb.closest(".item");
    if(card){
      card.style.opacity = hasKey ? "1" : "0.45";
      card.style.pointerEvents = hasKey ? "auto" : "none";
    }
  });
}
function updWatchThresh(){ const v = parseInt(document.getElementById("watchedThresholdPct")?.value || 85, 10); const lbl = document.getElementById("watchThreshLbl"); if(lbl) lbl.innerText = v + "%"; }
function updTmdbVotes(){ const v = parseInt(document.getElementById("tmdbMinVotes")?.value || 400, 10); const lbl = document.getElementById("tmdbVotesLbl"); if(lbl) lbl.innerText = v.toLocaleString(); }
function updTmdbLimit(){ const v = parseInt(document.getElementById("tmdbTopLimit")?.value || 1000, 10); const lbl = document.getElementById("tmdbLimitLbl"); if(lbl) lbl.innerText = v.toLocaleString(); }
function updSxmDelay(){ const v = parseInt(document.getElementById("sxmSongDelaySec")?.value ?? 55, 10); const lbl = document.getElementById("sxmDelayLbl"); if(lbl) lbl.innerText = v + "s"; }
function updNextOutro(){ const v = parseInt(document.getElementById("nextUpOutroSeconds")?.value ?? 45, 10); const lbl = document.getElementById("nextOutroLbl"); if(lbl) lbl.innerText = v <= 0 ? "Off (0s)" : (v + "s before end"); }
function updMaxLib(){ const v = parseInt(document.getElementById("maxLibraryItems")?.value || 500, 10); const lbl = document.getElementById("maxLibLbl"); if(lbl) lbl.innerText = v >= 200000 ? "200,000 (Unlimited)" : v.toLocaleString(); }
function onSyncMode(skip){ const m = document.getElementById("syncMode").value; document.getElementById("syncPresetBox").style.display = (m==="interval"||m==="daily") ? "flex" : "none"; document.getElementById("syncInt").style.display = (m==="interval") ? "block" : "none"; document.getElementById("syncDaily").style.display = (m==="daily") ? "block" : "none"; if(!skip){ if(m==="interval") applyPreset(); else if(m==="daily") applyDaily(); } }
function applyPreset(){ document.getElementById("autoSyncCron").value = document.getElementById("syncInt").value; }
function applyDaily(){ const [h,m] = document.getElementById("syncDaily").value.split(":"); document.getElementById("autoSyncCron").value = parseInt(m,10) + " " + parseInt(h,10) + " * * *"; }
async function pollWatchImport(){ const msgEl = document.getElementById("impMsg"); if(!msgEl) return; try{ const st = await (await fetch("/admin/api/import-status")).json(); if(st.text){ msgEl.style.color = st.running ? "#38bdf8" : (st.ok ? "#4ade80" : "#f87171"); msgEl.innerText = st.text; } if(st.running) setTimeout(pollWatchImport, 1500); }catch(e){} }
async function runWatchImport(){ const msgEl = document.getElementById("impMsg"); const payload = { targetUserId: document.getElementById("impTargetUser")?.value || "", serverUrl: document.getElementById("impSrvUrl")?.value || "", apiKey: document.getElementById("impApiKey")?.value || "", sourceUser: document.getElementById("impSrcUser")?.value || "" }; if(!payload.serverUrl || !payload.apiKey){ msgEl.style.color="#f87171"; msgEl.innerText="Enter Server URL and API Key."; return; } msgEl.style.color="#38bdf8"; msgEl.innerText="Starting watch history import..."; try{ const r = await fetch("/admin/api/import-watch-history",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(payload)}); const d = await r.json(); if(!r.ok){ msgEl.style.color="#f87171"; msgEl.innerText = d.detail || "Import failed"; return; } pollWatchImport(); }catch(e){ msgEl.style.color="#f87171"; msgEl.innerText="Import request failed."; } }
async function pollTmdbEnrich(){ const msgEl = document.getElementById("enrichMsg"); if(!msgEl) return; try{ const st = await (await fetch("/admin/api/enrich-status")).json(); if(st.text){ msgEl.style.color = st.running ? "#38bdf8" : (st.ok ? "#4ade80" : "#f87171"); msgEl.innerText = st.text; } if(st.running) setTimeout(pollTmdbEnrich, 1500); }catch(e){} }
async function runTmdbEnrich(){ const msgEl = document.getElementById("enrichMsg"); msgEl.style.color="#38bdf8"; msgEl.innerText="Starting TMDB episode enrichment..."; const sc = document.getElementById("enrichScope")?.value || "all"; const r = await fetch("/admin/api/enrich-tmdb?scope=" + encodeURIComponent(sc),{method:"POST"}); if(r.ok) pollTmdbEnrich(); }
async function runCompactDb(){ const m = document.getElementById("compactMsg"); m.style.color="#38bdf8"; m.innerText="Compacting & optimizing SQLite DB..."; try{ const r = await (await fetch("/admin/api/compact-db",{method:"POST"})).json(); m.style.color="#4ade80"; m.innerText = r.lastRun || ("Compacted DB: " + r.beforeMb + " MB → " + r.afterMb + " MB (freed " + r.savedMb + " MB)"); }catch(e){ m.style.color="#f87171"; m.innerText="DB compact failed."; } }
function fmtTicks(t){ const s = Math.floor((t||0)/10000000); const h = Math.floor(s/3600), m = Math.floor((s%3600)/60), sec = s%60; return (h>0?h+":":"") + String(m).padStart(h>0?2:1,"0") + ":" + String(sec).padStart(2,"0"); }
async function refreshStreams(){ const box = document.getElementById("activeStreamsBox"), badge = document.getElementById("streamCountBadge"); if(!box) return; try{ const d = await (await fetch("/admin/api/streams")).json(); const list = d.streams || []; if(badge) badge.innerText = "(" + list.length + ")"; if(!list.length){ box.innerHTML = "<span style=\"color:#64748b\">No active streams right now.</span>"; return; } box.innerHTML = ""; list.forEach(s => { const prog = (s.type !== "Live TV" && s.runTimeTicks > 0) ? (" • " + fmtTicks(s.ticks) + " / " + fmtTicks(s.runTimeTicks)) : (s.type === "Live TV" ? " • LIVE" : ""); const left = el("div", "", [el("b", "", [s.user]), " — " + s.title]); const right = el("span", "", [s.type + " • " + s.device + (s.ip ? " (" + s.ip + ")" : "") + prog]); right.style.cssText = "color:#38bdf8;font-size:.8rem;white-space:nowrap"; box.appendChild(el("div", "row", [left, right])); }); }catch(e){} }
async function syncNow(){ document.getElementById("syncMsg").innerText = "Syncing..."; const r = await (await fetch("/admin/api/sync-library",{method:"POST"})).json(); document.getElementById("syncMsg").innerText = r.ok ? ("Done! " + r.channels + " ch, " + r.movies + " movies, " + r.series + " series.") : "Sync failed"; }
async function loadChannels(){ document.getElementById("catBox").textContent = "Loading..."; chanData = await (await fetch("/admin/api/channels")).json(); renderChannels(); }
async function toggleCat(cid, hide){ const hc = new Set(state.global.hiddenCategories || []); hide ? hc.add(cid) : hc.delete(cid); state.global.hiddenCategories = Array.from(hc); await fetch("/admin/api/global",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(state.global)}); renderChannels(); }
async function toggleChan(id, hide){ const hch = new Set(state.global.hiddenChannels || []); hide ? hch.add(id) : hch.delete(id); state.global.hiddenChannels = Array.from(hch); await fetch("/admin/api/global",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(state.global)}); }
function renderChannels(){ const hc = new Set(state.global.hiddenCategories || []), hch = new Set(state.global.hiddenChannels || []), q = (document.getElementById("chanSearch").value || "").toLowerCase(); const cbBox = document.getElementById("catBox"); cbBox.innerHTML = ""; const cg = el("div", "grid"); chanData.categories.forEach(c => { const cb = el("input"); cb.type = "checkbox"; cb.checked = !hc.has(c.id); cb.onchange = () => toggleCat(c.id, !cb.checked); cg.appendChild(el("div", "item", [el("label", "chk-row", [cb, " " + c.name])])); }); cbBox.appendChild(cg); const chBox = document.getElementById("chanBox"); chBox.innerHTML = ""; chanData.channels.filter(c => !q || c.name.toLowerCase().includes(q) || c.catName.toLowerCase().includes(q)).slice(0,300).forEach(c => { const cb = el("input"); cb.type = "checkbox"; cb.checked = !hch.has(c.id); cb.onchange = () => toggleChan(c.id, !cb.checked); chBox.appendChild(el("div", "row", [el("span", "", [(c.num ? c.num + " - " : "") + c.name + " (" + c.catName + ")"]), el("label", "chk-row", [cb, " Visible"])])); }); }
function openResetModal(){
  let ov = document.getElementById("resetModalOv");
  if(!ov){
    ov = document.createElement("div");
    ov.id = "resetModalOv";
    ov.style.cssText = "position:fixed;inset:0;background:#000000b3;display:flex;align-items:center;justify-content:center;z-index:250;padding:16px";
    ov.onclick = (e) => { if(e.target === ov) ov.style.display = "none"; };
    ov.innerHTML =
      '<div style="background:#0f172a;border:1px solid #ef4444;border-radius:12px;max-width:440px;width:100%;padding:20px;box-shadow:0 12px 32px #000000cc">' +
      '<div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:10px">' +
      '<b style="color:#f87171;font-size:1rem">⚠ Confirm Factory Reset</b>' +
      '<button type="button" class="sec" onclick="document.getElementById(\'resetModalOv\').style.display=\'none\'">✕</button>' +
      '</div>' +
      '<p style="margin:0 0 12px;color:#e2e8f0;font-size:.86rem;line-height:1.45">This will permanently delete <b>all files in /data</b>, including your Dispatcharr connection settings, API keys, user profiles, watch history, and cached library database. This cannot be undone.</p>' +
      '<p style="margin:0 0 8px;color:#fca5a5;font-size:.83rem">Type <b>RESET</b> below to enable the reset button:</p>' +
      '<input type="text" id="resetConfirmInp" placeholder="Type RESET" autocomplete="off" style="border-color:#ef4444;margin-bottom:14px">' +
      '<div style="display:flex;justify-content:flex-end;gap:8px">' +
      '<button type="button" class="sec" onclick="document.getElementById(\'resetModalOv\').style.display=\'none\'">Cancel</button>' +
      '<button type="button" id="resetExecBtn" class="btn" style="background:#dc2626;opacity:0.45;cursor:not-allowed" disabled onclick="executeFactoryReset()">Wipe /data &amp; Reset</button>' +
      '</div></div>';
    document.body.appendChild(ov);
    const inp = document.getElementById("resetConfirmInp");
    const btn = document.getElementById("resetExecBtn");
    inp.addEventListener("input", () => {
      const ok = inp.value.trim() === "RESET";
      btn.disabled = !ok;
      btn.style.opacity = ok ? "1" : "0.45";
      btn.style.cursor = ok ? "pointer" : "not-allowed";
    });
  }
  const inp = document.getElementById("resetConfirmInp");
  const btn = document.getElementById("resetExecBtn");
  inp.value = "";
  btn.disabled = true;
  btn.style.opacity = "0.45";
  btn.style.cursor = "not-allowed";
  ov.style.display = "flex";
  setTimeout(() => inp.focus(), 50);
}

async function executeFactoryReset(){
  const inp = document.getElementById("resetConfirmInp");
  if(!inp || inp.value.trim() !== "RESET") return;
  const btn = document.getElementById("resetExecBtn");
  const msgEl = document.getElementById("resetMsg");
  btn.disabled = true;
  btn.innerText = "Resetting...";
  try {
    const r = await fetch("/admin/api/factory-reset", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({confirm: "RESET"})
    });
    const d = await r.json();
    document.getElementById("resetModalOv").style.display = "none";
    if(!r.ok){
      msgEl.style.color = "#f87171";
      msgEl.innerText = d.detail || "Reset failed.";
      return;
    }
    msgEl.style.color = "#4ade80";
    msgEl.innerText = "Reset complete (" + (d.deleted || 0) + " items removed). Restarting container...";
    const waitReady = setInterval(async () => {
      try {
        const ping = await fetch("/admin/api/schema", {cache: "no-store"});
        if(ping.ok){ clearInterval(waitReady); location.reload(); }
      } catch(e) {}
    }, 1000);
  } catch(e) {
    document.getElementById("resetModalOv").style.display = "none";
    msgEl.style.color = "#f87171";
    msgEl.innerText = "Reset request failed.";
  }
}

load();
</script></body></html>"""
