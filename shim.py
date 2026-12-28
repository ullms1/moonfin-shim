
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

IMG_CACHE_DIR = os.getenv("IMG_CACHE_DIR", "/data/img_cache")
os.makedirs(IMG_CACHE_DIR, exist_ok=True)
_IMG_CLIENT = httpx.AsyncClient(timeout=15.0, follow_redirects=True)
import re
import asyncio
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone, timedelta

app = FastAPI(title="Dispatcharr-Moonfin Shim")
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

CHANNEL_CACHE = {}
ACTIVE_WS = set()
_CHAN_LOCK = asyncio.Lock()
_CHAN_REFRESHING = set()
VOD_CACHE = {}
_VOD_LOCK = asyncio.Lock()
_SER_LOCK = asyncio.Lock()
SERIES_CACHE = {}
SERIES_INFO_CACHE = {}
EPG_CACHE = {"ts": 0, "by_epg_id": {}, "raw_error": None, "sample_stream": None, "sample_xml_channels": []}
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

_PLAYBACK_MEM = None

def _get_pb_mem() -> dict:
    global _PLAYBACK_MEM
    if _PLAYBACK_MEM is None:
        _PLAYBACK_MEM = load_json(PLAYBACK_FILE)
    return _PLAYBACK_MEM

def get_user_item_state(user_id: str, item_id: str) -> dict:
    all_state = _get_pb_mem()
    user_state = all_state.get(user_id, {}).get(item_id, {})
    return {
        "PlaybackPositionTicks": user_state.get("PlaybackPositionTicks", 0),
        "PlayCount": user_state.get("PlayCount", 0),
        "IsFavorite": user_state.get("IsFavorite", False),
        "Played": user_state.get("Played", False),
        "LastPlayedDate": user_state.get("LastPlayedDate")
    }

def update_user_item_state(user_id: str, item_id: str, updates: dict):
    all_state = _get_pb_mem()
    user_map = all_state.setdefault(user_id, {})
    entry = user_map.setdefault(item_id, {
        "PlaybackPositionTicks": 0,
        "PlayCount": 0,
        "IsFavorite": False,
        "Played": False
    })
    entry.update(updates)
    save_json(PLAYBACK_FILE, all_state)
    return entry

def parse_xmltv_time(ts_str: str) -> str:
    if not ts_str:
        return datetime.now(timezone.utc).isoformat()
    parts = ts_str.strip().split()
    dt_part = parts[0][:14]
    tz_part = parts[1] if len(parts) > 1 else "+0000"
    try:
        dt = datetime.strptime(f"{dt_part}{tz_part}", "%Y%m%d%H%M%S%z")
        return dt.astimezone(timezone.utc).isoformat()
    except Exception:
        return datetime.now(timezone.utc).isoformat()

def strip_ns(tag: str) -> str:
    return tag.split("}", 1)[-1] if "}" in tag else tag

def parse_xmltv_program(prog: ET.Element, idx: int) -> dict:
    title = "Live Program"
    sub_title = ""
    overview = ""
    has_new_tag = False
    has_live_tag = False
    has_premiere_tag = False
    has_repeat_tag = False
    premiere_date = None
    icon_url = ""
    categories = []
    parent_index = None
    index_number = None

    for child in prog:
        tag = strip_ns(child.tag)
        text = (child.text or "").strip()

        if tag == "title" and text and title == "Live Program":
            title = text
        elif tag == "sub-title" and text and not sub_title:
            sub_title = text
        elif tag == "desc" and text and not overview:
            overview = text
        elif tag == "new":
            has_new_tag = True
        elif tag == "live":
            has_live_tag = True
        elif tag == "premiere":
            has_premiere_tag = True
        elif tag == "previously-shown":
            has_repeat_tag = True
            raw_air = (child.attrib.get("start") or "").strip()[:8]
            if len(raw_air) == 8 and raw_air.isdigit():
                try:
                    premiere_date = datetime.strptime(raw_air, "%Y%m%d").replace(tzinfo=timezone.utc).isoformat()
                except ValueError:
                    pass
        elif tag == "category" and text:
            categories.append(text)
        elif tag == "icon":
            icon_url = child.attrib.get("src", "") or icon_url
        elif tag == "episode-num" and text:
            sys_attr = child.attrib.get("system", "")
            if sys_attr == "xmltv_ns" and "." in text:
                parts = text.split(".")
                try:
                    if parts[0].strip():
                        parent_index = int(parts[0].split("/")[0]) + 1
                    if len(parts) > 1 and parts[1].strip():
                        index_number = int(parts[1].split("/")[0]) + 1
                except ValueError:
                    pass
            elif sys_attr == "onscreen" and parent_index is None:
                m = re.search(r"S(\d+)\s*E(\d+)", text, re.IGNORECASE)
                if m:
                    parent_index = int(m.group(1))
                    index_number = int(m.group(2))

    cat_lower = {c.lower() for c in categories}
    is_sports = any(k in cat_lower for k in ("sports", "sport", "football", "basketball", "baseball", "hockey", "soccer", "golf", "racing", "mma", "boxing", "sports event", "live sports"))
    is_news = any(k in cat_lower for k in ("news", "newscast", "current affairs", "weather", "local news"))
    is_movie = any(k in cat_lower for k in ("movie", "movies", "film", "feature film"))
    is_kids = any(k in cat_lower for k in ("kids", "children", "children's", "animated", "animation"))

    if "live" in cat_lower or "live broadcast" in cat_lower or title.lower().startswith("live:"):
        has_live_tag = True
    if "new" in cat_lower:
        has_new_tag = True

    is_live = bool(has_live_tag and not has_repeat_tag)
    is_premiere = bool(has_premiere_tag and not has_repeat_tag)
    is_new = bool((has_new_tag or is_premiere) and not has_repeat_tag and not is_live)
    is_repeat = bool(has_repeat_tag and not is_live and not is_new)
    is_series = bool(sub_title or parent_index is not None or index_number is not None or (not is_movie and not is_sports and not is_news))

    return {
        "title": title,
        "episode_title": sub_title,
        "overview": overview,
        "start": parse_xmltv_time(prog.attrib.get("start", "")),
        "end": parse_xmltv_time(prog.attrib.get("stop", "")),
        "is_live": is_live,
        "is_new": is_new,
        "is_premiere": is_premiere,
        "is_repeat": is_repeat,
        "is_sports": is_sports,
        "is_news": is_news,
        "is_movie": is_movie,
        "is_kids": is_kids,
        "is_series": is_series,
        "categories": categories,
        "parent_index": parent_index,
        "index_number": index_number,
        "premiere_date": premiere_date,
        "icon_url": icon_url,
        "idx": idx
    }

# ---------------------------------------------------------
# 1. SERVER DISCOVERY, PING & PLAYBACK REPORTING
# ---------------------------------------------------------
def _get_public_base(request: Request) -> str:
    env_pub = (os.getenv("SHIM_PUBLIC_URL") or "").strip().rstrip("/")
    if not admin_ui.is_lan_request(request):
        host = (request.headers.get("x-forwarded-host") or request.headers.get("host") or "").split(",")[0].strip()
        xf_proto = (request.headers.get("x-forwarded-proto") or "").split(",")[0].strip().lower()
        if host:
            h_only = host.split(":")[0].lower()
            is_ip_or_local = h_only.replace(".", "").isdigit() or h_only.endswith((".local", ".lan", ".internal")) or h_only == "localhost"
            proto = xf_proto if xf_proto in ("http", "https") else ("http" if is_ip_or_local else "https")
            return f"{proto}://{host}".rstrip("/")
        if env_pub:
            return env_pub
    return env_pub or "http://192.168.0.200:8097"

@app.get("/System/Info/Public")
@app.get("/System/Info")
async def system_info(request: Request):
    return {
        "LocalAddress": _get_public_base(request),
        "ServerName": _get_server_name(),
        "Version": "10.11.0",
        "ProductName": "Jellyfin Server",
        "OperatingSystem": "Linux",
        "Id": "d15047c4-0000-4000-8000-000000000001",
        "StartupWizardCompleted": True
    }

@app.get("/Plugins")
async def get_plugins(request: Request):
    return [
        {
            "Name": "Open Subtitles",
            "Version": "20.0.0.0",
            "Description": "Search and download subtitles via Moonfin Shim",
            "Id": "4b9ed42f-5185-48b5-9803-6ff2989014c4",
            "CanUninstall": False,
            "HasImage": False,
            "Status": "Active"
        },
        {
            "Name": "Moonfin",
            "Version": "3.1.1.0",
            "Description": "Moonfin Server Plugin",
            "Id": "8a1b2c3d-4e5f-6789-abcd-ef0123456789",
            "CanUninstall": False,
            "HasImage": False,
            "Status": "Active"
        }
    ]

@app.get("/Localization/Options")
async def get_localization_options(request: Request):
    return [
        {"Name": "English", "Value": "eng"},
        {"Name": "Spanish", "Value": "spa"},
        {"Name": "French", "Value": "fre"},
        {"Name": "German", "Value": "ger"},
        {"Name": "Italian", "Value": "ita"},
        {"Name": "Portuguese", "Value": "por"},
        {"Name": "Japanese", "Value": "jpn"},
        {"Name": "Korean", "Value": "kor"}
    ]

@app.get("/System/Ping")
@app.post("/System/Ping")
async def system_ping():
    return Response(content="Jellyfin Server", media_type="text/plain")

@app.get("/Branding/Configuration")
async def branding_config():
    return {"LoginDisclaimer": "", "CustomCss": "", "SplashscreenEnabled": False}

@app.get("/System/Configuration/encoding")
async def encoding_config():
    return {"EnableHardwareEncoding": False}

@app.post("/Sessions/Capabilities")
@app.post("/Sessions/Capabilities/Full")
@app.post("/ClientLog/Document")
async def empty_ok():
    return Response(status_code=204)






@app.post("/UserFavoriteItems/{item_id}")
@app.post("/Users/{user_id}/FavoriteItems/{item_id}")
async def mark_favorite(request: Request, item_id: str, user_id: str = ""):
    session = get_session(request)
    uid = session["user_id"]
    app.state.tmap_dict = None
    app.state.chan_list_dict = None
    app.state.livetv_resp_cache = {}
    app.state.cg_resp_cache = {}
    app.state.lib_pool_cache = {}
    extra_ids = []
    if item_id.startswith(("sxm_", "sxmalb_")):
        sid = item_id.split("~", 1)[0].split("_", 1)[1]
        update_user_item_state(uid, f"sxm_{sid}", {"IsFavorite": True})
        update_user_item_state(uid, f"sxmalb_{sid}", {"IsFavorite": True})
        extra_ids.extend([f"sxm_{sid}", f"sxmalb_{sid}"])
    entry = update_user_item_state(uid, item_id, {"IsFavorite": True})
    res_dto = {
        "Rating": 0.0,
        "PlayedPercentage": 0.0,
        "UnplayedItemCount": 0,
        "PlaybackPositionTicks": int(entry.get("PlaybackPositionTicks") or 0),
        "PlayCount": int(entry.get("PlayCount") or 0),
        "IsFavorite": True,
        "Likes": False,
        "LastPlayedDate": entry.get("LastPlayedDate"),
        "Played": bool(entry.get("Played", False)),
        "Key": item_id,
        "ItemId": item_id
    }
    _aio.create_task(_broadcast_ws_user_data(uid, item_id, res_dto, extra_ids=extra_ids))
    return res_dto

@app.delete("/UserFavoriteItems/{item_id}")
@app.delete("/Users/{user_id}/FavoriteItems/{item_id}")
async def unmark_favorite(request: Request, item_id: str, user_id: str = ""):
    session = get_session(request)
    uid = session["user_id"]
    app.state.tmap_dict = None
    app.state.chan_list_dict = None
    app.state.livetv_resp_cache = {}
    app.state.cg_resp_cache = {}
    app.state.lib_pool_cache = {}
    extra_ids = []
    if item_id.startswith(("sxm_", "sxmalb_")):
        sid = item_id.split("~", 1)[0].split("_", 1)[1]
        update_user_item_state(uid, f"sxm_{sid}", {"IsFavorite": False})
        update_user_item_state(uid, f"sxmalb_{sid}", {"IsFavorite": False})
        extra_ids.extend([f"sxm_{sid}", f"sxmalb_{sid}"])
    entry = update_user_item_state(uid, item_id, {"IsFavorite": False})
    res_dto = {
        "Rating": 0.0,
        "PlayedPercentage": 0.0,
        "UnplayedItemCount": 0,
        "PlaybackPositionTicks": int(entry.get("PlaybackPositionTicks") or 0),
        "PlayCount": int(entry.get("PlayCount") or 0),
        "IsFavorite": False,
        "Likes": False,
        "LastPlayedDate": entry.get("LastPlayedDate"),
        "Played": bool(entry.get("Played", False)),
        "Key": item_id,
        "ItemId": item_id
    }
    _aio.create_task(_broadcast_ws_user_data(uid, item_id, res_dto, extra_ids=extra_ids))
    return res_dto

# ---------------------------------------------------------
# 2. AUTHENTICATION & USERS
# ---------------------------------------------------------
@app.get("/Users/Public")
async def users_public():
    return []

def _build_user_dto(username: str, user_id: str):
    return {
        "Name": username,
        "ServerId": "d15047c4-0000-4000-8000-000000000001",
        "Id": user_id,
        "HasPassword": True,
        "HasConfiguredPassword": True,
        "HasConfiguredEasyPassword": False,
        "EnableAutoLogin": False,
        "Configuration": {
            "PlayDefaultAudioTrack": True,
            "SubtitleLanguagePreference": "eng",
            "DisplayMissingEpisodes": False,
            "GroupedFolders": [],
            "SubtitleMode": "None",
            "DisplayCollectionsView": False,
            "EnableLocalPassword": False,
            "OrderedViews": [],
            "LatestItemsExcludes": [],
            "MyMediaExcludes": [],
            "HidePlayedInLatest": True,
            "RememberAudioSelections": True,
            "RememberSubtitleSelections": False,
            "EnableNextEpisodeAutoPlay": True,
            "CastReceiverId": ""
        },
        "Policy": {
            "IsAdministrator": True,
            "IsHidden": False,
            "IsDisabled": False,
            "BlockedTags": [],
            "AllowedTags": [],
            "EnableUserPreferenceAccess": True,
            "AccessSchedules": [],
            "BlockUnratedItems": [],
            "EnableRemoteControlOfOtherUsers": False,
            "EnableSharedDeviceControl": True,
            "EnableRemoteAccess": True,
            "EnableLiveTvManagement": dvr.user_has_dvr_access_sync({"user_id": user_id, "username": username}),
            "EnableLiveTvAccess": True,
            "EnableMediaPlayback": True,
            "EnableAudioPlaybackTranscoding": True,
            "EnableVideoPlaybackTranscoding": True,
            "EnablePlaybackRemuxing": True,
            "ForceRemoteSourceTranscoding": False,
            "EnableContentDeletion": False,
            "EnableContentDeletionFromFolders": [],
            "EnableContentDownloading": True,
            "EnableSyncTranscoding": True,
            "EnableMediaConversion": True,
            "EnabledDevices": [],
            "EnableAllDevices": True,
            "EnabledChannels": [],
            "EnableAllChannels": True,
            "EnabledFolders": [],
            "EnableAllFolders": True,
            "InvalidLoginAttemptCount": 0,
            "LoginAttemptsBeforeLockout": -1,
            "MaxActiveSessions": 0,
            "EnablePublicSharing": False,
            "BlockedMediaFolders": [],
            "BlockedChannels": [],
            "RemoteClientBitrateLimit": 0,
            "AuthenticationProviderId": "Jellyfin.Server.Implementations.Users.DefaultAuthenticationProvider",
            "PasswordResetProviderId": "Jellyfin.Server.Implementations.Users.DefaultPasswordResetProvider",
            "SyncPlayAccess": "CreateAndJoinGroups"
        }
    }

@app.get("/Users/Me")
@app.get("/Users/{user_id}")
async def get_user(request: Request, user_id: str = "me"):
    session = get_session(request)
    return _build_user_dto(session["username"], session["user_id"])

@app.post("/Users/AuthenticateByName")
async def authenticate_by_name(request: Request):
    try:
        body = await request.json()
    except Exception:
        body = dict(await request.form())
    username = (body.get("Username") or body.get("username") or request.query_params.get("Username") or "").strip()
    password = body.get("Pw") or body.get("Password") or body.get("password") or request.query_params.get("Pw") or ""

    async with httpx.AsyncClient() as client:
        resp = await client.get(
            f"{DISPATCHARR_URL}/player_api.php",
            params={"username": username, "password": password}
        )
        if resp.status_code != 200:
            raise HTTPException(status_code=401, detail="Dispatcharr unreachable")
        
        xc_data = resp.json()
        if xc_data.get("user_info", {}).get("auth") != 1:
            raise HTTPException(status_code=401, detail="Invalid credentials")

    user_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"dispatcharr-{username}"))
    token = uuid.uuid4().hex

    sessions = load_json(SESSIONS_FILE)
    sessions[token] = {
        "user_id": user_id,
        "username": username,
        "password": password
    }
    save_json(SESSIONS_FILE, sessions)

    _pub_sid = "d15047c4-0000-4000-8000-000000000001"
    return {
        "User": {
            "Name": username,
            "ServerId": _pub_sid,
            "Id": user_id,
            "HasPassword": True,
            "HasConfiguredPassword": True,
            "HasConfiguredEasyPassword": False,
            "EnableAutoLogin": False,
            "Configuration": {
                "PlayDefaultAudioTrack": True,
                "SubtitleLanguagePreference": "eng",
                "DisplayMissingEpisodes": False,
                "GroupedFolders": [],
                "SubtitleMode": "None",
                "DisplayCollectionsView": False,
                "EnableLocalPassword": False,
                "OrderedViews": [],
                "LatestItemsExcludes": [],
                "MyMediaExcludes": [],
                "HidePlayedInLatest": True,
                "RememberAudioSelections": True,
                "RememberSubtitleSelections": True,
                "EnableNextEpisodeAutoPlay": True,
                "CastReceiverId": ""
            },
            "Policy": {
                "IsAdministrator": True,
                "IsHidden": False,
                "IsDisabled": False,
                "BlockedTags": [],
                "AllowedTags": [],
                "EnableUserPreferenceAccess": True,
                "AccessSchedules": [],
                "BlockUnratedItems": [],
                "EnableRemoteControlOfOtherUsers": False,
                "EnableSharedDeviceControl": True,
                "EnableRemoteAccess": True,
                "EnableLiveTvManagement": dvr.user_has_dvr_access_sync({"user_id": user_id, "username": username}),
                "EnableLiveTvAccess": True,
                "EnableMediaPlayback": True,
                "EnableAudioPlaybackTranscoding": True,
                "EnableVideoPlaybackTranscoding": True,
                "EnablePlaybackRemuxing": True,
                "ForceRemoteSourceTranscoding": False,
                "EnableContentDeletion": False,
                "EnableContentDeletionFromFolders": [],
                "EnableContentDownloading": True,
                "EnableSyncTranscoding": True,
                "EnableMediaConversion": True,
                "EnabledDevices": [],
                "EnableAllDevices": True,
                "EnabledChannels": [],
                "EnableAllChannels": True,
                "EnabledFolders": [],
                "EnableAllFolders": True,
                "InvalidLoginAttemptCount": 0,
                "LoginAttemptsBeforeLockout": -1,
                "MaxActiveSessions": 0,
                "EnablePublicSharing": False,
                "BlockedMediaFolders": [],
                "BlockedChannels": [],
                "RemoteClientBitrateLimit": 0,
                "AuthenticationProviderId": "Jellyfin.Server.Implementations.Users.DefaultAuthenticationProvider",
                "PasswordResetProviderId": "Jellyfin.Server.Implementations.Users.DefaultPasswordResetProvider",
                "SyncPlayAccess": "CreateAndJoinGroups"
            }
        },
        "AccessToken": token,
        "ServerId": _pub_sid
    }

# ---------------------------------------------------------
# 3. MOONBASE PLUGIN ENDPOINTS (CLIENT CONTROL & SYNC)
# ---------------------------------------------------------
@app.get("/Moonfin/Ping")
@app.get("/Moonfin/ping")
async def moonfin_ping():
    key = _get_tmdb_key()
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

@app.get("/Moonfin/Settings/Stream")
async def moonfin_settings_stream(request: Request):
    q = _aio.Queue()
    admin_ui.SSE_SUBSCRIBERS.add(q)
    async def event_generator():
        try:
            yield "event: connected\ndata: {\"status\":\"ok\"}\n\n"
            await _aio.sleep(0.8)
            for _pt in ("tv", "desktop", "mobile", "tablet", "global"):
                yield f"event: settings_updated\ndata: {{\"type\":\"settings_updated\",\"profile\":\"{_pt}\",\"profileType\":\"{_pt}\"}}\n\n"
            while True:
                if await request.is_disconnected():
                    break
                try:
                    msg = await _aio.wait_for(q.get(), timeout=25.0)
                    for _pt in ("tv", "desktop", "mobile", "tablet", "global"):
                        _pl = json.dumps({"type": "settings_updated", "event": "settings_updated", "profile": _pt, "profileType": _pt, "timestamp": datetime.now(timezone.utc).isoformat()})
                        yield f"event: settings_updated\ndata: {_pl}\n\ndata: {_pl}\n\n"
                except _aio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            admin_ui.SSE_SUBSCRIBERS.discard(q)
    return StreamingResponse(event_generator(), media_type="text/event-stream", headers={"X-Accel-Buffering": "no", "Cache-Control": "no-cache", "Connection": "keep-alive"})


@app.get("/Moonfin/Settings/Resolved/{device_type}")
@app.get("/Moonfin/Settings")
async def get_moonfin_settings(request: Request, device_type: str = ""):
    session = get_session(request)
    return admin_ui.resolve_settings_for_user(session["user_id"], _infer_device_type(request, device_type))


@app.post("/Moonfin/Settings")
@app.post("/Moonfin/Settings/Sync")
@app.post("/Moonfin/Settings/Profile/{device_type}")
@app.post("/Moonfin/Settings/{device_type}")
async def save_moonfin_settings(request: Request, device_type: str = "tv"):
    session = get_session(request)
    payload = await request.json()
    prof = payload.get("profile", payload) if isinstance(payload, dict) else {}
    print("[MOONFIN SYNC] recommendationSystemSource =", repr(prof.get("recommendationSystemSource")))
    uid_s = session["user_id"]
    dev_s = _infer_device_type(request, device_type)
    u_all = admin_ui.load_json(admin_ui.USER_SETTINGS_FILE, {})
    if not isinstance(u_all, dict): u_all = {}
    g_cfg = admin_ui._ensure_v2_config(admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG))
    u_locks_m = ((g_cfg.get("userLocks") or {}).get(uid_s) or {}).get(dev_s) or (g_cfg.get("globalLocks") or {}).get(dev_s) or {}
    clean_prof = {
        k: v for k, v in prof.items()
        if not k.startswith("tmdb") and k not in ("homeSections", "homeRowOrder", "enforcedByAdmin", "enforcedFields", "lockedFields", "profile", "settings")
        and not bool(u_locks_m.get(k, False))
    } if isinstance(prof, dict) else {}
    cur_u_rec = u_all.setdefault(uid_s, {})
    cur_u_rec.setdefault(dev_s, {}).update(clean_prof)
    if dev_s == "tv": cur_u_rec["profile"] = dict(cur_u_rec[dev_s])
    u_all[uid_s] = cur_u_rec
    if clean_prof and g_cfg.get("_pushedKeys"):
        g_cfg["_pushedKeys"] = [x for x in g_cfg["_pushedKeys"] if x not in clean_prof]
    admin_ui.save_json(admin_ui.USER_SETTINGS_FILE, u_all)
    admin_ui.save_json(admin_ui.ADMIN_CONFIG_FILE, g_cfg)
    resolved = admin_ui.resolve_settings_for_user(session["user_id"], device_type)
    return {"status": "saved", **resolved}

@app.get("/Moonfin/Themes")
async def moonfin_themes():
    return {"themes": [], "activeTheme": None}


_TMDB_CACHE = {}

def _get_tmdb_key() -> str:
    g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG)
    return (g.get("tmdbApiKey") or os.getenv("TMDB_API_KEY", "")).strip()


_TMDB_MATCH_FILE = "/data/tmdb_matches.json"
_TMDB_THUMB_FILE = "/data/tmdb_thumbs.json"
_TMDB_MATCH_CACHE = load_json(_TMDB_MATCH_FILE) if os.path.exists(_TMDB_MATCH_FILE) else {}
_TMDB_THUMB_CACHE = load_json(_TMDB_THUMB_FILE) if os.path.exists(_TMDB_THUMB_FILE) else {}
_NORM_LIB_INDEX = {}

def _ensure_tmdb_index(conn):
    conn.execute("CREATE TABLE IF NOT EXISTS tmdb_index (user_id TEXT, tmdb_id TEXT, item_id TEXT, PRIMARY KEY (user_id, tmdb_id))")

def _series_identity_key(name: str, year: any = None) -> str:
    norm_n = _norm_title_str(name)
    if not year:
        m = re.search(r"\b(19\d\d|20\d\d)\b", str(name))
        year = m.group(1) if m else None
    y_str = str(int(year)) if year and str(year).isdigit() and int(year) > 1900 else ""
    return f"{norm_n}_{y_str}" if y_str else norm_n

def _norm_title_str(s: str) -> str:
    s = (s or "").replace(".", " ").replace("_", " ").replace("judgement", "judgment").replace("Judgement", "Judgment")
    s = re.sub(r"^\s*(?:US|UK|CA|AU|EN|ES|FR|DE|IT|PT|NL|SE|NO|DK|FI|PL|RU|TR|AR|HI|KO|JA|ZH|LAT|MULTI|SUB|DUB|4K|UHD|FHD|HD|3D)\s*[-:|/]\s*", "", s, flags=re.I)
    s = re.sub(r"\s*[\(\[].*?[\)\]]\s*", " ", s)
    s = re.sub(r"\b(?:4K|UHD|FHD|HD|SD|1080P|720P|2160P|HDR|DV|HEVC|X264|X265|WEB-DL|BLURAY|EXTENDED|REMASTERED|DIRECTORS CUT)\b", " ", s, flags=re.I)
    s = s.replace("&", " and ").replace("'", "").replace("\u2019", "")
    s = re.sub(r"[^a-z0-9\s]", " ", s.lower()).strip()
    s = re.sub(r"\s+", " ", s)
    return re.sub(r"^the\s+", "", s)

def _get_norm_lib_index(conn, uid: str) -> dict:
    if uid in _NORM_LIB_INDEX:
        return _NORM_LIB_INDEX[uid]
    idx_map = {}
    rows = conn.execute("SELECT id, type, name FROM items WHERE type IN ('Movie', 'Series')").fetchall()
    for r in rows:
        iid, itype, iname = r[0], r[1], r[2] or ""
        nn = _norm_title_str(iname)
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
            wanted_norms = [_norm_title_str(q) for q in (title, orig_title) if q]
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
            img_bd = "https://" + "image." + "tmdb.org" + "/t/p/w780"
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
        save_json(_TMDB_MATCH_FILE, _TMDB_MATCH_CACHE)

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
    img_base = "https://" + "image." + "tmdb.org" + "/t/p/"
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

@app.get("/Moonfin/CustomRows/Items")
async def moonfin_custom_rows_items(
    request: Request,
    source: str = Query(default=""),
    type: str = Query(default=""),
    params: str = Query(default="{}"),
    language: str = Query(default="en"),
    limit: int = Query(default=20)
):
    key = _get_tmdb_key()
    if not key:
        return {"Items": [], "items": [], "TotalRecordCount": 0, "error": "TMDB API key not configured"}
    try:
        session = get_session(request)
        uid = session["user_id"]
    except Exception:
        s_all = load_json(SESSIONS_FILE)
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


async def _tmdb_get(ep: str, params: dict = None):
    key = _get_tmdb_key()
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
    tmdb_base = "https://" + "api." + "themoviedb.org" + "/3/"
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

def _clean_search_query(raw_name: str) -> str:
    s = (raw_name or "").replace(".", " ").replace("_", " ")
    s = re.sub(r"^\s*(?:[A-Z]{2,4}|4K|UHD|FHD|HD|SD|3D|VIP|NEW|TOP|VOD)\s*(?:[-:|/]\s*|\s+)", "", s, flags=re.I)
    s = re.sub(r"\s*[\(\[].*?[\)\]]\s*", " ", s)
    s = re.sub(r"\b(?:4K|UHD|FHD|HD|SD|1080P|720P|2160P|HDR10\+?|HDR|DV|HEVC|H264|H265|X264|X265|WEB-DL|WEBRIP|BLURAY|BDRIP|EXTENDED|UNRATED|REMASTERED|DIRECTORS\s*CUT|MULTI|SUB|DUB)\b", " ", s, flags=re.I)
    return re.sub(r"\s+", " ", s).strip(" -:|/")

async def _tmdb_best_match(media_type: str, raw_name: str, year=None):
    from difflib import SequenceMatcher
    mt = "tv" if media_type in ("tv", "Series") else "movie"
    yr_key = "first_air_date_year" if mt == "tv" else "year"
    date_key = "first_air_date" if mt == "tv" else "release_date"
    title_keys = ("name", "original_name") if mt == "tv" else ("title", "original_title")
    yr_int = int(year) if year and str(year).isdigit() else None
    if not yr_int:
        ym = re.search(r"\((19\d{2}|20\d{2})\)", raw_name or "")
        if ym:
            yr_int = int(ym.group(1))
    clean_q = _clean_search_query(raw_name)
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
            res = await _tmdb_get(f"search/{mt}", {"query": q_str, yr_key: str(yr_int)})
            hits = (res or {}).get("results") or []
        if not hits:
            res = await _tmdb_get(f"search/{mt}", {"query": q_str})
            hits = (res or {}).get("results") or []
        if hits:
            break
    if not hits:
        return None
    norm_q = _norm_title_str(clean_q)
    best_hit, best_score = None, 0.0
    for h in hits[:8]:
        cand_norms = [_norm_title_str(h.get(tk) or "") for tk in title_keys if h.get(tk)]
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

@app.get("/Moonfin/Tmdb/Details")
async def moonfin_tmdb_details(tmdbId: str = Query(default=""), mediaType: str = Query(default="movie"), type: str = Query(default=""), language: str = Query(default="en-US")):
    mt = "tv" if (mediaType or type).lower() in ("tv", "series") else "movie"
    data = await _tmdb_get(f"{mt}/{tmdbId}", {"language": language, "append_to_response": "credits,videos,external_ids"})
    return data or {}

@app.get("/Moonfin/Tmdb/EpisodeRating")
async def moonfin_tmdb_ep_rating(tmdbId: str = Query(default=""), season: int = Query(default=1), episode: int = Query(default=1)):
    data = await _tmdb_get(f"tv/{tmdbId}/season/{season}/episode/{episode}")
    if not data:
        return {}
    return {"rating": data.get("vote_average"), "voteAverage": data.get("vote_average"), "voteCount": data.get("vote_count"), "name": data.get("name"), "overview": data.get("overview"), "stillPath": data.get("still_path")}

@app.get("/Moonfin/Tmdb/NextEpisode")
async def moonfin_tmdb_next_ep(tmdbId: str = Query(default="")):
    data = await _tmdb_get(f"tv/{tmdbId}")
    return (data or {}).get("next_episode_to_air") or {}

@app.get("/Moonfin/Tmdb/Reviews")
async def moonfin_tmdb_reviews(tmdbId: str = Query(default=""), mediaType: str = Query(default="movie"), type: str = Query(default="")):
    mt = "tv" if (mediaType or type).lower() in ("tv", "series") else "movie"
    data = await _tmdb_get(f"{mt}/{tmdbId}/reviews")
    return {"results": (data or {}).get("results", []), "reviews": (data or {}).get("results", [])}

@app.get("/Moonfin/Tmdb/Thumb")
async def moonfin_tmdb_thumb(tmdbId: str = Query(default=""), mediaType: str = Query(default="movie"), type: str = Query(default="")):
    mt = "tv" if (mediaType or type).lower() in ("tv", "series") else "movie"
    tk = f"{mt}:{tmdbId}"
    if tk in _TMDB_THUMB_CACHE and _TMDB_THUMB_CACHE[tk]:
        url = _TMDB_THUMB_CACHE[tk]
        return {"url": url, "imageUrl": url, "thumbUrl": url}
    img_base = "https://" + "image." + "tmdb.org" + "/t/p/w500"
    fp = ""
    det = await _tmdb_get(f"{mt}/{tmdbId}")
    if isinstance(det, dict):
        fp = det.get("backdrop_path") or ""
    if not fp:
        data = await _tmdb_get(f"{mt}/{tmdbId}/images", {"include_image_language": "en,null"})
        bds = (data or {}).get("backdrops") or []
        if bds and isinstance(bds, list):
            first_bd = next(iter(bds), {})
            fp = first_bd.get("file_path") or ""
    if not fp and isinstance(det, dict):
        fp = det.get("poster_path") or ""
    url = f"{img_base}{fp}" if fp else ""
    if url:
        _TMDB_THUMB_CACHE[tk] = url
        save_json(_TMDB_THUMB_FILE, _TMDB_THUMB_CACHE)
    return {"url": url, "imageUrl": url, "thumbUrl": url}

@app.get("/Moonfin/Tmdb/ProductionCompanies")
@app.get("/Moonfin/Tmdb/StudioLogos")
async def moonfin_tmdb_studios(tmdbId: str = Query(default=""), mediaType: str = Query(default="movie"), type: str = Query(default="")):
    mt = "tv" if (mediaType or type).lower() in ("tv", "series") else "movie"
    data = await _tmdb_get(f"{mt}/{tmdbId}")
    companies = (data or {}).get("production_companies") or []
    img_base = "https://" + "image." + "tmdb.org" + "/t/p/w300"
    logos = [{"id": c.get("id"), "name": c.get("name"), "logoPath": c.get("logo_path"), "logoUrl": f"{img_base}{c['logo_path']}" if c.get("logo_path") else ""} for c in companies]
    return {"companies": logos, "logos": logos}

@app.get("/Moonfin/Tmdb/PersonLinks")
async def moonfin_tmdb_person_links(tmdbId: str = Query(default=""), personId: str = Query(default="")):
    pid = personId or tmdbId
    data = await _tmdb_get(f"person/{pid}/external_ids")
    return data or {}

@app.get("/Moonfin/Tmdb/Config")
@app.get("/Moonfin/Tmdb/Status")
async def moonfin_tmdb_status():
    key = _get_tmdb_key()
    return {"enabled": bool(key), "configured": bool(key), "hasApiKey": bool(key), "apiKey": key}

@app.get("/Moonfin/Tmdb/{subpath:path}")
async def moonfin_tmdb_proxy(request: Request, subpath: str):
    key = _get_tmdb_key()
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

async def _match_tmdb_to_library(uid: str, tmdb_id: str, mtype: str = "movie") -> tuple[str, dict]:
    tid_s = str(tmdb_id).strip()
    target_type = "Movie" if mtype == "movie" else "Series"
    tmdb_ep = f"movie/{tid_s}" if mtype == "movie" else f"tv/{tid_s}"
    tmdb_data = await _tmdb_get(tmdb_ep)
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
            t_title = _norm_title_str(tmdb_data.get("title") or tmdb_data.get("name") or "")
            t_rel = tmdb_data.get("release_date") or tmdb_data.get("first_air_date") or ""
            t_year = int(t_rel[:4]) if len(t_rel) >= 4 and t_rel[:4].isdigit() else None
            
            rows = conn.execute("SELECT id, name, year FROM items WHERE user_id=? AND type=?", (uid, target_type)).fetchall()
            for iid, iname, iyear in rows:
                if _norm_title_str(iname) == t_title:
                    if t_year is None or iyear is None or abs(int(iyear) - t_year) <= 1:
                        match_id = iid
                        break

        if match_id:
            conn.execute("INSERT OR REPLACE INTO tmdb_index (user_id, tmdb_id, item_id) VALUES (?, ?, ?)", (uid, tid_s, match_id))
            conn.commit()

    return match_id, tmdb_data

@app.get("/Moonfin/Seerr/Config")
@app.get("/Moonfin/Seerr/Status")
async def moonfin_seerr():
    return {"enabled": True, "connected": True, "version": "1.0.0"}

@app.get("/Moonfin/Seerr/Api/settings/public")
async def moonfin_seerr_settings():
    return {"initialized": True, "applicationTitle": "Overseerr", "localLogin": True}

@app.get("/Moonfin/Seerr/Api/auth/me")
@app.post("/Moonfin/Seerr/Login")
@app.post("/Moonfin/Seerr/Api/auth/login")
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

@app.get("/Moonfin/Seerr/Api/movie/{tmdb_id}")
async def moonfin_seerr_movie(request: Request, tmdb_id: int):
    session = get_session(request)
    uid = session.get("user_id", "")
    match_id, tmdb_data = await _match_tmdb_to_library(uid, str(tmdb_id), "movie")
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

@app.get("/Moonfin/Seerr/Api/tv/{tmdb_id}")
async def moonfin_seerr_tv(request: Request, tmdb_id: int):
    session = get_session(request)
    uid = session.get("user_id", "")
    match_id, tmdb_data = await _match_tmdb_to_library(uid, str(tmdb_id), "tv")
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

@app.get("/Moonfin/Seerr/Api/search")
async def moonfin_seerr_search(request: Request, query: str = Query(default=""), page: int = Query(default=1)):
    session = get_session(request)
    uid = session.get("user_id", "")
    q = query.strip()
    if q.isdigit():
        mid, data = await _match_tmdb_to_library(uid, q, "movie")
        if not mid:
            mid, data = await _match_tmdb_to_library(uid, q, "tv")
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

    norm_q = _norm_title_str(q)
    results = []
    with db.get_conn() as conn:
        _ensure_tmdb_index(conn)
        rows = conn.execute(
            "SELECT id, type, name, year, data_json FROM items WHERE user_id=? AND type IN ('Movie', 'Series')",
            (uid,)
        ).fetchall()
        for iid, itype, iname, iyear, dj_str in rows:
            if _norm_title_str(iname) == norm_q:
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

@app.get("/Moonfin/AnimeMarkers/Items")
@app.get("/Moonfin/PosterBadges/Items")
async def moonfin_item_overlays(request: Request, ids: str = Query(default="")):
    out = {}
    id_list = [x.strip() for x in ids.split(",") if x.strip()]
    rec_ids = [x for x in id_list if x.startswith("rec_")]
    if rec_ids:
        try:
            session = get_session(request)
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

@app.get("/Moonfin/Notifications/Prefs")
@app.get("/Moonfin/WatchParty/Config")
@app.get("/Moonfin/Games/Libraries")
@app.get("/Moonfin/Pin")
async def moonfin_stubs():
    return {"enabled": False, "items": []}

# ---------------------------------------------------------
# 4. HOME VIEWS & DISPATCHARR DATA FETCHERS (LIVE TV + VOD)
# ---------------------------------------------------------
@app.get("/Users/{user_id}/Views")
@app.get("/DisplayPreferences/{dp_id}")
@app.post("/DisplayPreferences/{dp_id}")
async def get_display_preferences(request: Request, dp_id: str, userId: str = Query(default=""), client: str = Query(default="emby")):
    session = get_session(request)
    uid = userId or session["user_id"]
    res = admin_ui.resolve_settings_for_user(uid, "tv")
    order_list = res.get("homeRowOrder") or ["resume", "livetv", "smalllibrarytiles", "recentlyreleased"]
    custom = {f"homesection{i}": rtype for i, rtype in enumerate(order_list[:15])}
    return {
        "Id": dp_id,
        "SortBy": "SortName",
        "SortOrder": "Ascending",
        "RememberIndexing": False,
        "PrimaryImageHeight": 250,
        "PrimaryImageWidth": 250,
        "CustomPrefs": custom,
        "ScrollDirection": "Horizontal",
        "ShowBackdrop": True,
        "RememberSorting": False,
        "ShowSidebar": False,
        "Client": client
    }

@app.get("/UserViews")
async def get_user_views(request: Request, user_id: str = ""):
    session = get_session(request)
    _aio.create_task(sync_user_to_sqlite(session))
    g_cfg = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG)
    views = []
    if g_cfg.get("enableLiveTv", True):
        views.append({"Name": "Live TV", "ServerId": SERVER_ID, "Id": LIVETV_VIEW_ID, "Type": "CollectionFolder", "CollectionType": "livetv", "IsFolder": True})
    if g_cfg.get("enableVodMovies", True):
        views.append({"Name": "Movies", "ServerId": SERVER_ID, "Id": MOVIES_VIEW_ID, "Type": "CollectionFolder", "CollectionType": "movies", "IsFolder": True})
    if g_cfg.get("enableVodSeries", True):
        views.append({"Name": "Shows", "ServerId": SERVER_ID, "Id": SERIES_VIEW_ID, "Type": "CollectionFolder", "CollectionType": "tvshows", "IsFolder": True})
    if _get_tmdb_key():
        if g_cfg.get("enableTopTmdbMovies", True):
            views.append({"Name": "Top TMDB Movies", "ServerId": SERVER_ID, "Id": TOP_MOVIES_VIEW_ID, "Type": "CollectionFolder", "CollectionType": "movies", "IsFolder": True})
        if g_cfg.get("enableTopTmdbSeries", True):
            views.append({"Name": "Top TMDB Shows", "ServerId": SERVER_ID, "Id": TOP_SERIES_VIEW_ID, "Type": "CollectionFolder", "CollectionType": "tvshows", "IsFolder": True})
    if siriusxm.is_enabled():
        views.append({"Name": "SiriusXM", "ServerId": SERVER_ID, "Id": siriusxm.MUSIC_VIEW_ID, "Type": "CollectionFolder", "CollectionType": "music", "IsFolder": True})
    return {"Items": views, "TotalRecordCount": len(views)}
    if False:
        return {
        "Items": [
            {
                "Name": "Live TV",
                "ServerId": SERVER_ID,
                "Id": LIVETV_VIEW_ID,
                "Type": "CollectionFolder",
                "CollectionType": "livetv",
                "IsFolder": True
            },
            {
                "Name": "Movies",
                "ServerId": SERVER_ID,
                "Id": MOVIES_VIEW_ID,
                "Type": "CollectionFolder",
                "CollectionType": "folders",
                "IsFolder": True
            },
            {
                "Name": "Shows",
                "ServerId": SERVER_ID,
                "Id": SERIES_VIEW_ID,
                "Type": "CollectionFolder",
                "CollectionType": "folders",
                "IsFolder": True
            }
        ],
        "TotalRecordCount": 3
    }

@app.get("/LiveTv/Info")
async def get_livetv_info(request: Request):
    session = get_session(request)
    return {
        "Services": [{"Name": "Dispatcharr", "Status": "Ok"}],
        "IsEnabled": True,
        "EnabledUsers": [session["user_id"]]
    }

_EPG_FETCH_TASK = None

def _save_epg_disk_gz(by_epg, ts):
    import gzip
    gz_tmp = "/data/epg_cache.json.gz.tmp"
    gz_final = "/data/epg_cache.json.gz"
    try:
        with gzip.open(gz_tmp, "wt", encoding="utf-8") as f:
            json.dump({"ts": ts, "by_epg_id": by_epg}, f)
        os.replace(gz_tmp, gz_final)
        if os.path.exists("/data/epg_cache.json"):
            try: os.remove("/data/epg_cache.json")
            except Exception: pass
    except Exception as e:
        print("[EPG GZ SAVE ERR]", e)

async def _bg_epg_refresh(session: dict):
    global _EPG_FETCH_TASK
    try:
        await _do_fetch_xmltv_epg(session)
    finally:
        _EPG_FETCH_TASK = None

async def fetch_xmltv_epg(session: dict):
    global _EPG_FETCH_TASK
    now_ts = time.time()
    # 1. Fresh in RAM (< 4 hours) -> return immediately
    if EPG_CACHE["by_epg_id"] and (now_ts - EPG_CACHE["ts"]) < 14400:
        return EPG_CACHE["by_epg_id"]

    # 2. Stale in RAM (>= 4 hours) -> return immediately, refresh in background
    if EPG_CACHE["by_epg_id"]:
        if _EPG_FETCH_TASK is None or _EPG_FETCH_TASK.done():
            _EPG_FETCH_TASK = asyncio.create_task(_bg_epg_refresh(session))
        return EPG_CACHE["by_epg_id"]

    # 3. Cold RAM -> check disk (.gz or .json)
    if os.path.exists("/data/epg_cache.json.gz"):
        try:
            import gzip
            with gzip.open("/data/epg_cache.json.gz", "rt", encoding="utf-8") as f:
                d = json.load(f)
                if isinstance(d, dict) and d.get("by_epg_id"):
                    EPG_CACHE["ts"] = float(d.get("ts") or now_ts)
                    EPG_CACHE["by_epg_id"] = d["by_epg_id"]
                    if (now_ts - EPG_CACHE["ts"]) >= 14400:
                        _EPG_FETCH_TASK = asyncio.create_task(_bg_epg_refresh(session))
                    return EPG_CACHE["by_epg_id"]
        except Exception:
            pass

    return await _do_fetch_xmltv_epg(session)

async def _do_fetch_xmltv_epg(session: dict):
    now_ts = time.time()

    by_epg = {}
    try:
        async with httpx.AsyncClient(timeout=90.0, follow_redirects=True) as client:
            print(f"[EPG] Fetching {DISPATCHARR_URL}/xmltv.php ...")
            resp = await client.get(
                f"{DISPATCHARR_URL}/xmltv.php",
                params={"username": session["username"], "password": session["password"]}
            )
            if resp.status_code == 200 and resp.content:
                def _parse_xmltv_bytes(raw_xml: bytes) -> dict:
                    out_epg = {}
                    root = ET.fromstring(raw_xml)
                    chan_display_map = {}
                    for elem in root:
                        if strip_ns(elem.tag) == "channel":
                            cid = (elem.attrib.get("id") or "").strip()
                            for sub in elem:
                                if strip_ns(sub.tag) == "display-name" and sub.text:
                                    chan_display_map[sub.text.strip().lower()] = cid
                    for idx, elem in enumerate(root):
                        if strip_ns(elem.tag) != "programme":
                            continue
                        epg_chan = (elem.attrib.get("channel") or "").strip()
                        if not epg_chan:
                            continue
                        parsed = parse_xmltv_program(elem, idx)
                        out_epg.setdefault(epg_chan, []).append(parsed)
                        if epg_chan.lower() != epg_chan:
                            out_epg.setdefault(epg_chan.lower(), []).append(parsed)
                    for disp_name, cid in chan_display_map.items():
                        if cid in out_epg and disp_name not in out_epg:
                            out_epg[disp_name] = out_epg[cid]
                    return out_epg
                by_epg = await asyncio.to_thread(_parse_xmltv_bytes, resp.content)

                EPG_CACHE["raw_error"] = None
                EPG_CACHE["sample_xml_channels"] = list(by_epg.keys())[:10]
    except Exception as e:
        EPG_CACHE["raw_error"] = f"{type(e).__name__}: {e}"

    if by_epg:
        EPG_CACHE["ts"] = now_ts
        EPG_CACHE["by_epg_id"] = by_epg
        _save_epg_disk_gz(by_epg, now_ts)
        try:
            if not os.path.exists(_RAM_SNAP_FILE):
                _save_ram_snapshot_sync()
        except Exception:
            pass
    return by_epg

async def _refresh_channels_bg(session: dict):
    uname = session["username"]
    if uname in _CHAN_REFRESHING:
        return
    _CHAN_REFRESHING.add(uname)
    try:
        await _build_dispatcharr_channels(session)
    finally:
        _CHAN_REFRESHING.discard(uname)

async def fetch_dispatcharr_channels(session: dict):
    uname = session["username"]
    now_ts = time.time()
    cached = CHANNEL_CACHE.get(uname)
    if cached and cached.get("items"):
        if (now_ts - cached.get("ts", 0)) > 1800:
            asyncio.create_task(_refresh_channels_bg(session))
        return cached["items"], cached.get("epg_map") or {}, cached.get("prog_by_id") or {}
    async with _CHAN_LOCK:
        cached = CHANNEL_CACHE.get(uname)
        if cached and cached.get("items"):
            return cached["items"], cached.get("epg_map") or {}, cached.get("prog_by_id") or {}
        return await _build_dispatcharr_channels(session)

async def _build_dispatcharr_channels(session: dict):
    uname = session["username"]
    now_ts = time.time()

    async with httpx.AsyncClient(timeout=30.0) as client:
        cat_r = await client.get(
            f"{DISPATCHARR_URL}/player_api.php",
            params={"username": uname, "password": session["password"], "action": "get_live_categories"}
        )
        live_cats = cat_r.json() if cat_r.status_code == 200 and isinstance(cat_r.json(), list) else []
        live_cat_map = {str(c.get("category_id")): c.get("category_name", "General") for c in live_cats}

        resp = await client.get(
            f"{DISPATCHARR_URL}/player_api.php",
            params={"username": uname, "password": session["password"], "action": "get_live_streams"}
        )
        streams = resp.json() if resp.status_code == 200 else []

        real_num_map = {}
        api_key = os.getenv("DISPATCHARR_API_KEY", "").strip()
        if api_key:
            try:
                nr = await client.get(f"{DISPATCHARR_URL}/api/channels/channels/", headers={"X-API-Key": api_key})
                if nr.status_code == 200:
                    ndata = nr.json()
                    if isinstance(ndata, dict):
                        ndata = ndata.get("results", [])
                    for ch in ndata:
                        cn = ch.get("channel_number")
                        if cn is not None:
                            try:
                                real_num_map[str(ch["id"])] = f"{float(cn):g}"
                            except Exception:
                                real_num_map[str(ch["id"])] = str(cn)
            except Exception:
                pass

    epg_data = await fetch_xmltv_epg(session)
    now_iso = datetime.now(timezone.utc).isoformat()
    fallback_start = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0).isoformat()
    fallback_end = (datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0) + timedelta(hours=3)).isoformat()

    items = []
    epg_map = {}
    prog_by_id = {}

    for s in streams:
        stream_id = s.get("stream_id")
        chan_id = f"live_{stream_id}"
        chan_name = s.get("name", "Unknown Channel")
        epg_channel_id = str(s.get("epg_channel_id") or "").strip()
        logo = s.get("stream_icon") or ""

        raw_progs = (
            epg_data.get(epg_channel_id)
            or epg_data.get(epg_channel_id.lower())
            or epg_data.get(str(stream_id))
            or epg_data.get(chan_name.lower())
            or []
        )

        chan_programs = []
        current_prog = None

        _local_tz = ZoneInfo(os.getenv("TZ") or "America/Chicago")
        _ch_is_4k = bool(re.search(r"\b(4K|UHD|2160p)\b", chan_name, re.I))
        _ch_is_hd = _ch_is_4k or bool(re.search(r"\b(1080p|FHD|720p|HD)\b", chan_name, re.I))
        for p in raw_progs:
            pid = f"prog_{stream_id}_{p['idx']}"
            try:
                _dt_s = datetime.fromisoformat(p["start"].replace("Z", "+00:00")).astimezone(_local_tz)
                _start_lbl = _dt_s.strftime("%I:%M %p").lstrip("0")
            except Exception:
                _start_lbl = ""
            _badges = []
            if p.get("is_live"):
                _badges.append("[LIVE]")
            elif p.get("is_new") or p.get("is_premiere"):
                _badges.append("[NEW]")
            elif p.get("is_repeat"):
                _badges.append("[REPEAT]")
            _p_is_hd = _ch_is_hd or bool(re.search(r"\b(4K|UHD|1080p|FHD|720p|HD)\b", f"{p.get('title','')} {p.get('overview','')}", re.I))
            if _ch_is_4k:
                _badges.append("[4K]")
            elif _p_is_hd:
                _badges.append("[HD]")
            _badge_str = " ".join(_badges)
            _disp_name = f"{p['title']} {_badge_str}".strip()
            p_obj = {
                "Name": _disp_name,
                "_RawTitle": p["title"],
                "_StartLabel": _start_lbl,
                "_BadgeStr": _badge_str,
                "EpisodeTitle": p["episode_title"] or None,
                "IsHD": _p_is_hd,
                "Overview": p["overview"],
                "ServerId": SERVER_ID,
                "Id": pid,
                "Type": "Program",
                "ChannelId": chan_id,
                "ChannelName": chan_name,
                "StartDate": p["start"],
                "EndDate": p["end"],
                "IsLive": p["is_live"],
                "IsNew": p["is_new"],
                "IsPremiere": p["is_premiere"],
                "IsRepeat": p["is_repeat"],
                "IsSports": p["is_sports"],
                "IsNews": p["is_news"],
                "IsMovie": p["is_movie"],
                "IsKids": p["is_kids"],
                "IsSeries": p["is_series"],
                "Genres": p["categories"],
                "ParentIndexNumber": p["parent_index"],
                "IndexNumber": p["index_number"],
                "PremiereDate": p["premiere_date"]
            }
            if p["icon_url"]:
                p_obj["ImageTags"] = {"Primary": "prog"}
                p_obj["_IconUrl"] = p["icon_url"]

            chan_programs.append(p_obj)
            prog_by_id[pid] = p_obj
            if p["start"] <= now_iso <= p["end"]:
                current_prog = p_obj

        if not chan_programs:
            pid = f"prog_{stream_id}_now"
            fallback_prog = {
                "Name": chan_name,
                "Overview": "",
                "ServerId": SERVER_ID,
                "Id": pid,
                "Type": "Program",
                "ChannelId": chan_id,
                "ChannelName": chan_name,
                "StartDate": fallback_start,
                "EndDate": fallback_end,
                "IsLive": False,
                "IsNew": False,
                "IsPremiere": False,
                "IsRepeat": False,
                "IsSports": False,
                "IsNews": False,
                "IsMovie": False,
                "IsKids": False,
                "IsSeries": False
            }
            chan_programs.append(fallback_prog)
            prog_by_id[pid] = fallback_prog
            current_prog = fallback_prog
        elif not current_prog:
            current_prog = chan_programs[0]

        epg_map[chan_id] = chan_programs

        item = {
            "Name": chan_name,
            "ServerId": SERVER_ID,
            "Id": chan_id,
            "Type": "TvChannel",
            "ChannelNumber": real_num_map.get(str(stream_id), str(s.get("num", ""))),
            "MediaType": "Video",
            "IsFolder": False,
            "CurrentProgram": current_prog
        }
        if logo:
            item["ImageTags"] = {"Primary": "logo"}
            item["_LogoUrl"] = logo
        cid_str = str(s.get("category_id") or "")
        item["_CategoryId"] = cid_str
        item["_CategoryName"] = live_cat_map.get(cid_str, "General")
        items.append(item)

    CHANNEL_CACHE[uname] = {"ts": now_ts, "items": items, "epg_map": epg_map, "prog_by_id": prog_by_id, "has_epg": bool(epg_data)}
    app.state.cg_resp_cache = {}
    app.state.livetv_resp_cache = {}
    app.state.chan_list_dict = None
    try:
        _save_ram_snapshot_sync()
    except Exception:
        pass
    asyncio.create_task(prewarm_channel_logos(items))
    return items, epg_map, prog_by_id

async def fetch_dispatcharr_vod(session: dict):
    async with _VOD_LOCK:
        uname = session["username"]
        now_ts = time.time()
        cached = VOD_CACHE.get(uname)
        if cached and (now_ts - cached["ts"]) < CACHE_TTL:
            return cached["items"], cached["by_id"]

        # Hydrate from SQLite disk cache immediately if available (0ms startup after reload)
        conn = db.get_conn()
        rows = conn.execute("SELECT data_json FROM items WHERE user_id=? AND type='Movie'", (session["user_id"],)).fetchall()
        conn.close()
        if rows and "_CategoryId" in rows[0]["data_json"]:
            items = [json.loads(r["data_json"]) for r in rows]
            by_id = {x["Id"]: x for x in items}
            cats_seen = {}
            for x in items:
                cid = x.get("_CategoryId", "")
                cname = next(iter(x.get("Genres") or ()), "Uncategorized")
                if cid and cid not in cats_seen:
                    cats_seen[cid] = {"category_id": cid, "category_name": cname}
            VOD_CACHE[uname] = {"ts": now_ts, "items": items, "by_id": by_id, "cats": list(cats_seen.values())}
            print(f"[SQLITE->RAM] Hydrated {len(items)} movies instantly from disk")
            return items, by_id

        async with httpx.AsyncClient(timeout=30.0) as client:
            cat_resp = await client.get(
                f"{DISPATCHARR_URL}/player_api.php",
                params={"username": uname, "password": session["password"], "action": "get_vod_categories"}
            )
            raw_cats = cat_resp.json() if cat_resp.status_code == 200 and isinstance(cat_resp.json(), list) else []
            cat_map = {str(c.get("category_id")): c.get("category_name", "Uncategorized") for c in raw_cats}

            resp = await client.get(
                f"{DISPATCHARR_URL}/player_api.php",
                params={"username": uname, "password": session["password"], "action": "get_vod_streams"}
            )
            raw_vod = resp.json() if resp.status_code == 200 and isinstance(resp.json(), list) else []

        items = []
        by_id = {}
        for v in raw_vod:
            vid = v.get("stream_id")
            item_id = f"vod_{vid}"
            title = v.get("name") or v.get("title") or f"Movie {vid}"
            ext = v.get("container_extension") or "mp4"
            poster = v.get("stream_icon") or v.get("cover") or ""
            rating = v.get("rating")
            try:
                comm_rating = float(rating) if rating else None
            except Exception:
                comm_rating = None

            year = None
            ym = re.search(r"\((\d{4})\)", title)
            if ym:
                year = int(ym.group(1))
            elif v.get("year"):
                try:
                    year = int(str(v.get("year"))[:4])
                except Exception:
                    pass

            added_ts = v.get("added")
            try:
                date_created = datetime.fromtimestamp(int(added_ts), tz=timezone.utc).isoformat() if added_ts else datetime.now(timezone.utc).isoformat()
            except Exception:
                date_created = datetime.now(timezone.utc).isoformat()

            item = {
                "Name": title,
                "ServerId": SERVER_ID,
                "Id": item_id,
                "Type": "Movie",
                "MediaType": "Video",
                "IsFolder": False,
                "Overview": v.get("plot") or "",
                "ProductionYear": year,
                "CommunityRating": comm_rating,
                "DateCreated": date_created,
                "PremiereDate": f"{year}-01-01T00:00:00Z" if year else date_created,
                "RunTimeTicks": 7200 * 10_000_000,
                "Genres": [cat_map[str(v.get("category_id"))]] if str(v.get("category_id")) in cat_map else [],
                "_CategoryId": str(v.get("category_id") or ""),
                "_ContainerExt": ext
            }
            if poster:
                item["ImageTags"] = {"Primary": "poster"}
                item["_LogoUrl"] = poster

            items.append(item)
            by_id[item_id] = item

        print(f"[VOD] Loaded {len(items)} movies from Dispatcharr")
        VOD_CACHE[uname] = {"ts": now_ts, "items": items, "by_id": by_id, "cats": raw_cats}
        return items, by_id

async def fetch_dispatcharr_series(session: dict):
    async with _SER_LOCK:
        uname = session["username"]
        now_ts = time.time()
        cached = SERIES_CACHE.get(uname)
        if cached and (now_ts - cached["ts"]) < CACHE_TTL:
            return cached["items"], cached["by_id"]

        conn = db.get_conn()
        rows = conn.execute("SELECT data_json FROM items WHERE user_id=? AND type='Series'", (session["user_id"],)).fetchall()
        conn.close()
        if rows and "_CategoryId" in rows[0]["data_json"]:
            items = [json.loads(r["data_json"]) for r in rows]
            by_id = {x["Id"]: x for x in items}
            cats_seen = {}
            for x in items:
                cid = x.get("_CategoryId", "")
                cname = next(iter(x.get("Genres") or ()), "Uncategorized")
                if cid and cid not in cats_seen:
                    cats_seen[cid] = {"category_id": cid, "category_name": cname}
            SERIES_CACHE[uname] = {"ts": now_ts, "items": items, "by_id": by_id, "cats": list(cats_seen.values())}
            print(f"[SQLITE->RAM] Hydrated {len(items)} series instantly from disk")
            return items, by_id

        async with httpx.AsyncClient(timeout=30.0) as client:
            cat_resp = await client.get(
                f"{DISPATCHARR_URL}/player_api.php",
                params={"username": uname, "password": session["password"], "action": "get_series_categories"}
            )
            raw_cats = cat_resp.json() if cat_resp.status_code == 200 and isinstance(cat_resp.json(), list) else []
            cat_map = {str(c.get("category_id")): c.get("category_name", "Uncategorized") for c in raw_cats}

            resp = await client.get(
                f"{DISPATCHARR_URL}/player_api.php",
                params={"username": uname, "password": session["password"], "action": "get_series"}
            )
            raw_series = resp.json() if resp.status_code == 200 and isinstance(resp.json(), list) else []

        items = []
        by_id = {}
        for s in raw_series:
            sid = s.get("series_id")
            item_id = f"series_{sid}"
            title = s.get("name") or s.get("title") or f"Series {sid}"
            poster = s.get("cover") or ""
            rating = s.get("rating")
            try:
                comm_rating = float(rating) if rating else None
            except Exception:
                comm_rating = None

            year = None
            rel = str(s.get("releaseDate") or s.get("year") or "")
            if len(rel) >= 4 and rel[:4].isdigit():
                year = int(rel[:4])

            genres = [g.strip() for g in str(s.get("genre") or "").split(",") if g.strip()]
            cid_str = str(s.get("category_id") or "")
            if cid_str in cat_map and cat_map[cid_str] not in genres:
                genres.insert(0, cat_map[cid_str])
            mod_ts = s.get("last_modified")
            try:
                date_created = datetime.fromtimestamp(int(mod_ts), tz=timezone.utc).isoformat() if mod_ts else datetime.now(timezone.utc).isoformat()
            except Exception:
                date_created = datetime.now(timezone.utc).isoformat()

            item = {
                "Name": title,
                "ServerId": SERVER_ID,
                "Id": item_id,
                "Type": "Series",
                "IsFolder": True,
                "Overview": s.get("plot") or "",
                "ProductionYear": year,
                "CommunityRating": comm_rating,
                "DateCreated": date_created,
                "PremiereDate": f"{year}-01-01T00:00:00Z" if year else date_created,
                "Genres": genres,
                "_CategoryId": cid_str,
                "Status": "Continuing"
            }
            if poster:
                item["ImageTags"] = {"Primary": "poster"}
                item["_LogoUrl"] = poster

            items.append(item)
            by_id[item_id] = item

        print(f"[SERIES] Loaded {len(items)} TV series from Dispatcharr")
        SERIES_CACHE[uname] = {"ts": now_ts, "items": items, "by_id": by_id, "cats": raw_cats}
        return items, by_id

_SERIES_LOCKS = {}

def _build_version_label(s_title: str, e_title: str, ext: str) -> str:
    combined = f"{s_title or ''} {e_title or ''}"
    tags = []
    for m in re.finditer(r"\b(2160p|4K|UHD|1080p|FHD|720p|HD|SD|HDR10\+?|HDR|DV|DOLBY VISION|HEVC|H265|X265|H264|X264|MULTI|SUB)\b", combined, re.I):
        t = m.group(1).upper()
        if t not in tags:
            tags.append(t)
    ext_u = (ext or "MP4").upper()
    if ext_u not in tags:
        tags.append(ext_u)
    base = (s_title or "Version").strip()
    return f"{base} [{' • '.join(tags)}]"

def _hydrate_series_sqlite_sync(series_id_num: str):
    s_item_id = f"series_{series_id_num}"
    with db.get_conn() as conn:
        rows = conn.execute("SELECT data_json FROM items WHERE type='Episode' AND data_json LIKE ?", (f'%"SeriesId": "{s_item_id}"%',)).fetchall()
    if not rows:
        return None
    seen_ep = {}
    for r in rows:
        ep = json.loads(r[0])
        if ep.get("SeriesId") == s_item_id and ep.get("Id"):
            seen_ep[ep["Id"]] = ep
    if not seen_ep:
        return None
    episodes = sorted(seen_ep.values(), key=lambda x: (int(x.get("ParentIndexNumber") or 1), int(x.get("IndexNumber") or 1)))
    seasons_map = {}
    by_id = {}
    for ep in episodes:
        by_id[ep["Id"]] = ep
        for alt in (ep.get("_AltSources") or []):
            if alt.get("id"):
                by_id[alt["id"]] = ep
        sn = int(ep.get("ParentIndexNumber") or 1)
        sid = ep.get("SeasonId") or f"season_{series_id_num}_{sn}"
        if sid not in seasons_map:
            sobj = {
                "Name": ep.get("SeasonName") or f"Season {sn}",
                "ServerId": SERVER_ID, "Id": sid, "Type": "Season", "IsFolder": True,
                "IndexNumber": sn, "SeriesId": s_item_id, "SeriesName": ep.get("SeriesName", ""),
                "ParentBackdropItemId": s_item_id, "ParentBackdropImageTags": ["tmdb"]
            }
            if ep.get("_LogoUrl"):
                sobj["ImageTags"] = {"Primary": "poster"}
                sobj["_LogoUrl"] = ep["_LogoUrl"]
            seasons_map[sid] = sobj
            by_id[sid] = sobj
    seasons = sorted(seasons_map.values(), key=lambda x: x["IndexNumber"])
    return seasons, episodes, by_id

async def fetch_series_detail(session: dict, series_id_num: str):
    cache_key = f"{session['username']}_{series_id_num}"
    now_ts = time.time()
    cached = SERIES_INFO_CACHE.get(cache_key)
    if cached and (now_ts - cached["ts"]) < CACHE_TTL:
        return cached["seasons"], cached["episodes"], cached["by_id"]
    lock = _SERIES_LOCKS.setdefault(cache_key, asyncio.Lock())
    async with lock:
        cached = SERIES_INFO_CACHE.get(cache_key)
        if cached and (time.time() - cached["ts"]) < CACHE_TTL:
            return cached["seasons"], cached["episodes"], cached["by_id"]
        hyd = await asyncio.to_thread(_hydrate_series_sqlite_sync, series_id_num)
        if hyd:
            SERIES_INFO_CACHE[cache_key] = {"ts": time.time(), "seasons": hyd[0], "episodes": hyd[1], "by_id": hyd[2]}
            asyncio.create_task(_fetch_series_detail_locked(session, series_id_num, cache_key))
            return hyd
        return await _fetch_series_detail_locked(session, series_id_num, cache_key)

async def _fetch_series_detail_locked(session: dict, series_id_num: str, cache_key: str):
    now_ts = time.time()

    async with httpx.AsyncClient(timeout=30.0) as client:
        resp = await client.get(
            f"{DISPATCHARR_URL}/player_api.php",
            params={
                "username": session["username"],
                "password": session["password"],
                "action": "get_series_info",
                "series_id": series_id_num
            }
        )
        data = resp.json() if resp.status_code == 200 and isinstance(resp.json(), dict) else {}

    # If Dispatcharr returned 404 or empty data, auto-resolve to live duplicate show by name
    if (resp.status_code == 404 or not data.get("episodes")) and series_id_num:
        try:
            s_title = None
            with db.get_conn() as conn:
                r_st = conn.execute("SELECT name FROM items WHERE id=?", (f"series_{series_id_num}",)).fetchone()
                if r_st: s_title = r_st[0]
                if not s_title:
                    r_st2 = conn.execute("SELECT json_extract(data_json, '$.SeriesName') FROM items WHERE type='Episode' AND json_extract(data_json, '$.SeriesId')=? LIMIT 1", (f"series_{series_id_num}",)).fetchone()
                    if r_st2: s_title = r_st2[0]
            if s_title:
                norm_target = _norm_title_str(s_title)
                _, smap = await fetch_dispatcharr_series(session)
                live_match = next((s for s in smap.values() if _norm_title_str(s.get("Name", "")) == norm_target and s["Id"] != f"series_{series_id_num}"), None)
                if live_match:
                    live_num = live_match["Id"].replace("series_", "")
                    return await _fetch_series_detail_locked(session, live_num, cache_key)
        except Exception:
            pass

    info = data.get("info") or {}
    series_name = info.get("name") or f"Series {series_id_num}"
    series_cover = info.get("cover") or ""
    series_item_id = f"series_{series_id_num}"

    # Resolve TMDB ID for this series if available so missing episode metadata can be filled
    tmdb_tv_id = None
    try:
        with db.get_conn() as conn:
            r_sr = conn.execute("SELECT data_json FROM items WHERE id=? LIMIT 1", (series_item_id,)).fetchone()
        if r_sr:
            dj_sr = json.loads(r_sr[0])
            tmdb_tv_id = (dj_sr.get("ProviderIds") or {}).get("Tmdb")
        if not tmdb_tv_id and _get_tmdb_key():
            yr_sn = dj_sr.get("ProductionYear") if r_sr else None
            first_s = await _tmdb_best_match("tv", series_name, yr_sn)
            if first_s:
                tmdb_tv_id = str(first_s.get("id") or "")
                s_bp = first_s.get("backdrop_path") or ""
                if s_bp and r_sr:
                    dj_sr = json.loads(r_sr[0])
                    if not dj_sr.get("_TmdbBackdropUrl"):
                        dj_sr["_TmdbBackdropUrl"] = "https://" + "image." + "tmdb.org" + f"/t/p/w1280{s_bp}"
                        dj_sr["BackdropImageTags"] = ["tmdb"]
                        dj_sr.setdefault("ProviderIds", {})["Tmdb"] = tmdb_tv_id
                        with db.get_conn() as conn:
                            conn.execute("UPDATE items SET data_json=? WHERE id=?", (json.dumps(dj_sr), series_item_id))
    except Exception:
        pass

    episodes_map = data.get("episodes") or {}
    seasons = []
    episodes = []
    by_id = {}

    sorted_seasons = [
        (int(sk) if str(sk).isdigit() else 1, elist)
        for sk, elist in sorted(episodes_map.items(), key=lambda x: int(x[0]) if str(x[0]).isdigit() else 999)
        if isinstance(elist, list)
    ]
    tmdb_season_map = {}
    if tmdb_tv_id and _get_tmdb_key() and sorted_seasons:
        s_nums = [sn for sn, _ in sorted_seasons]
        s_res_list = await asyncio.gather(*[_tmdb_get(f"tv/{tmdb_tv_id}/season/{sn}") for sn in s_nums], return_exceptions=True)
        for sn, sd in zip(s_nums, s_res_list):
            if isinstance(sd, dict):
                tmdb_season_map[sn] = {int(te["episode_number"]): te for te in (sd.get("episodes") or []) if te.get("episode_number") is not None}

    for s_num, ep_list in sorted_seasons:
        season_id = f"season_{series_id_num}_{s_num}"
        season_obj = {
            "Name": f"Season {s_num}",
            "ServerId": SERVER_ID,
            "Id": season_id,
            "Type": "Season",
            "IsFolder": True,
            "IndexNumber": s_num,
            "SeriesId": series_item_id,
            "SeriesName": series_name
        }
        if series_cover:
            season_obj["ImageTags"] = {"Primary": "poster"}
            season_obj["SeriesPrimaryImageTag"] = "poster"
            season_obj["_LogoUrl"] = series_cover
        season_obj["ParentBackdropItemId"] = series_item_id
        season_obj["ParentBackdropImageTags"] = ["tmdb"]
        seasons.append(season_obj)
        by_id[season_id] = season_obj

        tmdb_eps = tmdb_season_map.get(s_num) or {}

        img_base = "https://" + "image." + "tmdb.org" + "/t/p/w780"

        for ep in ep_list:
            eid = ep.get("id")
            ep_item_id = f"ep_{eid}"
            ep_num = int(ep.get("episode_num") or 1)
            ep_info = ep.get("info") or {}
            te = tmdb_eps.get(ep_num) or {}

            raw_title = (ep.get("title") or ep_info.get("name") or "").strip()
            cleaned_raw = re.sub(r"^.*?\bS\d{1,2}E\d{1,3}\b\s*[-:|]?\s*", "", raw_title, flags=re.I).strip()
            if te.get("name"):
                ep_title = te["name"].strip()
            else:
                ep_title = cleaned_raw or raw_title or f"Episode {ep_num}"

            ext = ep.get("container_extension") or "mp4"
            overview = (ep_info.get("plot") or ep_info.get("overview") or ep.get("plot") or te.get("overview") or "").strip()
            air_date = (te.get("air_date") or ep_info.get("releasedate") or ep_info.get("air_date") or ep.get("releasedate") or "").strip()

            disp_thumb = ep_info.get("movie_image") or ep_info.get("cover") or ep.get("cover") or ""
            tmdb_still = f"{img_base}{te['still_path']}" if te.get("still_path") else ""
            thumb = tmdb_still or disp_thumb or series_cover

            dur_secs = ep_info.get("duration_secs") or (int(te["runtime"]) * 60 if te.get("runtime") else 2700)
            rating = ep_info.get("rating") or te.get("vote_average")

            ep_obj = {
                "Name": ep_title,
                "ServerId": SERVER_ID,
                "Id": ep_item_id,
                "Type": "Episode",
                "MediaType": "Video",
                "IsFolder": False,
                "Overview": overview,
                "SeriesId": series_item_id,
                "SeriesName": series_name,
                "SeasonId": season_id,
                "SeasonName": f"Season {s_num}",
                "ParentIndexNumber": s_num,
                "IndexNumber": ep_num,
                "RunTimeTicks": int(dur_secs) * 10_000_000,
                "_ContainerExt": ext
            }
            if air_date:
                iso_d = ""
                m_ymd = re.search(r"(\d{4})[-/](\d{1,2})[-/](\d{1,2})", air_date)
                m_mdy = re.search(r"(\d{1,2})[-/](\d{1,2})[-/](\d{4})", air_date)
                if m_ymd:
                    iso_d = f"{int(m_ymd.group(1)):04d}-{int(m_ymd.group(2)):02d}-{int(m_ymd.group(3)):02d}"
                elif m_mdy:
                    iso_d = f"{int(m_mdy.group(3)):04d}-{int(m_mdy.group(1)):02d}-{int(m_mdy.group(2)):02d}"
                if iso_d:
                    ep_obj["PremiereDate"] = f"{iso_d}T00:00:00.0000000Z"
                    ep_obj["ProductionYear"] = int(iso_d[:4])
                    try:
                        pretty_d = datetime.strptime(iso_d, "%Y-%m-%d").strftime("%b %d, %Y")
                        ep_obj["Overview"] = f"Aired: {pretty_d} • {overview}" if overview else f"Aired: {pretty_d}"
                    except Exception:
                        pass
            if rating:
                try:
                    ep_obj["CommunityRating"] = round(float(rating), 1)
                except Exception:
                    pass
            if thumb:
                ep_obj["ImageTags"] = {"Primary": "thumb"}
                ep_obj["_LogoUrl"] = thumb
            if series_cover:
                ep_obj["SeriesPrimaryImageTag"] = "poster"
            ep_obj["ParentBackdropItemId"] = series_item_id
            ep_obj["ParentBackdropImageTags"] = ["tmdb"]

            ver_label = _build_version_label(series_name, raw_title or str(ep.get("title") or ""), ext)
            src_entry = {"id": ep_item_id, "eid": str(eid), "ext": ext, "label": ver_label}
            existing_ep = next((x for x in episodes if x["ParentIndexNumber"] == s_num and x["IndexNumber"] == ep_num), None)
            if existing_ep:
                existing_ep.setdefault("_AltSources", [{"id": existing_ep["Id"], "eid": existing_ep["Id"].replace("ep_", ""), "ext": existing_ep.get("_ContainerExt", "mp4"), "label": existing_ep.get("_VerLabel", "Version 1")}])
                if not any(a["id"] == ep_item_id for a in existing_ep["_AltSources"]):
                    existing_ep["_AltSources"].append(src_entry)
                by_id[existing_ep["Id"]] = existing_ep
                by_id[ep_item_id] = existing_ep
            else:
                ep_obj["_VerLabel"] = ver_label
                ep_obj["_AltSources"] = [src_entry]
                episodes.append(ep_obj)
                by_id[ep_item_id] = ep_obj

    try:
        norm_sn = _norm_title_str(series_name)
        ym_cur = re.search(r"\((19\d{2}|20\d{2})\)", series_name or "")
        cur_yr = int(ym_cur.group(1)) if ym_cur else None
        if norm_sn:
            with db.get_conn() as conn:
                sib_rows = conn.execute("SELECT id, name, year FROM items WHERE type='Series' AND id != ?", (series_item_id,)).fetchall()
                if not cur_yr:
                    r_cy = conn.execute("SELECT year FROM items WHERE id=? LIMIT 1", (series_item_id,)).fetchone()
                    if r_cy and r_cy[0]:
                        cur_yr = int(r_cy[0])
            from difflib import SequenceMatcher as _SM
            sib_cands = []
            for r in sib_rows:
                r_norm = _norm_title_str(r[1] or "")
                if not r_norm:
                    continue
                sim = 1.0 if r_norm == norm_sn else _SM(None, norm_sn, r_norm).ratio()
                if sim < 0.86:
                    continue
                s_yr = int(r[2]) if r[2] else None
                if not s_yr:
                    ym_s = re.search(r"\((19\d{2}|20\d{2})\)", r[1] or "")
                    if ym_s:
                        s_yr = int(ym_s.group(1))
                if cur_yr and s_yr and abs(cur_yr - s_yr) > 1:
                    continue
                nm_u = (r[1] or "").upper()
                is_en = ("[EN]" in nm_u or "EN -" in nm_u or "US -" in nm_u or not re.match(r"^\s*[A-Z]{2,3}\s*[-:|/]", nm_u))
                sib_cands.append((0 if is_en else 1, -sim, r[0]))
            sib_cands.sort()
            sib_ids = [x[2] for x in sib_cands[:8]]
            async with httpx.AsyncClient(timeout=20.0) as cl:
                sib_resps = await asyncio.gather(*[
                    cl.get(f"{DISPATCHARR_URL}/player_api.php", params={"username": session["username"], "password": session["password"], "action": "get_series_info", "series_id": sx.replace("series_", "")})
                    for sx in sib_ids
                ], return_exceptions=True)
            for sib_id, sr in zip(sib_ids, sib_resps):
                if isinstance(sr, Exception) or sr.status_code != 200:
                    continue
                sdata = sr.json() if isinstance(sr.json(), dict) else {}
                if True:
                    sib_name = (sdata.get("info") or {}).get("name") or sib_id
                    for sk, elist in (sdata.get("episodes") or {}).items():
                        if not isinstance(elist, list):
                            continue
                        sn_i = int(sk) if str(sk).isdigit() else 1
                        for sep in elist:
                            seid = str(sep.get("id") or "")
                            sep_num = int(sep.get("episode_num") or 1)
                            sext = sep.get("container_extension") or "mp4"
                            target_ep = next((x for x in episodes if x["ParentIndexNumber"] == sn_i and x["IndexNumber"] == sep_num), None)
                            if target_ep and seid:
                                target_ep.setdefault("_AltSources", [{"id": target_ep["Id"], "eid": target_ep["Id"].replace("ep_", ""), "ext": target_ep.get("_ContainerExt", "mp4"), "label": _build_version_label(series_name, target_ep.get("Name", ""), target_ep.get("_ContainerExt", "mp4"))}])
                                alt_id = f"ep_{seid}"
                                if not any(a["id"] == alt_id for a in target_ep["_AltSources"]):
                                    sib_lbl = _build_version_label(sib_name, str(sep.get("title") or ""), sext)
                                    target_ep["_AltSources"].append({"id": alt_id, "eid": seid, "ext": sext, "label": sib_lbl})
                                by_id[target_ep["Id"]] = target_ep
                                by_id[alt_id] = target_ep
    except Exception:
        pass
    if episodes:
        def _batch_upsert_eps(uid_b, ep_list_b):
            with db.get_conn() as conn:
                conn.executemany(
                    "INSERT OR REPLACE INTO items (user_id, id, type, name, year, premiere_date, date_created, data_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    [(uid_b, e["Id"], e.get("Type", "Episode"), e.get("Name", ""), e.get("ProductionYear"), e.get("PremiereDate"), e.get("DateCreated"), json.dumps(e)) for e in ep_list_b]
                )
        await asyncio.to_thread(_batch_upsert_eps, session["user_id"], episodes)
        app.state.eps_by_ser_mem = None
    SERIES_INFO_CACHE[cache_key] = {"ts": now_ts, "seasons": seasons, "episodes": episodes, "by_id": by_id}
    try:
        asyncio.create_task(prewarm_channel_logos(seasons + episodes[:40]))
    except Exception:
        pass
    return seasons, episodes, by_id

def _apply_episode_unplayed_badges(user_id: str, ep_list: list) -> list:
    for it in ep_list:
        if it.get("Type") == "Episode" and it.get("SeriesId"):
            try:
                unp = _get_series_unplayed_count(user_id, it["SeriesId"])
                if unp > 0:
                    it.setdefault("UserData", {})["UnplayedItemCount"] = unp
                    if it.get("SeriesPrimaryImageTag"):
                        it["SeriesPrimaryImageTag"] = f"unp_{unp}"
                    if isinstance(it.get("ImageTags"), dict) and "Primary" in it["ImageTags"]:
                        it["ImageTags"] = dict(it["ImageTags"])
                        it["ImageTags"]["Primary"] = f"unp_{unp}"
            except Exception:
                pass
    return ep_list

_UNPLAYED_MEM_CACHE = {"ts": 0.0, "ep_ids_by_ser": {}, "ser_by_ep": {}, "played_by_user": {}}

def _get_series_counts(user_id: str, series_id: str) -> tuple[int, int]:
    if not user_id or not series_id:
        return (0, 0)
    try:
        now_t = time.time()
        if now_t - _UNPLAYED_MEM_CACHE["ts"] > 120 or not _UNPLAYED_MEM_CACHE["ep_ids_by_ser"]:
            ep_map, s_by_e = {}, {}
            with db.get_conn() as conn:
                for r in conn.execute("SELECT id, data_json FROM items WHERE type='Episode'"):
                    eid = r[0]
                    dj = r[1] or ""
                    idx = dj.find('"SeriesId"')
                    if idx != -1:
                        q1 = dj.find('"', idx + 10)
                        q2 = dj.find('"', q1 + 1) if q1 != -1 else -1
                        if q1 != -1 and q2 != -1:
                            sid_v = dj[q1 + 1:q2]
                            ep_map.setdefault(sid_v, set()).add(eid)
                            s_by_e[eid] = sid_v
            _UNPLAYED_MEM_CACHE["ep_ids_by_ser"] = ep_map
            _UNPLAYED_MEM_CACHE["ser_by_ep"] = s_by_e
            _UNPLAYED_MEM_CACHE["played_by_user"] = {}
            _UNPLAYED_MEM_CACHE["ts"] = now_t
        ep_set = _UNPLAYED_MEM_CACHE["ep_ids_by_ser"].get(series_id)
        if not ep_set:
            return (0, 0)
        p_cache = _UNPLAYED_MEM_CACHE["played_by_user"]
        if user_id not in p_cache or now_t - p_cache[user_id][0] > 15:
            with db.get_conn() as conn:
                pl_ids = {r[0] for r in conn.execute("SELECT item_id FROM watch_state WHERE user_id=? AND played=1", (user_id,))}
            p_cache[user_id] = (now_t, pl_ids)
        else:
            pl_ids = p_cache[user_id][1]
        return (max(0, len(ep_set - pl_ids)), len(ep_set))
    except Exception:
        return 0

def _get_series_unplayed_count(user_id: str, series_id: str) -> int:
    res = _get_series_counts(user_id, series_id)
    return res[0] if isinstance(res, tuple) else (res or 0)

def attach_user_data(user_id: str, item: dict) -> dict:
    copy_item = dict(item)
    iid = item.get("Id", "")
    ud = dict(get_user_item_state(user_id, iid))
    st = db.get_watch_state(user_id, iid)
    if st:
        if st.get("played"):
            ud["Played"] = True
            ud["PlaybackPositionTicks"] = 0
            ud["PlayCount"] = max(ud.get("PlayCount", 0), 1)
        elif not ud.get("Played") and st.get("ticks", 0) > 0:
            if not ud.get("PlaybackPositionTicks"):
                ud["PlaybackPositionTicks"] = st.get("ticks", 0)
    if ud.get("Played"):
        ud["PlaybackPositionTicks"] = 0
        ud["PlayCount"] = max(ud.get("PlayCount", 0), 1)

    if not ud.get("Played") and not ud.get("PlaybackPositionTicks") and item.get("_AltSources"):
        for _alt in item["_AltSources"]:
            _aid = _alt.get("id")
            if not _aid or _aid == iid:
                continue
            _ast = get_user_item_state(user_id, _aid)
            _adb = db.get_watch_state(user_id, _aid)
            if _ast.get("Played") or (_adb and _adb.get("played")):
                ud["Played"] = True
                ud["PlayCount"] = max(ud.get("PlayCount", 0), 1)
                ud["PlaybackPositionTicks"] = 0
                break
            _aticks = _ast.get("PlaybackPositionTicks") or (_adb.get("ticks", 0) if _adb else 0)
            if _aticks > 0:
                ud["PlaybackPositionTicks"] = _aticks
                break

    itype = copy_item.get("Type")
    if itype == "Series" and iid:
        unp_c, tot_c = _get_series_counts(user_id, iid)
        ud["UnplayedItemCount"] = max(0, unp_c)
        if tot_c > 0 and unp_c == 0:
            ud["Played"] = True
        else:
            ud["Played"] = False
            if unp_c > 0 and copy_item.get("ImageTags") and "Primary" in copy_item["ImageTags"]:
                copy_item["ImageTags"] = dict(copy_item["ImageTags"])
                copy_item["ImageTags"]["Primary"] = f"unp_{unp_c}"
    elif itype == "Season" and iid:
        try:
            _sparts = iid.split("_")
            if len(_sparts) >= 3:
                _snum_k = _sparts[1]
                _sc_ent = next((v for k, v in SERIES_INFO_CACHE.items() if k.endswith(f"_{_snum_k}")), None)
                _s_eps = [e for e in ((_sc_ent or {}).get("episodes") or []) if e.get("SeasonId") == iid]
                if _s_eps:
                    copy_item["ChildCount"] = len(_s_eps)
                    copy_item["RecursiveItemCount"] = len(_s_eps)
                    sql_pl = set()
                    with db.get_conn() as _cn_s:
                        sql_pl = {r[0] for r in _cn_s.execute("SELECT item_id FROM watch_state WHERE user_id=? AND played=1", (user_id,))}
                    u_pb_s = _get_pb_mem().get(user_id, {})
                    mem_pl = {e["Id"] for e in _s_eps if u_pb_s.get(e["Id"], {}).get("Played")}
                    pl_all = sql_pl | mem_pl
                    _unp_s = sum(1 for e in _s_eps if e.get("Id") not in pl_all)
                    ud["UnplayedItemCount"] = max(0, _unp_s)
                    ud["Played"] = (_unp_s == 0)
        except Exception:
            pass

    if itype in ("Movie", "Series"):
        raw_g = copy_item.get("Genres") or []
        if isinstance(raw_g, str):
            raw_g = [x.strip() for x in raw_g.split(",") if x.strip()]
        clean_g = []
        for g in raw_g:
            g_str = str(g).strip()
            if g_str.lower() in OFFICIAL_TMDB_GENRES_LOWER:
                canon = next((og for og in OFFICIAL_TMDB_GENRES if og.lower() == g_str.lower()), g_str)
                if canon not in clean_g:
                    clean_g.append(canon)
        copy_item["Genres"] = clean_g if clean_g else ["Genre Not Found"]

    copy_item["UserData"] = ud
    if itype in ("Movie", "Episode"):
        copy_item["CanDelete"] = True
    if itype in ("Movie", "Series"):
        bd_u = copy_item.get("_TmdbBackdropUrl") or ""
        if bd_u:
            import hashlib as _hl
            copy_item["BackdropImageTags"] = ["tmdb_" + _hl.md5(bd_u.encode()).hexdigest()[:8]]
        elif not copy_item.get("BackdropImageTags"):
            copy_item["BackdropImageTags"] = ["tmdb"]
    return copy_item

async def prewarm_channel_logos(items: list):
    if not items:
        return
    # Gentle prewarm: Cap to first 25 channels and use worker thread for disk writes to prevent event loop freeze
    items = items[:25]
    sem = asyncio.Semaphore(4)
    async def fetch_one(it):
        url = it.get("_LogoUrl")
        iid = it.get("Id", "")
        if not url or not iid:
            return
        safe_name = re.sub(r"[^a-zA-Z0-9_.-]", "_", iid)
        cfile = os.path.join(IMG_CACHE_DIR, safe_name + ".bin")
        mfile = os.path.join(IMG_CACHE_DIR, safe_name + ".ct")
        if os.path.exists(cfile) and (time.time() - os.path.getmtime(cfile) < 604800):
            return
        async with sem:
            try:
                r = await _IMG_CLIENT.get(url)
                if r.status_code == 200 and r.content:
                    def _write_sync():
                        with open(cfile, "wb") as f1, open(mfile, "w") as f2:
                            f1.write(r.content)
                            f2.write(r.headers.get("content-type", "image/png"))
                    await asyncio.to_thread(_write_sync)
            except Exception:
                pass
    await asyncio.gather(*(fetch_one(x) for x in items))

@app.get("/Items/{item_id}/Images/Primary")
@app.get("/Items/{item_id}/Images/Backdrop")
@app.get("/Items/{item_id}/Images/Backdrop/{image_index}")
@app.get("/Items/{item_id}/Images/Thumb")
@app.get("/Items/{item_id}/Images/Thumb/{image_index}")
async def get_item_image(request: Request, item_id: str, image_index: int = 0):
    if re.search(r"/images/(?:backdrop|thumb)(?:/\d+)?$", request.url.path, re.I) and not item_id.startswith("tmdb_"):
        try:
            with db.get_conn() as conn:
                r_bd = conn.execute("SELECT user_id, data_json FROM items WHERE id=? ORDER BY (data_json LIKE '%_TmdbBackdropUrl%') DESC, (data_json LIKE '%Tmdb%') DESC LIMIT 1", (item_id,)).fetchone()
            if r_bd:
                u_db, raw_dj = tuple(r_bd)
                dj_bd = json.loads(raw_dj)
                if dj_bd.get("Type") == "Episode" and dj_bd.get("SeriesId"):
                    with db.get_conn() as conn:
                        r_par = conn.execute("SELECT user_id, data_json FROM items WHERE id=? LIMIT 1", (dj_bd["SeriesId"],)).fetchone()
                    if r_par:
                        u_db, raw_dj = tuple(r_par)
                        dj_bd = json.loads(raw_dj)
                        item_id = dj_bd.get("Id", item_id)
                if dj_bd.get("_TmdbBackdropUrl"):
                    return RedirectResponse(url=dj_bd["_TmdbBackdropUrl"], status_code=302)
                raw_n = dj_bd.get("Name") or ""
                mt = "tv" if dj_bd.get("Type") == "Series" else "movie"
                first_hit = await _tmdb_best_match(mt, raw_n, dj_bd.get("ProductionYear"))
                if first_hit:
                    bp = first_hit.get("backdrop_path") or first_hit.get("poster_path")
                    if bp:
                        bd_url = "https://" + "image." + "tmdb.org" + f"/t/p/w780{bp}"
                        dj_bd["_TmdbBackdropUrl"] = bd_url
                        dj_bd.setdefault("ProviderIds", {})["Tmdb"] = str(first_hit.get("id", ""))
                        with db.get_conn() as conn:
                            conn.execute("UPDATE items SET data_json=? WHERE user_id=? AND id=?", (json.dumps(dj_bd), u_db, item_id))
                        return RedirectResponse(url=bd_url, status_code=302)
                if dj_bd.get("_LogoUrl"):
                    target_url = dj_bd["_LogoUrl"]
        except Exception:
            pass
    if item_id.startswith("tmdb_"):
        is_bd = request.url.path.lower().endswith("/backdrop")
        for entry in _TMDB_CACHE.values():
            for row in (entry.get("data") or []):
                if item_id.endswith(f"_{row.get('id')}"):
                    path = row.get("backdrop_path") if is_bd else row.get("poster_path")
                    if path:
                        sz = "w1280" if is_bd else "w500"
                        img_base = "https://" + "image." + "tmdb.org" + "/t/p/"
                        return RedirectResponse(url=f"{img_base}{sz}{path}", status_code=302)
        return Response(status_code=404)
    safe_name = re.sub(r"[^a-zA-Z0-9_.-]", "_", item_id)

    is_live_art = item_id.startswith(("rec_", "sxm_", "sxmalb_", "sxmart_"))
    cache_file = os.path.join(IMG_CACHE_DIR, safe_name + ".bin")
    meta_file = os.path.join(IMG_CACHE_DIR, safe_name + ".ct")
    if not is_live_art and os.path.exists(cache_file) and (time.time() - os.path.getmtime(cache_file) < 604800):
        try:
            ct = open(meta_file).read().strip() if os.path.exists(meta_file) else "image/png"
            return Response(content=open(cache_file, "rb").read(), media_type=ct, headers={"Cache-Control": "public, max-age=604800"})
        except Exception:
            pass

    if item_id.startswith("prog_"):
        parts = item_id.split("_")
        if len(parts) >= 2:
            chan_cache = os.path.join(IMG_CACHE_DIR, f"live_{parts[1]}.bin")
            chan_meta = os.path.join(IMG_CACHE_DIR, f"live_{parts[1]}.ct")
            if os.path.exists(chan_cache):
                try:
                    ct = open(chan_meta).read().strip() if os.path.exists(chan_meta) else "image/png"
                    return Response(content=open(chan_cache, "rb").read(), media_type=ct, headers={"Cache-Control": "public, max-age=604800"})
                except Exception:
                    pass
        raise HTTPException(status_code=404, detail="Program image not found")

    session = get_session(request)
    if item_id.startswith("vodcat_") or item_id.startswith("sercat_"):
        try:
            session = get_session(request)
        except Exception:
            session = next(iter(SESSIONS.values()), None)
        cname = item_id
        if session:
            if item_id.startswith("vodcat_"):
                cid = item_id.replace("vodcat_", "")
                await fetch_dispatcharr_vod(session)
                cats = VOD_CACHE.get(session["username"], {}).get("cats", [])
                cname = next((c.get("category_name") for c in cats if str(c.get("category_id")) == cid), "Movies")
            else:
                cid = item_id.replace("sercat_", "")
                await fetch_dispatcharr_series(session)
                cats = SERIES_CACHE.get(session["username"], {}).get("cats", [])
                cname = next((c.get("category_name") for c in cats if str(c.get("category_id")) == cid), "Shows")
        import html as _html
        words = _html.escape(str(cname)).split()
        lines, cur = [], ""
        for w in words:
            if len(cur) + len(w) + 1 <= 16:
                cur = (cur + " " + w).strip()
            else:
                if cur: lines.append(cur)
                cur = w
        if cur: lines.append(cur)
        lines = lines[:5]
        y0 = 180 - (len(lines) - 1) * 16
        tspans = "".join(f'<tspan x="150" dy="{0 if i==0 else 34}">{ln}</tspan>' for i, ln in enumerate(lines))
        svg = f'<svg xmlns="http://w3.org" width="300" height="450" viewBox="0 0 300 450"><defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1"><stop offset="0%" stop-color="#1e293b"/><stop offset="100%" stop-color="#0f172a"/></linearGradient></defs><rect width="300" height="450" rx="16" fill="url(#g)"/><rect x="12" y="12" width="276" height="426" rx="12" fill="none" stroke="#38bdf8" stroke-opacity="0.35" stroke-width="2"/><text x="150" y="{y0}" fill="#f8fafc" font-family="sans-serif" font-size="24" font-weight="700" text-anchor="middle">{tspans}</text></svg>'
        return Response(content=svg, media_type="image/svg+xml", headers={"Cache-Control": "public, max-age=86400"})

    target_url = None

    if item_id.startswith("rec_"):
        rec_obj = await dvr.get_single_recording(request, item_id)
        if rec_obj:
            r_url = rec_obj.get("_LogoUrl")
            if r_url:
                try:
                    async with httpx.AsyncClient(timeout=10.0, follow_redirects=True) as client:
                        ir = await client.get(r_url)
                    if ir.status_code == 200 and ir.content:
                        ct = ir.headers.get("content-type", "image/jpeg")
                        if rec_obj.get("Status") == "InProgress":
                            try:
                                from PIL import Image, ImageDraw
                                import io
                                im = Image.open(io.BytesIO(ir.content)).convert("RGBA")
                                w, h = im.size
                                vis_w = min(w, int(h * 0.667))
                                vis_right = (w + vis_w) // 2
                                r = max(22, int(vis_w * 0.055))
                                pad = max(18, int(vis_w * 0.045))
                                cx, cy = vis_right - pad - r, pad + r
                                ov = Image.new("RGBA", im.size, (0, 0, 0, 0))
                                dr = ImageDraw.Draw(ov)
                                sh = max(4, r // 5)
                                dr.ellipse([cx - r - sh, cy - r - sh, cx + r + sh, cy + r + sh], fill=(0, 0, 0, 140))
                                dr.ellipse([cx - r, cy - r, cx + r, cy + r], fill=(239, 68, 68, 255), outline=(255, 255, 255, 245), width=max(3, r // 6))
                                buf = io.BytesIO()
                                Image.alpha_composite(im, ov).convert("RGB").save(buf, format="JPEG", quality=90)
                                return Response(content=buf.getvalue(), media_type="image/jpeg", headers={"Cache-Control": "no-cache"})
                            except Exception:
                                pass
                        return Response(content=ir.content, media_type=ct, headers={"Cache-Control": "no-cache"})
                except Exception:
                    pass

    if item_id.startswith("timer_"):
        t_list = (await dvr.list_timers(request)).get("Items", [])
        t_obj = next((x for x in t_list if x.get("Id") == item_id), None)
        if t_obj:
            target_url = t_obj.get("_LogoUrl")

    if item_id.startswith("person_"):
        tag_p = (request.query_params.get("tag") or request.query_params.get("Tag") or "").strip()
        if tag_p.startswith("/"):
            target_url = "https://" + "image." + "tmdb.org" + f"/t/p/w300{tag_p}"
        else:
            pid_num = item_id.replace("person_", "")
            if pid_num.isdigit():
                p_det = await _tmdb_get(f"person/{pid_num}")
                if isinstance(p_det, dict) and p_det.get("profile_path"):
                    target_url = "https://" + "image." + "tmdb.org" + f"/t/p/w300{p_det['profile_path']}"
    elif item_id.startswith("genre_"):
        _, by_id, _ = _build_genre_catalog()
        g_dto = by_id.get(item_id)
        if g_dto and g_dto.get("_SampleItemId"):
            return await get_item_image(request, g_dto["_SampleItemId"], image_index)
        raise HTTPException(status_code=404, detail="Genre image not found")

    elif item_id.startswith(("sxm_", "sxmalb_")):
        sid = item_id.split("~", 1)[0].split("_", 1)[1]
        chans, _, _ = await fetch_dispatcharr_channels(session)
        ch = next((c for c in chans if c.get("Id") == f"live_{sid}"), None)
        if ch:
            np = await siriusxm.get_now_playing(ch.get("Name") or "", ch.get("ChannelNumber") or "")
            target_url = np.get("cover") or ch.get("_LogoUrl")
    elif item_id.startswith("sxmart_"):
        target_url = siriusxm.get_artist_cover(item_id)
    elif item_id in ("col_tmdb_top1000_movies", "col_tmdb_top1000_shows"):
        mtype_img = "Movie" if item_id == "col_tmdb_top1000_movies" else "Series"
        ids_img = ((_CURATED_400_MEM.get(f"{session['user_id']}:{mtype_img}") or {}).get("ids") or [])
        if ids_img:
            first_id = ids_img[0]
            if first_id.startswith("vod_"):
                _, vmap = await fetch_dispatcharr_vod(session)
                target_url = vmap.get(first_id, {}).get("_LogoUrl")
            elif first_id.startswith("series_"):
                _, smap = await fetch_dispatcharr_series(session)
                target_url = smap.get(first_id, {}).get("_LogoUrl")
    elif item_id.startswith("vod_"):
        _, vod_by_id = await fetch_dispatcharr_vod(session)
        target_url = vod_by_id.get(item_id, {}).get("_LogoUrl")
    elif item_id.startswith("series_"):
        _, series_by_id = await fetch_dispatcharr_series(session)
        target_url = series_by_id.get(item_id, {}).get("_LogoUrl")
    elif item_id.startswith("season_"):
        parts = item_id.split("_")
        if len(parts) >= 2:
            _, series_by_id = await fetch_dispatcharr_series(session)
            target_url = series_by_id.get(f"series_{parts[1]}", {}).get("_LogoUrl")
    elif item_id.startswith("ep_"):
        for cached in SERIES_INFO_CACHE.values():
            if item_id in cached["by_id"]:
                target_url = cached["by_id"][item_id].get("_LogoUrl")
                break
    else:
        items, _, prog_by_id = await fetch_dispatcharr_channels(session)
        if item_id in prog_by_id and prog_by_id[item_id].get("_IconUrl"):
            target_url = prog_by_id[item_id]["_IconUrl"]
        else:
            for item in items:
                if item["Id"] == item_id and item.get("_LogoUrl"):
                    target_url = item["_LogoUrl"]
                    break

    # If not found in RAM caches, query _LogoUrl directly from SQLite items table
    if not target_url:
        try:
            with db.get_conn() as conn:
                r_db = conn.execute("SELECT data_json FROM items WHERE id=? LIMIT 1", (item_id,)).fetchone()
                if r_db and r_db[0]:
                    target_url = json.loads(r_db[0]).get("_LogoUrl")
        except Exception:
            pass

    if target_url:
        is_primary_req = "/images/primary" in request.url.path.lower()
        unplayed_badge_n = 0
        if is_primary_req and item_id.startswith("series_"):
            try:
                unplayed_badge_n = _get_series_unplayed_count(session["user_id"], item_id)
            except Exception:
                pass
        if unplayed_badge_n > 0:
            safe_u = re.sub(r"[^a-zA-Z0-9_.-]", "_", item_id)
            u_cache_f = os.path.join(IMG_CACHE_DIR, f"unp_{safe_u}_{unplayed_badge_n}.jpg")
            if os.path.exists(u_cache_f) and (time.time() - os.path.getmtime(u_cache_f) < 86400):
                try:
                    return Response(content=open(u_cache_f, "rb").read(), media_type="image/jpeg", headers={"Cache-Control": "public, max-age=86400"})
                except Exception:
                    pass
            try:
                r_ub = await _IMG_CLIENT.get(target_url)
                if r_ub.status_code == 200 and r_ub.content:
                    from PIL import Image, ImageDraw, ImageFont
                    import io
                    im = Image.open(io.BytesIO(r_ub.content)).convert("RGBA")
                    w, h = im.size
                    vis_w = min(w, int(h * 0.667))
                    vis_right = (w + vis_w) // 2
                    bh = max(44, int(vis_w * 0.115))
                    txt_s = str(unplayed_badge_n)
                    bw = max(bh, int(bh * (0.72 + 0.34 * len(txt_s))))
                    pad = max(16, int(vis_w * 0.04))
                    x2, y1 = vis_right - pad, pad
                    x1, y2 = x2 - bw, y1 + bh
                    ov = Image.new("RGBA", im.size, (0, 0, 0, 0))
                    dr = ImageDraw.Draw(ov)
                    dr.rounded_rectangle([x1 - 2, y1 - 2, x2 + 2, y2 + 2], radius=(bh + 4) // 2, fill=(0, 0, 0, 140))
                    dr.rounded_rectangle([x1, y1, x2, y2], radius=bh // 2, fill=(2, 132, 199, 245), outline=(255, 255, 255, 235), width=max(2, bh // 18))
                    fnt = ImageFont.load_default(size=max(18, int(bh * 0.56)))
                    dr.text(((x1 + x2) // 2, (y1 + y2) // 2), txt_s, fill=(255, 255, 255, 255), font=fnt, anchor="mm")
                    buf_u = io.BytesIO()
                    Image.alpha_composite(im, ov).convert("RGB").save(buf_u, format="JPEG", quality=90)
                    b_bytes = buf_u.getvalue()
                    try:
                        open(u_cache_f, "wb").write(b_bytes)
                    except Exception:
                        pass
                    return Response(content=b_bytes, media_type="image/jpeg", headers={"Cache-Control": "public, max-age=86400"})
            except Exception:
                pass

        safe_name = re.sub(r"[^a-zA-Z0-9_.-]", "_", item_id)
        cache_file = os.path.join(IMG_CACHE_DIR, safe_name + ".bin")
        meta_file = os.path.join(IMG_CACHE_DIR, safe_name + ".ct")
        if not is_live_art and os.path.exists(cache_file) and (time.time() - os.path.getmtime(cache_file) < 604800):
            try:
                ct = open(meta_file).read().strip() if os.path.exists(meta_file) else "image/png"
                return Response(content=open(cache_file, "rb").read(), media_type=ct, headers={"Cache-Control": "public, max-age=604800"})
            except Exception:
                pass
        try:
            r = await _IMG_CLIENT.get(target_url)
            if r.status_code == 200 and r.content:
                ct = r.headers.get("content-type", "image/jpeg")
                if not is_live_art:
                    try:
                        open(cache_file, "wb").write(r.content)
                        open(meta_file, "w").write(ct)
                    except Exception:
                        pass
                cc = "no-cache, max-age=30" if is_live_art else "public, max-age=604800"
                return Response(content=r.content, media_type=ct, headers={"Cache-Control": cc})
        except Exception:
            pass
    return Response(status_code=404)


@app.get("/Shows/{series_id}/Seasons")
async def get_series_seasons(request: Request, series_id: str):
    session = get_session(request)
    sid_num = series_id.replace("series_", "")
    seasons, _, _ = await fetch_series_detail(session, sid_num)
    uid = session["user_id"]
    return {"Items": [attach_user_data(uid, s) for s in seasons], "TotalRecordCount": len(seasons)}

@app.get("/Shows/{series_id}/Episodes")
async def get_series_episodes(
    request: Request,
    series_id: str,
    SeasonId: str = Query(default=""),
    Season: int = Query(default=None)
):
    session = get_session(request)
    sid_num = _from_jf_uuid(series_id).replace("series_", "")
    _, episodes, _ = await fetch_series_detail(session, sid_num)
    uid = session["user_id"]

    qp = request.query_params
    raw_s_id = SeasonId or qp.get("seasonId") or qp.get("SeasonId") or ""
    resolved_season_id = _from_jf_uuid(raw_s_id) if raw_s_id else ""

    target_s_num = Season
    if target_s_num is None:
        sn_p = qp.get("season") or qp.get("Season")
        if sn_p is not None and str(sn_p).isdigit():
            target_s_num = int(sn_p)
    if target_s_num is None and resolved_season_id:
        sp = resolved_season_id.split("_")
        if len(sp) >= 3 and sp[-1].isdigit():
            target_s_num = int(sp[-1])

    filtered = []
    for ep in episodes:
        if resolved_season_id and ep.get("SeasonId") != resolved_season_id:
            if target_s_num is not None and int(ep.get("ParentIndexNumber") or 0) != target_s_num:
                continue
            elif target_s_num is None:
                continue
        elif target_s_num is not None and int(ep.get("ParentIndexNumber") or 0) != target_s_num:
            continue
        filtered.append(attach_user_data(uid, ep))
    return {"Items": filtered, "TotalRecordCount": len(filtered)}

def filter_allowed_channels(items: list):
    g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG)
    hidden_cats = set(str(x) for x in g.get("hiddenLiveCategories", []))
    hidden_chans = set(str(x) for x in g.get("hiddenLiveChannels", []))
    hide_sxm = False # Keep SXM channels available in Live TV for Universal Visualizer
    if not hidden_cats and not hidden_chans and not hide_sxm:
        return items
    return [c for c in items if c.get("_CategoryId") not in hidden_cats and c.get("Id") not in hidden_chans and not (hide_sxm and siriusxm.is_sxm_channel(c))]

@app.get("/Moonfin/LiveTv/ChannelGroups")
async def get_moonfin_channel_groups(request: Request):
    session = get_session(request)
    uid = session["user_id"]
    cg_cache = getattr(app.state, "cg_resp_cache", None)
    if isinstance(cg_cache, dict) and uid in cg_cache:
        entry = cg_cache[uid]
        if (time.time() - entry["ts"]) < 3600:
            return Response(content=entry["bytes"], media_type="application/json")
    items, _, _ = await fetch_dispatcharr_channels(session)
    allowed = filter_allowed_channels(items)
    ch_out = []
    prog_cats = set()
    for c in allowed:
        cname = c.get("_CategoryName") or "General"
        ci = attach_user_data(uid, c)
        ch_out.append({
            "Id": ci["Id"],
            "Name": ci.get("Name", ""),
            "ChannelNumber": ci.get("ChannelNumber", ""),
            "ServerId": ci.get("ServerId", SERVER_ID),
            "Type": "TvChannel",
            "MediaType": "Video",
            "ImageTags": ci.get("ImageTags") or {},
            "UserData": ci.get("UserData") or {},
            "groups": [cname]
        })
        cp = ci.get("CurrentProgram") or {}
        for g in (cp.get("Genres") or []):
            if g:
                prog_cats.add(str(g))
    payload = json.dumps({
        "supported": len(ch_out) > 0,
        "partial": False,
        "channels": ch_out,
        "programmeCategories": sorted(prog_cats)
    }).encode("utf-8")
    if ch_out:
        if not isinstance(cg_cache, dict):
            cg_cache = {}
            app.state.cg_resp_cache = cg_cache
        cg_cache[uid] = {"ts": time.time(), "bytes": payload}
    return Response(content=payload, media_type="application/json")

@app.get("/LiveTv/Channels")
@app.get("/LiveTv/Channels/Recommended")
async def get_livetv_channels(
    request: Request,
    StartIndex: int = Query(default=0),
    Limit: int = Query(default=0),
    IsFavorite: str = Query(default=""),
    Filters: str = Query(default="")
):
    session = get_session(request)
    uid = session["user_id"]
    fav_only = (IsFavorite.lower() == "true" or "IsFavorite" in Filters)
    ckey = f"{uid}:{StartIndex}:{Limit}:{fav_only}"
    rcache = getattr(app.state, "livetv_resp_cache", None)
    if isinstance(rcache, dict) and ckey in rcache:
        return Response(content=rcache.get(ckey), media_type="application/json")

    items, _, _ = await fetch_dispatcharr_channels(session)
    t_cache = getattr(app.state, "tmap_cache", None)
    if t_cache and (time.time() - t_cache[0]) < 15:
        tmap = t_cache[1]
    else:
        tmap = await dvr.get_active_timer_maps(session["user_id"])
        app.state.tmap_cache = (time.time(), tmap)
    cc = getattr(app.state, "chan_list_dict", None)
    if isinstance(cc, dict) and cc.get("uid") == uid and (time.time() - cc.get("ts", 0)) < 1800:
        allowed = list(cc.get("items") or [])
    else:
        allowed = []
        for c in filter_allowed_channels(items):
            ci = attach_user_data(uid, c)
            if ci.get("CurrentProgram"):
                ci["CurrentProgram"] = dvr.annotate_program_timer(ci["CurrentProgram"], tmap)
            allowed.append(ci)
        allowed.sort(key=lambda x: 0 if (x.get("UserData") or {}).get("IsFavorite") else 1)
        app.state.chan_list_dict = {"uid": uid, "ts": time.time(), "items": list(allowed)}

    if IsFavorite.lower() == "true" or "IsFavorite" in Filters:
        allowed = [c for c in allowed if c.get("UserData", {}).get("IsFavorite")]
    page = allowed[StartIndex:StartIndex + Limit] if Limit > 0 else allowed[StartIndex:]
    payload_bytes = json.dumps({"Items": page, "TotalRecordCount": len(allowed)}).encode("utf-8")
    rcache = getattr(app.state, "livetv_resp_cache", None)
    if not isinstance(rcache, dict):
        rcache = {}
        app.state.livetv_resp_cache = rcache
    rcache[ckey] = payload_bytes
    return Response(content=payload_bytes, media_type="application/json")

@app.get("/LiveTv/Programs/Recommended")
async def get_recommended_programs(request: Request, Limit: int = Query(default=15), IsAiring: str = Query(default="true")):
    session = get_session(request)
    uid = session["user_id"]
    items, _, _ = await fetch_dispatcharr_channels(session)
    tc = getattr(app.state, "tmap_dict", None)
    if isinstance(tc, dict) and (time.time() - tc.get("ts", 0)) < 15:
        tmap = tc.get("data")
    else:
        tmap = await dvr.get_active_timer_maps(session["user_id"])
        app.state.tmap_dict = {"ts": time.time(), "data": tmap}
    recs = []
    for c in filter_allowed_channels(items):
        ci = attach_user_data(uid, c)
        cp = ci.get("CurrentProgram")
        if isinstance(cp, dict):
            p = dvr.annotate_program_timer(dict(cp), tmap)
            p.setdefault("ChannelId", ci["Id"])
            p.setdefault("ChannelName", ci.get("Name", ""))
            p.setdefault("ChannelNumber", ci.get("ChannelNumber", ""))
            if ci.get("ImageTags"):
                p.setdefault("ChannelPrimaryImageTag", ci["ImageTags"].get("Primary"))
            recs.append(p)
        else:
            recs.append(ci)
        if len(recs) >= Limit:
            break
    return {"Items": recs, "TotalRecordCount": len(recs)}

@app.get("/LiveTv/Programs/{program_id}")
async def get_single_program(request: Request, program_id: str):
    session = get_session(request)
    _, _, prog_by_id = await fetch_dispatcharr_channels(session)
    if program_id in prog_by_id:
        tmap = await dvr.get_active_timer_maps(session["user_id"])
        return dvr.annotate_program_timer(prog_by_id[program_id], tmap)
    raise HTTPException(status_code=404, detail="Program not found")

@app.get("/LiveTv/Programs")
@app.get("/LiveTv/Programs")
@app.post("/LiveTv/Programs")
async def get_livetv_programs(
    request: Request,
    ChannelIds: str = Query(default=""),
    MinEndDate: str = Query(default=""),
    MaxStartDate: str = Query(default="")
):
    qp = request.query_params
    if not ChannelIds:
        c_list = [c for c in qp.getlist("channelIds") if c and c.lower() != "null"]
        if not c_list and qp.get("channelIds"):
            c_list = [c.strip() for c in qp.get("channelIds", "").split(",") if c.strip() and c.strip().lower() != "null"]
        if c_list:
            ChannelIds = ",".join(c_list)
    if not MinEndDate and qp.get("minEndDate"):
        MinEndDate = qp.get("minEndDate")
    if not MaxStartDate and qp.get("maxStartDate"):
        MaxStartDate = qp.get("maxStartDate")
    session = get_session(request)
    if request.method == "POST":
        try:
            body = await request.json()
            if isinstance(body, dict):
                if not ChannelIds and body.get("ChannelIds"):
                    raw_c = body.get("ChannelIds")
                    ChannelIds = ",".join(raw_c) if isinstance(raw_c, list) else str(raw_c)
                if not MinEndDate and body.get("MinEndDate"):
                    MinEndDate = str(body.get("MinEndDate"))
                if not MaxStartDate and body.get("MaxStartDate"):
                    MaxStartDate = str(body.get("MaxStartDate"))
        except Exception:
            pass
    _, epg_map, _ = await fetch_dispatcharr_channels(session)
    if not MinEndDate:
        MinEndDate = datetime.now(timezone.utc).isoformat()
    if not MaxStartDate:
        MaxStartDate = (datetime.now(timezone.utc) + timedelta(hours=6)).isoformat()

    if ChannelIds:
        target_ids = [c.strip() for c in ChannelIds.split(",") if c.strip()]
    else:
        _u_pb_e = _get_pb_mem().get(session["user_id"], {})
        _fav_cids = [k for k, v in _u_pb_e.items() if str(k).startswith("live_") and isinstance(v, dict) and v.get("IsFavorite") and k in epg_map]
        _rest_cids = [k for k in epg_map.keys() if k.startswith("live_") and k not in _fav_cids]
        target_ids = (_fav_cids + _rest_cids)[:150]
    tc = getattr(app.state, "tmap_dict", None)
    if isinstance(tc, dict) and (time.time() - tc.get("ts", 0)) < 15:
        tmap = tc.get("data")
    else:
        tmap = await dvr.get_active_timer_maps(session["user_id"])
        app.state.tmap_dict = {"ts": time.time(), "data": tmap}
    def _build_prog_json(t_ids, e_map, min_ed, max_sd, timer_map):
        _now_iso_g = datetime.now(timezone.utc).isoformat()
        _keep_keys = ("Id", "Name", "ServerId", "Type", "ChannelId", "ChannelName", "StartDate", "EndDate", "EpisodeTitle", "Overview", "IsLive", "IsNew", "IsPremiere", "IsRepeat", "IsHD", "IsSports", "IsNews", "IsMovie", "IsKids", "IsSeries", "TimerId", "SeriesTimerId", "ImageTags")
        _fmt_progs = []
        for cid in t_ids:
            for _p_raw in e_map.get(cid, []):
                if min_ed and _p_raw["EndDate"] < min_ed:
                    continue
                if max_sd and _p_raw["StartDate"] > max_sd:
                    continue
                _pa = dvr.annotate_program_timer(_p_raw, timer_map)
                _is_cur = (_pa.get("StartDate", "") <= _now_iso_g <= _pa.get("EndDate", ""))
                _rt = _pa.get("_RawTitle") or _pa.get("Name", "")
                _sl = _pa.get("_StartLabel", "") if _is_cur else ""
                _bs = _pa.get("_BadgeStr", "")
                _parts = [x for x in (_rt, f"({_sl})" if _sl else "", _bs) if x]
                _pa["Name"] = " ".join(_parts)
                _fmt_progs.append({k: v for k, v in _pa.items() if k in _keep_keys})
        return json.dumps({"Items": _fmt_progs, "TotalRecordCount": len(_fmt_progs)}, separators=(",", ":")).encode("utf-8")
    out_bytes = await asyncio.to_thread(_build_prog_json, target_ids, epg_map, MinEndDate, MaxStartDate, tmap)
    return Response(content=out_bytes, media_type="application/json")

@app.get("/LiveTv/Recordings")
@app.get("/LiveTv/Timers")
@app.get("/LiveTv/SeriesTimers")
async def get_livetv_empty(request: Request):
    get_session(request)
    return {"Items": [], "TotalRecordCount": 0}

@app.get("/Users/{user_id}/Items/Latest")
@app.get("/Items/Latest")
async def get_latest_items(
    request: Request,
    user_id: str = "",
    IncludeItemTypes: str = Query(default=""),
    ParentId: str = Query(default=""),
    Limit: int = Query(default=20)
):
    session = get_session(request)
    uid = session["user_id"]

    if "Genre" in (IncludeItemTypes or "").split(","):
        return await get_genres(request, user_id=uid, StartIndex=StartIndex, Limit=Limit, SearchTerm=SearchTerm)

    if "Movie" in IncludeItemTypes or ParentId == MOVIES_VIEW_ID:
        movies, _ = await fetch_dispatcharr_vod(session)
        sample = movies[-Limit:] if len(movies) > Limit else movies
        return [attach_user_data(uid, m) for m in reversed(sample)]

    if "Series" in IncludeItemTypes or "Episode" in IncludeItemTypes or ParentId == SERIES_VIEW_ID:
        series, _ = await fetch_dispatcharr_series(session)
        sample = series[-Limit:] if len(series) > Limit else series
        return [attach_user_data(uid, s) for s in reversed(sample)]

    if "TvChannel" in IncludeItemTypes or ParentId == LIVETV_VIEW_ID:
        items, _, _ = await fetch_dispatcharr_channels(session)
        return items[:Limit]

    if "Audio" in IncludeItemTypes or "MusicAlbum" in IncludeItemTypes or ParentId == siriusxm.MUSIC_VIEW_ID:
        chans, _, _ = await fetch_dispatcharr_channels(session)
        sxm_chans = [c for c in chans if siriusxm.is_sxm_channel(c)][:Limit]
        np_map = await siriusxm.warm_now_playing(sxm_chans)
        if "MusicAlbum" in IncludeItemTypes and "Audio" not in IncludeItemTypes:
            return [attach_user_data(uid, siriusxm.channel_to_album(c, SERVER_ID, np_map.get(c["Id"]))) for c in sxm_chans]
        return [attach_user_data(uid, siriusxm.channel_to_audio(c, SERVER_ID, np_map.get(c["Id"]))) for c in sxm_chans]

    return []

@app.get("/Users/{user_id}/Items")
@app.get("/Items")
async def get_items(
    request: Request,
    user_id: str = "",
    IncludeItemTypes: str = Query(default=""),
    ParentId: str = Query(default=""),
    Filters: str = Query(default=""),
    SortBy: str = Query(default=""),
    SortOrder: str = Query(default="Ascending"),
    SearchTerm: str = Query(default=""),
    Recursive: str = Query(default=""),
    Ids: str = Query(default=""),
    IsFavorite: str = Query(default=""),
    NameStartsWith: str = Query(default=""),
    NameStartsWithOrGreater: str = Query(default=""),
    StartIndex: int = Query(default=0),
    Limit: int = Query(default=100)
):
    session = get_session(request)
    uid = session["user_id"]
    qp_gi = request.query_params
    NameStartsWith = NameStartsWith or qp_gi.get("nameStartsWith") or ""
    NameStartsWithOrGreater = NameStartsWithOrGreater or qp_gi.get("nameStartsWithOrGreater") or ""
    SortBy = SortBy or qp_gi.get("sortBy") or ""
    SortOrder = qp_gi.get("sortOrder") or SortOrder
    SearchTerm = SearchTerm or qp_gi.get("searchTerm") or ""
    Filters = Filters or qp_gi.get("filters") or ""
    if Limit == 1 and not SearchTerm and not Filters and ParentId in (LIVETV_VIEW_ID, MOVIES_VIEW_ID, SERIES_VIEW_ID):
        if ParentId == LIVETV_VIEW_ID:
            cached_ch = CHANNEL_CACHE.get(session["username"])
            if cached_ch and cached_ch.get("items"):
                return {"Items": cached_ch["items"][:1], "TotalRecordCount": len(cached_ch["items"])}
            return {"Items": [{"Name": "Live TV", "ServerId": SERVER_ID, "Id": "live_1", "Type": "TvChannel"}], "TotalRecordCount": 1}
        elif ParentId == MOVIES_VIEW_ID:
            return {"Items": [{"Name": "Movies", "ServerId": SERVER_ID, "Id": "vod_1", "Type": "Movie"}], "TotalRecordCount": 1}
        elif ParentId == SERIES_VIEW_ID:
            return {"Items": [{"Name": "Shows", "ServerId": SERVER_ID, "Id": "series_1", "Type": "Series"}], "TotalRecordCount": 1}

    if "ProviderIds" in request.query_params.get("Fields", "") and not SearchTerm and not ParentId and not Ids:
        with db.get_conn() as conn:
            _ensure_tmdb_index(conn)
            rows = conn.execute(
                "SELECT i.data_json, t.tmdb_id FROM items i JOIN tmdb_index t ON i.id=t.item_id GROUP BY i.id",
            ).fetchall()
        matched_all = []
        for r in rows:
            dj = json.loads(r[0])
            if not isinstance(dj.get("ProviderIds"), dict):
                dj["ProviderIds"] = {}
            dj["ProviderIds"]["Tmdb"] = str(r[1])
            matched_all.append(dj)
        sliced = matched_all[StartIndex:StartIndex + Limit]
        return {"Items": sliced, "TotalRecordCount": len(matched_all)}

    if Ids:
        id_list = [_from_jf_uuid(x.strip()) for x in Ids.split(",") if x.strip()]
        found = []
        for x in id_list:
            it = db.get_item_by_id(uid, x)
            if not it:
                it = _find_item_any_cache(uid, x)
            if it:
                found.append(it)
        if found:
            ph = ",".join("?" for _ in found)
            with db.get_conn() as conn:
                _ensure_tmdb_index(conn)
                tmap = dict(conn.execute(f"SELECT item_id, tmdb_id FROM tmdb_index WHERE item_id IN ({ph})", [x["Id"] for x in found]).fetchall())
            for it in found:
                tid_m = tmap.get(it["Id"])
                if tid_m:
                    if not isinstance(it.get("ProviderIds"), dict):
                        it["ProviderIds"] = {}
                    it["ProviderIds"]["Tmdb"] = str(tid_m)
        attached = [attach_user_data(uid, it) for it in found]
        return {"Items": attached, "TotalRecordCount": len(attached)}

    any_prov = request.query_params.get("AnyProviderIdEquals", "")
    if any_prov:
        wanted_tmdb = [p.split(".", 1)[1] for p in any_prov.split(",") if p.lower().startswith("tmdb.")]
        if wanted_tmdb:
            placeholders = ",".join("?" for _ in wanted_tmdb)
            with db.get_conn() as conn:
                _ensure_tmdb_index(conn)
                rows = conn.execute(
                    f"SELECT i.data_json FROM items i JOIN tmdb_index t ON i.id=t.item_id WHERE t.user_id=? AND t.tmdb_id IN ({placeholders}) GROUP BY i.id",
                    [uid, *wanted_tmdb]
                ).fetchall()
            matched_items = [json.loads(r[0]) for r in rows]
            return {"Items": matched_items, "TotalRecordCount": len(matched_items)}

    if ParentId == MOVIES_VIEW_ID and Recursive.lower() != "true" and not Filters and "PremiereDate" not in SortBy and (not IncludeItemTypes or "Folder" in IncludeItemTypes or "Movie" not in IncludeItemTypes):
        await fetch_dispatcharr_vod(session)
        cats = VOD_CACHE.get(session["username"], {}).get("cats", [])
        folders = [{
            "Name": c.get("category_name", "Category"),
            "ServerId": SERVER_ID,
            "Id": f"vodcat_{c.get('category_id')}",
            "Type": "Folder",
            "IsFolder": True,
            "ChildCount": 1
        } for c in cats]
        if SortBy:
            folders.sort(key=lambda x: x["Name"].lower(), reverse=(SortOrder == "Descending"))
        return {"Items": folders, "TotalRecordCount": len(folders)}

    if ParentId == SERIES_VIEW_ID and Recursive.lower() != "true" and not Filters and "PremiereDate" not in SortBy and (not IncludeItemTypes or "Folder" in IncludeItemTypes or "Series" not in IncludeItemTypes):
        await fetch_dispatcharr_series(session)
        cats = SERIES_CACHE.get(session["username"], {}).get("cats", [])
        folders = [{
            "Name": c.get("category_name", "Category"),
            "ServerId": SERVER_ID,
            "Id": f"sercat_{c.get('category_id')}",
            "Type": "Folder",
            "IsFolder": True,
            "ChildCount": 1
        } for c in cats]
        if SortBy:
            folders.sort(key=lambda x: x["Name"].lower(), reverse=(SortOrder == "Descending"))
        return {"Items": folders, "TotalRecordCount": len(folders)}

    def _apply_filters_and_sort(pool_in: list, apply_dedupe: bool = False) -> list:
        res_p = list(pool_in)
        # Genre filtering
        req_genres = (request.query_params.get("Genres") or request.query_params.get("genres") or "").strip()
        req_gids = (request.query_params.get("GenreIds") or request.query_params.get("genreIds") or "").strip()
        wanted_genres = set()
        if req_genres:
            for g in req_genres.split(","):
                if g.strip(): wanted_genres.add(g.strip().lower())
        if req_gids or ParentId.startswith("genre_"):
            _, by_id, by_name = _build_genre_catalog()
            for gid in (req_gids.split(",") if req_gids else [ParentId]):
                gid_c = gid.strip()
                if gid_c in by_id:
                    wanted_genres.add(by_id[gid_c]["Name"].lower())
                elif gid_c.lower() in by_name:
                    wanted_genres.add(by_name[gid_c.lower()]["Name"].lower())
                elif gid_c.startswith("genre_"):
                    slug_name = gid_c[6:].replace("_", " ").lower()
                    wanted_genres.add(slug_name)
                    if " and " in slug_name:
                        wanted_genres.add(slug_name.replace(" and ", " & "))
                else:
                    wanted_genres.add(gid_c.lower())
        if wanted_genres:
            if "genre not found" in wanted_genres:
                res_p = [
                    x for x in res_p
                    if not any(
                        (g or "").strip().lower() in OFFICIAL_TMDB_GENRES_LOWER
                        for g in (x.get("Genres") if isinstance(x.get("Genres"), list) else [x.get("Genres") or ""])
                    )
                ]
            else:
                res_p = [
                    x for x in res_p 
                    if any(
                        (g or "").strip().lower() in wanted_genres 
                        or (g or "").strip().lower().replace("&", "and") in wanted_genres
                        for g in (x.get("Genres") if isinstance(x.get("Genres"), list) else [x.get("Genres") or ""])
                    )
                ]

        if SearchTerm:
            q_s = SearchTerm.strip().lower()
            res_p = [x for x in res_p if q_s in x.get("Name", "").lower()]
        f_set = {f.strip() for f in (Filters or "").split(",") if f.strip()}
        if IsFavorite.lower() == "true":
            f_set.add("IsFavorite")
        def _sort_alpha_key(nm_raw: str) -> str:
            s_a = re.sub(r"^\s*(?:\[[A-Z0-9\s|-]+\]|\([A-Z0-9\s|-]+\)|(?:US|UK|CA|AU|EN|ES|FR|DE|IT|PT|4K|UHD|FHD|HD)\s*[-:|/]\s*)+", "", (nm_raw or "").strip(), flags=re.I)
            return re.sub(r"^(?:the|a|an)\s+", "", s_a.strip().lower())

        if NameStartsWith:
            nsw = NameStartsWith.strip().lower()
            if nsw == "#":
                res_p = [x for x in res_p if not _sort_alpha_key(x.get("Name", ""))[:1].isalpha()]
            else:
                res_p = [x for x in res_p if _sort_alpha_key(x.get("Name", "")).startswith(nsw)]
        if NameStartsWithOrGreater:
            nswg = NameStartsWithOrGreater.strip().lower()
            if nswg == "#":
                res_p = [x for x in res_p if not _sort_alpha_key(x.get("Name", ""))[:1].isalpha()]
            else:
                res_p = [x for x in res_p if _sort_alpha_key(x.get("Name", "")) >= nswg]
            if not SortBy:
                res_p.sort(key=lambda x: _sort_alpha_key(x.get("Name", "")))
        if f_set:
            u_pb = _get_pb_mem().get(uid, {})
            if "IsFavorite" in f_set:
                res_p = [x for x in res_p if u_pb.get(x.get("Id", ""), {}).get("IsFavorite")]
            if "IsPlayed" in f_set:
                res_p = [x for x in res_p if u_pb.get(x.get("Id", ""), {}).get("Played")]
            if "IsUnplayed" in f_set:
                res_p = [x for x in res_p if not u_pb.get(x.get("Id", ""), {}).get("Played")]
            if "IsResumable" in f_set:
                res_p = [x for x in res_p if (u_pb.get(x.get("Id", ""), {}).get("PlaybackPositionTicks") or 0) > 0]
        if apply_dedupe and "IsFavorite" not in f_set:
            seen_d = {}
            dedup_out = []
            for it_d in res_p:
                nn_d = _norm_title_str(it_d.get("Name", ""))
                if not nn_d:
                    dedup_out.append(it_d)
                    continue
                dk = (it_d.get("Type", ""), nn_d, it_d.get("ProductionYear") or 0)
                raw_u = (it_d.get("Name") or "").upper()
                is_en = ("[EN]" in raw_u or "EN -" in raw_u or "US -" in raw_u or not re.match(r"^\s*[A-Z]{2,3}\s*[-:|/]", raw_u))
                if dk not in seen_d:
                    seen_d[dk] = len(dedup_out)
                    dedup_out.append(it_d)
                elif is_en:
                    prev_u = (dedup_out[seen_d[dk]].get("Name") or "").upper()
                    prev_en = ("[EN]" in prev_u or "EN -" in prev_u or "US -" in prev_u or not re.match(r"^\s*[A-Z]{2,3}\s*[-:|/]", prev_u))
                    if not prev_en:
                        dedup_out[seen_d[dk]] = it_d
            res_p = dedup_out
        sb = (SortBy or "").split(",")[0].strip()
        rev = (SortOrder == "Descending")
        if sb == "Random":
            _rng = random.Random(f"{uid}:{int(time.time() // 300)}")
            res_p = _rng.sample(res_p, len(res_p)) if res_p else []
        elif sb in ("SortName", "Name"):
            res_p.sort(key=lambda x: (_sort_alpha_key(x.get("Name", "")), x.get("Id", "")), reverse=rev)
        elif sb in ("CommunityRating", "CriticRating"):
            res_p.sort(key=lambda x: (float(x.get("CommunityRating") or x.get("CriticRating") or 0.0), x.get("Id", "")), reverse=rev)
        elif sb == "ProductionYear":
            res_p.sort(key=lambda x: (int(x.get("ProductionYear") or 0), x.get("Id", "")), reverse=rev)
        elif sb == "PremiereDate":
            res_p.sort(key=lambda x: (str(x.get("PremiereDate") or x.get("ProductionYear") or ""), x.get("Id", "")), reverse=rev)
        elif sb == "DateCreated":
            res_p.sort(key=lambda x: (str(x.get("DateCreated") or ""), x.get("Id", "")), reverse=rev)
        elif sb in ("Runtime", "RunTimeTicks"):
            res_p.sort(key=lambda x: (int(x.get("RunTimeTicks") or 0), x.get("Id", "")), reverse=rev)
        elif sb == "DatePlayed":
            u_pb = _get_pb_mem().get(uid, {})
            res_p.sort(key=lambda x: (str(u_pb.get(x.get("Id", ""), {}).get("LastPlayedDate") or ""), x.get("Id", "")), reverse=rev)
        return res_p

    if ParentId.startswith("vodcat_"):
        target_cid = ParentId.replace("vodcat_", "")
        movies, _ = await fetch_dispatcharr_vod(session)
        cat_movies = _apply_filters_and_sort([m for m in movies if m.get("_CategoryId") == target_cid], apply_dedupe=False)
        page = cat_movies[StartIndex:StartIndex + Limit]
        return {"Items": [attach_user_data(uid, x) for x in page], "TotalRecordCount": len(cat_movies)}

    if ParentId.startswith("sercat_"):
        target_cid = ParentId.replace("sercat_", "")
        series, _ = await fetch_dispatcharr_series(session)
        cat_series = _apply_filters_and_sort([s for s in series if s.get("_CategoryId") == target_cid], apply_dedupe=True)
        page = cat_series[StartIndex:StartIndex + Limit]
        return {"Items": [attach_user_data(uid, x) for x in page], "TotalRecordCount": len(cat_series)}

    if ParentId.startswith("series_"):
        sid_num = ParentId.replace("series_", "")
        seasons, _, _ = await fetch_series_detail(session, sid_num)
        return {"Items": [attach_user_data(uid, s) for s in seasons], "TotalRecordCount": len(seasons)}

    if ParentId.startswith("season_"):
        parts = ParentId.split("_")
        if len(parts) >= 3:
            _, episodes, _ = await fetch_series_detail(session, parts[1])
            season_eps = [attach_user_data(uid, ep) for ep in episodes if ep["SeasonId"] == ParentId]
            return {"Items": season_eps, "TotalRecordCount": len(season_eps)}

    raw_pool = []
    if SearchTerm and SearchTerm.strip():
        q_clean = SearchTerm.strip()
        if len(q_clean) < 2:
            return {"Items": [], "TotalRecordCount": 0}
        ftype = ""
        if "Movie" in IncludeItemTypes or ParentId == MOVIES_VIEW_ID:
            ftype = "Movie"
        elif "Series" in IncludeItemTypes or ParentId == SERIES_VIEW_ID:
            ftype = "Series"
        elif "TvChannel" in IncludeItemTypes or ParentId == LIVETV_VIEW_ID:
            ftype = "TvChannel"
        hits = await asyncio.to_thread(db.search_fts, uid, q_clean, ftype, min(Limit * 3, 250))
        if not ftype and "Episode" not in IncludeItemTypes:
            hits = [h for h in hits if h.get("Type") in ("Series", "Movie", "TvChannel")] + [h for h in hits if h.get("Type") == "Episode"]
        hits = _apply_filters_and_sort(hits, apply_dedupe=True)[:Limit]
        return {"Items": [attach_user_data(uid, x) for x in hits], "TotalRecordCount": len(hits)}

    if False and SearchTerm:
        _aio.create_task(sync_user_to_sqlite(session))
        ftype = "Movie" if ("Movie" in IncludeItemTypes or ParentId == MOVIES_VIEW_ID) else (
                "Series" if ("Series" in IncludeItemTypes or ParentId == SERIES_VIEW_ID) else (
                "TvChannel" if ("TvChannel" in IncludeItemTypes or ParentId == LIVETV_VIEW_ID) else ""))
        hits = db.search_fts(uid, SearchTerm, item_type=ftype, limit=Limit)
        if hits:
            return {"Items": [attach_user_data(uid, x) for x in hits], "TotalRecordCount": len(hits)}
    elif (
        ParentId == siriusxm.MUSIC_VIEW_ID
        or ParentId.startswith(("sxmalb_", "sxmart_"))
        or (request.query_params.get("AlbumIds") or request.query_params.get("albumIds") or "").startswith("sxmalb_")
        or (request.query_params.get("ArtistIds") or request.query_params.get("artistIds") or "").startswith("sxmart_")
        or any(t in IncludeItemTypes for t in ("Audio", "MusicAlbum", "MusicArtist"))
    ):
        chans, _, _ = await fetch_dispatcharr_channels(session)
        sxm_chans = [c for c in chans if siriusxm.is_sxm_channel(c)]
        alb_filter = (request.query_params.get("AlbumIds") or request.query_params.get("albumIds") or "").strip()
        art_filter = (request.query_params.get("ArtistIds") or request.query_params.get("artistIds") or "").strip()
        if ParentId.startswith("sxmalb_"):
            alb_filter = ParentId
        elif ParentId.startswith("sxmart_"):
            art_filter = ParentId
        if alb_filter.startswith("sxmalb_"):
            target_live = f"live_{alb_filter.split('_', 1)[1]}"
            sxm_chans = [c for c in sxm_chans if c.get("Id") == target_live]
        np_map = await siriusxm.warm_now_playing(sxm_chans)
        inc_set = {t.strip() for t in IncludeItemTypes.split(",") if t.strip()}
        if inc_set == {"MusicAlbum"} and not alb_filter and not art_filter:
            built = [siriusxm.channel_to_album(c, SERVER_ID, np_map.get(c["Id"])) for c in sxm_chans]
        elif inc_set == {"MusicArtist"} and not alb_filter and not art_filter:
            built = siriusxm.channels_to_artists(sxm_chans, SERVER_ID, np_map)
        else:
            built = [siriusxm.channel_to_audio(c, SERVER_ID, np_map.get(c["Id"])) for c in sxm_chans]
            if art_filter.startswith("sxmart_"):
                built = [x for x in built if any(a.get("Id") == art_filter for a in (x.get("ArtistItems") or []))]
        sxm_items = _apply_filters_and_sort(built)
        page = sxm_items[StartIndex:StartIndex + Limit]
        return {"Items": [attach_user_data(uid, x) for x in page], "TotalRecordCount": len(sxm_items)}
    elif "BoxSet" in IncludeItemTypes and not ParentId:
        if _get_tmdb_key():
            asyncio.create_task(_ensure_top1000_type_cache(uid, "Movie"))
            asyncio.create_task(_ensure_top1000_type_cache(uid, "Series"))
            m_ids = ((_CURATED_400_MEM.get(f"{uid}:Movie") or {}).get("ids") or [])
            s_ids = ((_CURATED_400_MEM.get(f"{uid}:Series") or {}).get("ids") or [])
            cols = [
                {
                    "Name": "Top TMDB Movies",
                    "ServerId": SERVER_ID,
                    "Id": "col_tmdb_top1000_movies",
                    "Type": "BoxSet",
                    "IsFolder": True,
                    "Overview": "Top 1,000 movies on TMDB with 400+ reviews matched to your library.",
                    "ChildCount": len(m_ids) or 1000,
                    **({"ImageTags": {"Primary": "poster"}, "_FirstItemId": m_ids[0]} if m_ids else {})
                },
                {
                    "Name": "Top TMDB Shows",
                    "ServerId": SERVER_ID,
                    "Id": "col_tmdb_top1000_shows",
                    "Type": "BoxSet",
                    "IsFolder": True,
                    "Overview": "Top 1,000 TV shows on TMDB with 400+ reviews matched to your library.",
                    "ChildCount": len(s_ids) or 1000,
                    **({"ImageTags": {"Primary": "poster"}, "_FirstItemId": s_ids[0]} if s_ids else {})
                }
            ]
            return {"Items": [attach_user_data(uid, c) for c in cols], "TotalRecordCount": len(cols)}
        return {"Items": [], "TotalRecordCount": 0}
    elif ParentId in ("col_tmdb_top1000_movies", "col_tmdb_top1000_shows", TOP_MOVIES_VIEW_ID, TOP_SERIES_VIEW_ID):
        mtype_c = "Movie" if ParentId in ("col_tmdb_top1000_movies", TOP_MOVIES_VIEW_ID) else "Series"
        top_items = await _get_top1000_type_items(session, uid, mtype_c)
        top_items = _apply_filters_and_sort(top_items, apply_dedupe=False)
        page = top_items[StartIndex:StartIndex + Limit]
        return {"Items": [attach_user_data(uid, x) for x in page], "TotalRecordCount": len(top_items)}
    elif any(t in (IncludeItemTypes or "").split(",") for t in ("Movie", "Series")) or ParentId in (MOVIES_VIEW_ID, SERIES_VIEW_ID):
        inc_types = {t.strip() for t in (IncludeItemTypes or "").split(",") if t.strip()}
        if ParentId == MOVIES_VIEW_ID:
            want_movies = True
            want_series = False
        elif ParentId == SERIES_VIEW_ID:
            want_movies = False
            want_series = True
        else:
            want_movies = not inc_types or "Movie" in inc_types
            want_series = not inc_types or "Series" in inc_types
        raw_pool = []
        if want_movies:
            m_items, _ = await fetch_dispatcharr_vod(session)
            raw_pool.extend(m_items)
        if want_series:
            s_items, _ = await fetch_dispatcharr_series(session)
            raw_pool.extend(s_items)
    elif "TvChannel" in IncludeItemTypes or ParentId == LIVETV_VIEW_ID:
        items, _, _ = await fetch_dispatcharr_channels(session)
        if SearchTerm:
            q = SearchTerm.strip().lower()
            items = [c for c in items if q in c.get("Name", "").lower()]
        return {"Items": items[StartIndex:StartIndex + Limit], "TotalRecordCount": len(items)}
    elif "Episode" in IncludeItemTypes and "IsPlayed" in Filters:
        p_eps = db.get_played_episodes(uid, limit=max(Limit, 100))
        return {"Items": p_eps[:Limit], "TotalRecordCount": len(p_eps)}
    elif "IsFavorite" in (Filters or "") or IsFavorite.lower() == "true":
        u_pb = _get_pb_mem().get(uid, {})
        fav_ids = [iid for iid, st_f in u_pb.items() if isinstance(st_f, dict) and st_f.get("IsFavorite")]
        raw_pool = []
        for iid in fav_ids:
            it_f = db.get_item_by_id(uid, iid)
            if not it_f:
                it_f = _find_item_any_cache(uid, iid)
            if not it_f and iid.startswith(("sxm_", "sxmalb_")):
                try:
                    sid = iid.split("~", 1)[0].split("_", 1)[1]
                    chans, _, _ = await fetch_dispatcharr_channels(session)
                    ch = next((c for c in chans if c.get("Id") == f"live_{sid}"), None)
                    if ch:
                        np = await siriusxm.get_now_playing(ch.get("Name") or "", ch.get("ChannelNumber") or "")
                        it_f = siriusxm.channel_to_album(ch, SERVER_ID, np) if iid.startswith("sxmalb_") else siriusxm.channel_to_audio(ch, SERVER_ID, np)
                        it_f["Id"] = iid
                        it_f = attach_user_data(uid, it_f)
                except Exception:
                    pass
            if it_f:
                raw_pool.append(it_f)
        if IncludeItemTypes:
            wanted_types = {t.strip() for t in IncludeItemTypes.split(",") if t.strip()}
            raw_pool = [x for x in raw_pool if x.get("Type") in wanted_types]

    if not raw_pool:
        return {"Items": [], "TotalRecordCount": 0}

    is_fav_req = ("IsFavorite" in (Filters or "") or IsFavorite.lower() == "true")
    _g_cfg = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG)
    MAX_LIB = int(_g_cfg.get("maxLibraryItems") or os.getenv("MAX_LIBRARY_ITEMS", "500"))
    _ua_m = ((request.headers.get("X-Emby-Authorization") or request.headers.get("Authorization") or "") + " " + (request.headers.get("User-Agent") or "")).lower()
    if ("mobile" in _ua_m or "iphone" in _ua_m or "ipad" in _ua_m or ("android" in _ua_m and "tv" not in _ua_m)) and MAX_LIB > 1500:
        MAX_LIB = 1500
    req_gids_k = (request.query_params.get("GenreIds") or request.query_params.get("genreIds") or "").strip()
    req_gens_k = (request.query_params.get("Genres") or request.query_params.get("genres") or "").strip()
    p_key = (
        uid, ParentId, IncludeItemTypes, Filters, IsFavorite,
        SortBy, SortOrder, NameStartsWith, NameStartsWithOrGreater,
        req_gids_k, req_gens_k, MAX_LIB, len(raw_pool)
    )
    p_cache = getattr(app.state, "lib_pool_cache", None)
    if not isinstance(p_cache, dict):
        p_cache = {}
        app.state.lib_pool_cache = p_cache
    c_hit = p_cache.get(p_key)
    if c_hit and (time.time() - c_hit["ts"]) < 300:
        raw_pool = c_hit["pool"]
    else:
        def _build_curated_pool(pool_src):
            deduped = _apply_filters_and_sort(pool_src, True)
            if not SearchTerm and not is_fav_req and MAX_LIB > 0 and len(deduped) > MAX_LIB:
                ranked = sorted(
                    deduped,
                    key=lambda x: (
                        1 if str((x.get("ProviderIds") or {}).get("Tmdb") or "").strip() else 0,
                        float(x.get("CommunityRating") or x.get("CriticRating") or 0.0),
                        int(x.get("ProductionYear") or 0),
                        str(x.get("DateCreated") or "")
                    ),
                    reverse=True
                )[:MAX_LIB]
                return _apply_filters_and_sort(ranked, False)
            return deduped
        raw_pool = await asyncio.to_thread(_build_curated_pool, raw_pool)
        p_cache[p_key] = {"ts": time.time(), "pool": raw_pool}
    total = len(raw_pool)
    page = raw_pool[StartIndex:StartIndex + Limit]
    req_fields = request.query_params.get("Fields") or ""
    slim_items = []
    for x in page:
        it_u = attach_user_data(uid, x)
        if "Overview" not in req_fields:
            it_u.pop("Overview", None)
        if "People" not in req_fields:
            it_u.pop("People", None)
        slim_items.append(it_u)

    return {"Items": slim_items, "TotalRecordCount": total}

_CURATED_400_FILE = "/data/curated_tmdb_top.json"
_CURATED_400_MEM = load_json(_CURATED_400_FILE)
_CURATED_400_RUNNING = set()

def _get_tmdb_top_settings() -> tuple[int, int]:
    g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG)
    return max(10, int(g.get("tmdbMinVotes") or 400)), max(50, int(g.get("tmdbTopLimit") or 1000))

async def _refresh_top1000_type(uid: str, mtype: str):
    key_t = f"{uid}:{mtype}"
    if key_t in _CURATED_400_RUNNING or not _get_tmdb_key():
        return
    _CURATED_400_RUNNING.add(key_t)
    try:
        min_v, lim_v = _get_tmdb_top_settings()
        max_pg = min(250, max(90, (lim_v // 10) + 20))
        ep = "discover/tv" if mtype == "Series" else "discover/movie"
        matched_ids = []
        seen_ids = set()
        for sort_mode in ("vote_average.desc", "popularity.desc"):
            for pg in range(1, max_pg + 1):
                if len(matched_ids) >= lim_v:
                    break
                data = await _tmdb_get(ep, {"vote_count.gte": min_v, "sort_by": sort_mode, "page": pg})
                rows = (data or {}).get("results") or []
                if not rows:
                    break
                to_chk, tids_pg = [], []
                for r in rows:
                    tid_s = str(int(r.get("id") or 0))
                    if not tid_s or tid_s == "0":
                        continue
                    rel_r = r.get("release_date") or r.get("first_air_date") or ""
                    yr_r = int(rel_r[:4]) if len(rel_r) >= 4 and rel_r[:4].isdigit() else None
                    to_chk.append((mtype, tid_s, r.get("title") or r.get("name") or "", yr_r, r.get("backdrop_path") or "", r.get("original_title") or r.get("original_name") or ""))
                    tids_pg.append(tid_s)
                await asyncio.to_thread(_match_tmdb_batch_sync, uid, to_chk)
                for tid_s in tids_pg:
                    lid = _TMDB_MATCH_CACHE.get(f"{uid}:{mtype}:{tid_s}")
                    if lid and lid not in seen_ids:
                        seen_ids.add(lid)
                        matched_ids.append(lid)
                        if len(matched_ids) >= lim_v:
                            break
                await asyncio.sleep(0.15)
        if matched_ids:
            _CURATED_400_MEM[key_t] = {"ts": time.time(), "min_votes": min_v, "limit": lim_v, "ids": matched_ids}
            save_json(_CURATED_400_FILE, _CURATED_400_MEM)
            print(f"[TOP 1000 {mtype.upper()}] Cached {len(matched_ids)} TMDB (400+ votes) items!")
    except Exception as ex:
        print(f"[TOP 1000 {mtype.upper()} WARN] {ex}")
    finally:
        _CURATED_400_RUNNING.discard(key_t)

async def _ensure_top1000_type_cache(uid: str, mtype: str):
    ent = _CURATED_400_MEM.get(f"{uid}:{mtype}")
    if not isinstance(ent, dict) or not ent.get("ids") or (ent.get("min_votes"), ent.get("limit")) != _get_tmdb_top_settings() or (time.time() - float(ent.get("ts") or 0)) > 86400:
        asyncio.create_task(_refresh_top1000_type(uid, mtype))

async def _get_top1000_type_items(session: dict, uid: str, mtype: str) -> list:
    key_t = f"{uid}:{mtype}"
    ent = _CURATED_400_MEM.get(key_t)
    if not isinstance(ent, dict) or not ent.get("ids"):
        await _refresh_top1000_type(uid, mtype)
        ent = _CURATED_400_MEM.get(key_t) or {}
    elif (time.time() - float(ent.get("ts") or 0)) > 86400:
        asyncio.create_task(_refresh_top1000_type(uid, mtype))
    _, pool_by_id = await (fetch_dispatcharr_vod(session) if mtype == "Movie" else fetch_dispatcharr_series(session))
    return [pool_by_id[iid] for iid in (ent.get("ids") or [])[:_get_tmdb_top_settings()[1]] if iid in pool_by_id]

async def _enrich_item_full_tmdb(uid: str, raw_it: dict, media_type: str):
    if raw_it.get("_TmdbFull") or not _get_tmdb_key():
        return
    tid = str((raw_it.get("ProviderIds") or {}).get("Tmdb") or "")
    if not tid:
        hit = await _tmdb_best_match(media_type, raw_it.get("Name") or "", raw_it.get("ProductionYear"))
        if hit:
            tid = str(hit.get("id") or "")
            raw_it.setdefault("ProviderIds", {})["Tmdb"] = tid
            if hit.get("backdrop_path") and not raw_it.get("_TmdbBackdropUrl"):
                raw_it["_TmdbBackdropUrl"] = "https://" + "image." + "tmdb.org" + f"/t/p/w1280{hit['backdrop_path']}"
            if hit.get("overview") and not raw_it.get("Overview"):
                raw_it["Overview"] = hit["overview"]
            if hit.get("vote_average") and not raw_it.get("CommunityRating"):
                raw_it["CommunityRating"] = round(float(hit["vote_average"]), 1)
    if not tid:
        return
    det = await _tmdb_get(f"{media_type}/{tid}", {"append_to_response": "credits,release_dates,content_ratings"})
    if not isinstance(det, dict):
        return
    if det.get("overview"):
        raw_it["Overview"] = det["overview"]
    raw_it["Taglines"] = [det["tagline"]] if det.get("tagline") else []
    if det.get("vote_average"):
        raw_it["CommunityRating"] = round(float(det["vote_average"]), 1)
    if det.get("backdrop_path"):
        raw_it["_TmdbBackdropUrl"] = "https://" + "image." + "tmdb.org" + f"/t/p/w1280{det['backdrop_path']}"
    genres = [g.get("name") for g in (det.get("genres") or []) if g.get("name")]
    if genres:
        raw_it["Genres"] = genres
        raw_it["GenreItems"] = [{"Name": g, "Id": f"genre_{g.lower().replace(' ', '_').replace('&', 'and')}"} for g in genres]
    studios = [{"Name": s["name"], "Id": str(s.get("id") or s["name"])} for s in (det.get("production_companies") or [])[:5] if s.get("name")]
    if studios:
        raw_it["Studios"] = studios
    rt_min = det.get("runtime") or (next(iter(det.get("episode_run_time") or []), None))
    if rt_min and int(rt_min) > 0:
        raw_it["RunTimeTicks"] = int(rt_min) * 60 * 10_000_000
    people = []
    cred = det.get("credits") or {}
    for c in (cred.get("cast") or [])[:20]:
        if c.get("name"):
            p_obj = {"Name": c["name"], "Id": f"person_{c.get('id', c['name'])}", "Role": c.get("character") or "", "Type": "Actor"}
            if c.get("profile_path"):
                p_obj["PrimaryImageTag"] = c["profile_path"]
            people.append(p_obj)
    for cr in (cred.get("crew") or []):
        job = (cr.get("job") or "").lower()
        if cr.get("name") and job in ("director", "writer", "screenplay", "creator"):
            ptype = "Director" if job == "director" else "Writer"
            if not any(x["Name"] == cr["name"] and x["Type"] == ptype for x in people):
                people.append({"Name": cr["name"], "Id": f"person_{cr.get('id', cr['name'])}", "Role": cr.get("job") or ptype, "Type": ptype})
    if people:
        raw_it["People"] = people
    raw_it["_TmdbFull"] = True
    try:
        db.upsert_single_item(uid, raw_it)
    except Exception:
        pass

def _attach_episode_chapters(session: dict, uid: str, ep_item: dict) -> dict:
    eid = ep_item.get("Id", "")
    if not eid.startswith("ep_"):
        return ep_item
    if eid not in _CREDITS_MEM and eid not in _CREDITS_SCANNING:
        asyncio.create_task(_bg_detect_episode_credits(session, eid))
    rt = _resolve_item_runtime_ticks(uid, eid, ep_item)
    start_t = 0
    c_ent = _CREDITS_MEM.get(eid)
    if isinstance(c_ent, dict) and c_ent.get("start_s") is not None:
        start_t = int(float(c_ent["start_s"]) * 10_000_000)
        if c_ent.get("dur_s"):
            rt = int(float(c_ent["dur_s"]) * 10_000_000)
    else:
        g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG)
        outro_s = int(g.get("nextUpOutroSeconds") if g.get("nextUpOutroSeconds") is not None else 45)
        if outro_s > 0 and rt > 0:
            start_t = max(0, rt - (outro_s * 10_000_000))
    if start_t > 0:
        ep_item["Chapters"] = [
            {"StartPositionTicks": 0, "Name": "Episode"},
            {"StartPositionTicks": start_t, "Name": "Credits"}
        ]
    return ep_item

@app.get("/Users/{user_id}/Items/{item_id}")
@app.get("/Items/{item_id}")
async def get_single_item(request: Request, item_id: str, user_id: str = ""):
    session = get_session(request)
    uid = session["user_id"]

    # Auto-resolve TMDB IDs to in-library items
    if item_id.startswith("tmdb_") or (item_id.isdigit() and len(item_id) >= 4):
        clean_tid = re.sub(r"^tmdb_(?:movie_|tv_)?", "", item_id)
        local_match, _ = await _match_tmdb_to_library(uid, clean_tid, "movie")
        if not local_match:
            local_match, _ = await _match_tmdb_to_library(uid, clean_tid, "tv")
        if local_match:
            item_id = local_match

    if item_id.startswith("rec_"):
        rec_obj = await dvr.get_single_recording(request, item_id)
        if rec_obj:
            return rec_obj

    if item_id.startswith("timer_"):
        t_obj = await dvr.get_single_timer(request, item_id)
        if t_obj:
            return t_obj

    if item_id == LIVETV_VIEW_ID:
        return {"Name": "Live TV", "ServerId": SERVER_ID, "Id": LIVETV_VIEW_ID, "Type": "CollectionFolder", "CollectionType": "livetv", "IsFolder": True}
    if item_id == MOVIES_VIEW_ID:
        return {"Name": "Movies", "ServerId": SERVER_ID, "Id": MOVIES_VIEW_ID, "Type": "CollectionFolder", "CollectionType": "movies", "IsFolder": True}
    if item_id == SERIES_VIEW_ID:
        return {"Name": "Shows", "ServerId": SERVER_ID, "Id": SERIES_VIEW_ID, "Type": "CollectionFolder", "CollectionType": "tvshows", "IsFolder": True}
    if item_id in ("col_tmdb_top1000_movies", "col_tmdb_top1000_shows", TOP_MOVIES_VIEW_ID, TOP_SERIES_VIEW_ID):
        is_m = item_id in ("col_tmdb_top1000_movies", TOP_MOVIES_VIEW_ID)
        is_view = item_id in (TOP_MOVIES_VIEW_ID, TOP_SERIES_VIEW_ID)
        return {
            "Name": "Top TMDB Movies" if is_m else "Top TMDB Shows",
            "ServerId": SERVER_ID,
            "Id": item_id,
            "Type": "CollectionFolder" if is_view else "BoxSet",
            **({"CollectionType": "movies" if is_m else "tvshows"} if is_view else {}),
            "IsFolder": True,
            "Overview": f"Top 1,000 {'movies' if is_m else 'TV shows'} on TMDB with 400+ reviews matched to your library."
        }
    if item_id == siriusxm.MUSIC_VIEW_ID:
        return {"Name": "SiriusXM", "ServerId": SERVER_ID, "Id": siriusxm.MUSIC_VIEW_ID, "Type": "CollectionFolder", "CollectionType": "music", "IsFolder": True}
    if item_id.startswith(("sxm_", "sxmalb_")):
        base_id = item_id.split("~", 1)[0]
        sid = base_id.split("_", 1)[1]
        chans, _, _ = await fetch_dispatcharr_channels(session)
        ch = next((c for c in chans if c.get("Id") == f"live_{sid}"), None)
        if ch:
            np = await siriusxm.get_now_playing(ch.get("Name") or "", ch.get("ChannelNumber") or "")
            obj = siriusxm.channel_to_album(ch, SERVER_ID, np) if item_id.startswith("sxmalb_") else siriusxm.channel_to_audio(ch, SERVER_ID, np)
            obj["Id"] = item_id
            res_obj = attach_user_data(uid, obj)
            if "~" in item_id:
                res_obj["UserData"] = get_user_item_state(uid, base_id)
            return res_obj

    if item_id.startswith("vodcat_"):
        cid = item_id.replace("vodcat_", "")
        await fetch_dispatcharr_vod(session)
        cats = VOD_CACHE.get(session["username"], {}).get("cats", [])
        cname = next((c.get("category_name") for c in cats if str(c.get("category_id")) == cid), "Movies")
        return {"Name": cname, "ServerId": SERVER_ID, "Id": item_id, "Type": "Folder", "IsFolder": True}

    if item_id.startswith("sercat_"):
        cid = item_id.replace("sercat_", "")
        await fetch_dispatcharr_series(session)
        cats = SERIES_CACHE.get(session["username"], {}).get("cats", [])
        cname = next((c.get("category_name") for c in cats if str(c.get("category_id")) == cid), "Shows")
        return {"Name": cname, "ServerId": SERVER_ID, "Id": item_id, "Type": "Folder", "IsFolder": True}

    if item_id.startswith("vod_"):
        _, vod_by_id = await fetch_dispatcharr_vod(session)
        if item_id in vod_by_id:
            raw_v = vod_by_id[item_id]
            await _enrich_item_full_tmdb(uid, raw_v, "movie")
            it = attach_user_data(uid, raw_v)
            ms = await build_media_sources(request, session, item_id)
            it["MediaSources"] = ms
            it["MediaStreams"] = ms[0].get("MediaStreams", [])
            it["HasSubtitles"] = True
            return it

    if item_id.startswith("series_"):
        _, series_by_id = await fetch_dispatcharr_series(session)
        if item_id in series_by_id:
            raw_s = series_by_id[item_id]
            await _enrich_item_full_tmdb(uid, raw_s, "tv")
            return attach_user_data(uid, raw_s)

    if item_id.startswith("season_") or item_id.startswith("ep_"):
        for cached in SERIES_INFO_CACHE.values():
            if item_id in cached["by_id"]:
                it = attach_user_data(uid, cached["by_id"][item_id])
                if item_id.startswith("ep_"):
                    ms = await build_media_sources(request, session, item_id)
                    it["MediaSources"] = ms
                    it["MediaStreams"] = ms[0].get("MediaStreams", [])
                    it["HasSubtitles"] = True
                    _attach_episode_chapters(session, uid, it)
                return it
        conn = db.get_conn()
        row = conn.execute("SELECT data_json FROM items WHERE user_id=? AND id=?", (uid, item_id)).fetchone()
        conn.close()
        if row:
            saved_it = json.loads(row["data_json"])
            sid = saved_it.get("SeriesId", "")
            if sid.startswith("series_"):
                try:
                    await fetch_series_detail(session, sid.replace("series_", ""))
                    for cached in SERIES_INFO_CACHE.values():
                        if item_id in cached["by_id"]:
                            it_c = attach_user_data(uid, cached["by_id"][item_id])
                            return _attach_episode_chapters(session, uid, it_c) if item_id.startswith("ep_") else it_c
                except Exception:
                    pass
            it = attach_user_data(uid, saved_it)
            if item_id.startswith("ep_"):
                ms = await build_media_sources(request, session, item_id)
                it["MediaSources"] = ms
                if ms:
                    it["MediaStreams"] = next(iter(ms)).get("MediaStreams", [])
                it["HasSubtitles"] = True
                _attach_episode_chapters(session, uid, it)
            return it

    channels, _, prog_by_id = await fetch_dispatcharr_channels(session)
    if item_id in prog_by_id:
        tmap = await dvr.get_active_timer_maps(session["user_id"])
        return dvr.annotate_program_timer(prog_by_id[item_id], tmap)
    for c in channels:
        if c["Id"] == item_id:
            return c

    return {
        "Name": "Item",
        "ServerId": SERVER_ID,
        "Id": item_id,
        "Type": "Video",
        "MediaType": "Video"
    }

# ---------------------------------------------------------
# 6. STREAM PLAYBACK URL & PROXY ENDPOINTS (LIVE + VOD)
# ---------------------------------------------------------
async def build_media_sources(request: Request, session: dict, item_id: str):
    token_q = extract_token(request) or ""

    async def _probe_embedded_subs(url_val: str, item_id_val: str):
        cache = getattr(app.state, "embed_sub_cache", None)
        if cache is None:
            cache = {}
            app.state.embed_sub_cache = cache
        if item_id_val in cache:
            return cache.get(item_id_val)
        found = []
        try:
            async with httpx.AsyncClient(timeout=4.5, follow_redirects=True) as cl:
                r = await cl.get(url_val, headers={"Range": "bytes=0-262143"})
                hdr = r.content
            v_tags = []
            for sig_v, v_name in [(b"V_MPEGH/ISO/HEVC", "HEVC"), (b"hev1", "HEVC"), (b"hvc1", "HEVC"), (b"V_MPEG4/ISO/AVC", "H264"), (b"avc1", "H264"), (b"V_MPEG2", "MPEG2"), (b"V_MS/VFW/FOURCC", "MPEG2"), (b"V_AV1", "AV1"), (b"av01", "AV1"), (b"V_VP9", "VP9")]:
                if sig_v in hdr and v_name not in v_tags:
                    v_tags.append(v_name)
                    break
            res_lbl = ""
            for pat_d in (
                b"\xb0[\x81\x82]([\x00-\x1f][\x00-\xff])\xba[\x81\x82]([\x00-\x1f][\x00-\xff])",
                b"\xba[\x81\x82]([\x00-\x1f][\x00-\xff])\xb0[\x81\x82]([\x00-\x1f][\x00-\xff])",
            ):
                for m_dim in re.finditer(pat_d, hdr):
                    d1 = int.from_bytes(m_dim.group(1), "big")
                    d2 = int.from_bytes(m_dim.group(2), "big")
                    w_px, h_px = (d1, d2) if pat_d.startswith(b"\xb0") else (d2, d1)
                    if 240 <= h_px <= 4320 and 320 <= w_px <= 7680:
                        res_lbl = "4K" if (h_px >= 2000 or w_px >= 3800) else ("1080P" if h_px >= 1000 else ("720P" if h_px >= 700 else f"{h_px}P"))
                        break
                if res_lbl:
                    break
            if res_lbl:
                v_tags.insert(0, res_lbl)
            vcache = getattr(app.state, "vid_meta_cache", None)
            if vcache is None:
                vcache = {}
                app.state.vid_meta_cache = vcache
            ac_name = "aac"
            for sig_a, a_lbl in [(b"A_EAC3", "eac3"), (b"ec-3", "eac3"), (b"A_AC3", "ac3"), (b"ac-3", "ac3"), (b"A_DTS", "dts"), (b"A_TRUEHD", "truehd")]:
                if sig_a in hdr:
                    ac_name = a_lbl
                    break
            vcache[item_id_val] = v_tags
            acache = getattr(app.state, "aud_meta_cache", None)
            if acache is None:
                acache = {}
                app.state.aud_meta_cache = acache
            acache[item_id_val] = ac_name
            codec_map = [
                (b"S_TEXT/UTF8", "subrip", "SRT"),
                (b"S_TEXT/ASS", "ass", "ASS"),
                (b"S_TEXT/SSA", "ssa", "SSA"),
                (b"S_HDMV/PGS", "pgssub", "PGS"),
                (b"tx3g", "mov_text", "Timed Text"),
            ]
            idx_n = 2
            for sig, cname, short_fmt in codec_map:
                pos = 0
                while True:
                    hit = hdr.find(sig, pos)
                    if hit == -1 or idx_n > 15:
                        break
                    pos = hit + len(sig)
                    t_start = hdr.rfind(b"\xae", max(0, hit - 110), hit)
                    if t_start == -1:
                        t_start = max(0, hit - 60)
                    t_end = hdr.find(b"\xae", hit + len(sig), min(len(hdr), hit + 130))
                    if t_end == -1:
                        t_end = min(len(hdr), hit + 110)
                    win = hdr[t_start:t_end]

                    lang_code = "eng"
                    lpos = win.find(b"\x22\xb5\x9c")
                    if lpos != -1 and lpos + 4 < len(win):
                        sz = win[lpos + 3] & 0x7F
                        if 2 <= sz <= 8 and lpos + 4 + sz <= len(win):
                            raw_l = win[lpos + 4:lpos + 4 + sz].decode("ascii", "ignore").strip("\x00 ").lower()
                            if raw_l.isalpha():
                                lang_code = raw_l

                    tname = ""
                    npos = win.find(b"\x53\x6e")
                    if npos != -1 and npos + 3 < len(win):
                        sz = win[npos + 2] & 0x7F
                        if 1 <= sz <= 60 and npos + 3 + sz <= len(win):
                            tname = win[npos + 3:npos + 3 + sz].decode("utf-8", "ignore").strip("\x00 ")

                    disp = f"{tname} ({short_fmt})" if tname else f"{short_fmt} #{idx_n - 1}"
                    found.append({"Type": "Subtitle", "Codec": cname, "Index": idx_n, "Language": lang_code, "DisplayTitle": disp, "IsDefault": False, "IsForced": False, "IsExternal": False, "DeliveryMethod": "Embed", "DeliveryUrl": f"/Videos/{item_id_val}/{item_id_val}/Subtitles/{idx_n}/0/Stream.vtt?api_key={token_q}"})
                    idx_n += 1
        except Exception as ex:
            print(f"[SUB PROBE WARN] {item_id_val}: {ex}")
        if hdr:
            cache[item_id_val] = found
        return found

    async def _streams_with_subs(item_id_val: str, url_val: str = "", saved_sub_idx: int = -1):
        det_ac = getattr(app.state, "aud_meta_cache", {}).get(item_id_val, "aac")
        base = [
            {"Type": "Video", "Codec": "h264", "Index": 0},
            {"Type": "Audio", "Codec": det_ac, "Index": 1}
        ]
        if url_val and "/playbackinfo" in request.url.path.lower():
            base.extend(await _probe_embedded_subs(url_val, item_id_val))
        for es in getattr(app.state, "ext_subs", {}).get(item_id_val, []):
            sc = dict(es)
            idx_v = sc.get("Index", 50)
            sc["IsDefault"] = False
            sc["DeliveryUrl"] = f"/Videos/{item_id_val}/{item_id_val}/Subtitles/{idx_v}/0/Stream.vtt?api_key={token_q}"
            base.append(sc)
        def_idx = -1
        if saved_sub_idx is not None and saved_sub_idx >= 0:
            for s in base:
                if s.get("Type") == "Subtitle":
                    if s.get("Index") == saved_sub_idx:
                        s["IsDefault"] = True
                        def_idx = saved_sub_idx
                    else:
                        s["IsDefault"] = False
        else:
            for s in base:
                if s.get("Type") == "Subtitle":
                    s["IsDefault"] = False
        return base, def_idx

    _ua_low = ((request.headers.get("X-Emby-Authorization") or request.headers.get("Authorization") or "") + " " + (request.headers.get("User-Agent") or "")).lower()
    def _needs_fmp4_aac(ext_val: str, ac_val: str) -> bool:
        ext_l = (ext_val or "").lower()
        ac_l = (ac_val or "").lower()
        if any(k in _ua_low for k in ("roku", "appletv", "apple tv", "tvos")):
            return ext_l == "mkv" or ac_l in ("dts", "truehd")
        if any(k in _ua_low for k in ("tizen", "samsung", "webos", "netcast", "lg")):
            return ac_l in ("dts", "truehd")
        is_mob_or_web = (
            "mobile" in _ua_low or "iphone" in _ua_low or "ipad" in _ua_low
            or ("android" in _ua_low and "tv" not in _ua_low)
            or ("jellyfin-web" in _ua_low and "electron" not in _ua_low)
        )
        v_list_chk = getattr(app.state, "vid_meta_cache", {}).get(item_id, [])
        has_legacy_vid = any(x in ("MPEG2", "VC1", "MPEG4") for x in v_list_chk)
        return is_mob_or_web and has_legacy_vid

    if item_id.startswith("vod_"):
        vid = item_id.replace("vod_", "")
        _, vod_by_id = await fetch_dispatcharr_vod(session)
        ext = vod_by_id.get(item_id, {}).get("_ContainerExt", "mp4")
        direct_url = f"{DISPATCHARR_URL}/movie/{session['username']}/{session['password']}/{vid}.{ext}"
        proxy_path = f"/proxy/vod/{vid}.{ext}?api_key={token_q}"
        u_st_vod = get_user_item_state(session.get("user_id", ""), item_id)
        is_res_vod = (int(u_st_vod.get("PlaybackPositionTicks") or 0) > 0 and not u_st_vod.get("Played"))
        target_sub_vod = int(u_st_vod.get("SubtitleStreamIndex", -1)) if is_res_vod else -1
        m_streams, def_sub = await _streams_with_subs(item_id, direct_url, target_sub_vod)
        ac_det = getattr(app.state, "aud_meta_cache", {}).get(item_id, "aac")
        need_aac = _needs_fmp4_aac(ext, ac_det)
        print(f"[PLAYBACK VOD] item={item_id} audio={ac_det} remux_aac={need_aac} -> Direct={direct_url}")
        v_src = {
            "Protocol": "Http",
            "Id": item_id,
            "Path": direct_url,
            "Type": "Default",
            "Container": ext,
            "IsRemote": False,
            "SupportsDirectPlay": (not need_aac),
            "SupportsDirectStream": (not need_aac),
            "SupportsTranscoding": need_aac,
            "DirectStreamUrl": proxy_path,
            "DefaultSubtitleStreamIndex": def_sub,
            "MediaStreams": m_streams
        }
        if need_aac:
            _st_q = getattr(request.state, "start_ticks", "") or request.query_params.get("StartTimeTicks") or request.query_params.get("startTimeTicks") or ""
            _st_param = f"&StartTimeTicks={_st_q}" if _st_q and str(_st_q) != "0" else ""
            v_src["TranscodingUrl"] = f"/Videos/{item_id}/master.m3u8?MediaSourceId={item_id}&remux_aac=1{_st_param}&api_key={token_q}"
            v_src["TranscodingSubProtocol"] = "hls"
            v_src["TranscodingContainer"] = "ts"
        return [v_src]

    if item_id.startswith("ep_"):
        ep_meta = db.get_item_by_id(session["user_id"], item_id) or {}
        for cached in SERIES_INFO_CACHE.values():
            if item_id in cached["by_id"]:
                ep_meta = cached["by_id"][item_id]
                break
        alts = ep_meta.get("_AltSources") or [{"id": item_id, "eid": item_id.replace("ep_", ""), "ext": ep_meta.get("_ContainerExt", "mp4"), "label": "Default"}]
        sources = []
        for idx_a, alt in enumerate(alts):
            a_id = alt["id"]
            a_eid = alt["eid"]
            a_ext = alt.get("ext") or "mp4"
            direct_url = f"{DISPATCHARR_URL}/series/{session['username']}/{session['password']}/{a_eid}.{a_ext}"
            proxy_path = f"/proxy/series/{a_eid}.{a_ext}?api_key={token_q}"
            if idx_a == 0:
                print(f"[PLAYBACK EPISODE] item={a_id} -> Direct={direct_url}")
            u_st_ep = get_user_item_state(session.get("user_id", ""), a_id)
            is_res_ep = (int(u_st_ep.get("PlaybackPositionTicks") or 0) > 0 and not u_st_ep.get("Played"))
            target_sub_ep = int(u_st_ep.get("SubtitleStreamIndex", -1)) if is_res_ep else -1
            subs_info = await _streams_with_subs(a_id, direct_url, target_sub_ep)
            v_tags = getattr(app.state, "vid_meta_cache", {}).get(a_id) or []
            src_name = alt.get("label") or f"Version {idx_a + 1}"
            if v_tags:
                extra_t = [t for t in v_tags if t not in src_name.upper()]
                if extra_t:
                    if src_name.endswith("]"):
                        src_name = src_name[:-1] + " • " + " • ".join(extra_t) + "]"
                    else:
                        src_name = f"{src_name} [{' • '.join(extra_t)}]"
            ac_det_ep = getattr(app.state, "aud_meta_cache", {}).get(a_id, "aac")
            need_aac_ep = _needs_fmp4_aac(a_ext, ac_det_ep)
            ep_s = {
                "Protocol": "Http",
                "Id": a_id,
                "Name": src_name,
                "Path": direct_url,
                "Type": "Default",
                "Container": a_ext,
                "IsRemote": False,
                "SupportsDirectPlay": (not need_aac_ep),
                "SupportsDirectStream": (not need_aac_ep),
                "SupportsTranscoding": need_aac_ep,
                "DirectStreamUrl": proxy_path,
                "DefaultSubtitleStreamIndex": subs_info[1],
                "MediaStreams": subs_info[0]
            }
            if need_aac_ep:
                _st_qe = getattr(request.state, "start_ticks", "") or request.query_params.get("StartTimeTicks") or request.query_params.get("startTimeTicks") or ""
                _st_parame = f"&StartTimeTicks={_st_qe}" if _st_qe and str(_st_qe) != "0" else ""
                ep_s["TranscodingUrl"] = f"/Videos/{a_id}/master.m3u8?MediaSourceId={a_id}&remux_aac=1{_st_parame}&api_key={token_q}"
                ep_s["TranscodingSubProtocol"] = "hls"
                ep_s["TranscodingContainer"] = "ts"
            sources.append(ep_s)
        _auth_ua = ((request.headers.get("X-Emby-Authorization") or request.headers.get("Authorization") or "") + " " + (request.headers.get("User-Agent") or "")).lower()
        _is_mob = ("mobile" in _auth_ua or "iphone" in _auth_ua or "ipad" in _auth_ua or ("android" in _auth_ua and "tv" not in _auth_ua))
        def _ver_rank(s_obj):
            nm = (s_obj.get("Name") or "").upper()
            res_sc = 4 if ("4K" in nm or "2160P" in nm or "UHD" in nm) else (3 if ("1080P" in nm or "FHD" in nm) else (2 if ("720P" in nm or "HD" in nm) else (1 if "480P" in nm else 0)))
            cod_sc = 2 if ("AV1" in nm or "HEVC" in nm or "H265" in nm) else (1 if ("H264" in nm or "AVC" in nm) else 0)
            if _is_mob:
                mob_res = res_sc if res_sc > 0 else 5
                return (mob_res, cod_sc)
            return (res_sc, cod_sc)
        sources.sort(key=_ver_rank, reverse=(not _is_mob))
        return sources

    if item_id.startswith(("sxm_", "sxmalb_")):
        sxm_id = item_id if item_id.startswith("sxm_") else f"sxm_{item_id.split('~', 1)[0].split('_', 1)[1]}"
        au = f"/Audio/{sxm_id}/stream.aac?api_key={token_q}"
        return [{"Protocol": "Http", "Id": sxm_id, "Path": au, "Type": "Default", "Container": "aac", "IsRemote": False, "IsInfiniteStream": True, "SupportsDirectPlay": True, "SupportsDirectStream": True, "SupportsTranscoding": False, "DirectStreamUrl": au, "MediaStreams": [{"Type": "Audio", "Codec": "aac", "Index": 0, "SampleRate": 44100, "Channels": 2}]}]
    stream_id = item_id.replace("live_", "")
    is_sxm_live = any(c.get("Id") == item_id and siriusxm.is_sxm_channel(c) for c in (CHANNEL_CACHE.get(session.get("username", "")) or {}).get("items", []))
    direct_ts_url = f"{DISPATCHARR_URL}/live/{session['username']}/{session['password']}/{stream_id}.ts"
    proxy_path = f"/proxy/live/{stream_id}.ts?api_key={token_q}"
    if is_sxm_live:
        return [{
            "Protocol": "Http",
            "Id": item_id,
            "Path": proxy_path,
            "Type": "Default",
            "Container": "ts",
            "IsRemote": False,
            "IsInfiniteStream": True,
            "SupportsDirectPlay": True,
            "SupportsDirectStream": True,
            "SupportsTranscoding": False,
            "DirectStreamUrl": proxy_path,
            "MediaStreams": [
                {"Type": "Video", "Codec": "h264", "Index": 0, "Width": 1280, "Height": 720},
                {"Type": "Audio", "Codec": "aac", "Index": 1, "SampleRate": 44100, "Channels": 2}
            ]
        }]
    print(f"[PLAYBACK LIVE] item={item_id} -> Direct={direct_ts_url}")

    return [
        {
            "Protocol": "Http",
            "Id": item_id,
            "Path": direct_ts_url,
            "Type": "Default",
            "Container": "ts",
            "IsRemote": False,
            "IsInfiniteStream": True,
            "SupportsDirectPlay": True,
            "SupportsDirectStream": True,
            "SupportsTranscoding": False,
            "DirectStreamUrl": proxy_path,
            "MediaStreams": [
                {"Type": "Video", "Codec": "h264", "Index": 0},
                {"Type": "Audio", "Codec": "aac", "Index": 1},
                {"Type": "Subtitle", "Codec": "eia_608", "Index": 2, "Language": "eng", "DisplayTitle": "Closed Captions (CC1)", "IsDefault": False, "IsForced": False, "IsExternal": False, "DeliveryMethod": "Embed"}
            ]
        }
    ]

@app.post("/Items/{item_id}/PlaybackInfo")
@app.get("/Items/{item_id}/PlaybackInfo")
async def get_playback_info(request: Request, item_id: str):
    session = get_session(request)
    if item_id.startswith("ep_") and item_id not in _CREDITS_MEM and item_id not in _CREDITS_SCANNING:
        asyncio.create_task(_bg_detect_episode_credits(session, item_id))
    pi_body = {}
    if request.method == "POST":
        try:
            pi_body = await request.json()
            if not isinstance(pi_body, dict):
                pi_body = {}
        except Exception:
            pi_body = {}
    req_start_ticks = str(request.query_params.get("StartTimeTicks") or request.query_params.get("startTimeTicks") or pi_body.get("StartTimeTicks") or pi_body.get("startTimeTicks") or "0")
    request.state.start_ticks = req_start_ticks
    sources = await build_media_sources(request, session, item_id)
    is_ext = not admin_ui.is_lan_request(request)
    pub_base = _get_public_base(request) if is_ext else ""
    tok = session.get("token", "")
    for idx, src in enumerate(sources):
        src.setdefault("Name", f"Source {idx + 1}")
        src_id = src.setdefault("Id", item_id)
        src.setdefault("Protocol", "Http")
        src.setdefault("Type", "Default")
        src.setdefault("SupportsDirectPlay", True)
        src.setdefault("SupportsDirectStream", True)
        src.setdefault("SupportsTranscoding", False)
        if (is_ext or item_id.startswith(("vod_", "ep_"))) and src.get("DirectStreamUrl"):
            dsu = src["DirectStreamUrl"]
            base_use = pub_base if is_ext else _get_public_base(request)
            full_dsu = f"{base_use}{dsu}" if dsu.startswith("/") else dsu
            src["Path"] = full_dsu
            src["DirectStreamUrl"] = full_dsu
    return {
        "MediaSources": sources,
        "PlaySessionId": uuid.uuid4().hex
    }

@app.get("/Videos/{item_id}/{media_source_id}/Subtitles/{sub_index}/{start_ticks}/Stream.{fmt}")
@app.get("/Videos/{item_id}/{media_source_id}/Subtitles/{sub_index}/Stream.{fmt}")
async def stream_subtitle(request: Request, item_id: str, media_source_id: str, sub_index: int, fmt: str = "vtt", start_ticks: int = 0):
    session = get_session(request)
    os.makedirs("/tmp/moonfin_subs", exist_ok=True)
    out_fmt = "webvtt" if fmt.lower() in ("vtt", "webvtt") else "srt"
    mime = "text/vtt; charset=utf-8" if out_fmt == "webvtt" else "application/x-subrip; charset=utf-8"

    ext_file = f"/tmp/moonfin_subs/{item_id}_ext_{sub_index}.{fmt.lower()}"
    if os.path.exists(ext_file):
        return Response(content=open(ext_file, "rb").read(), media_type=mime)

    cache_file = f"/tmp/moonfin_subs/{item_id}_{sub_index}.{fmt.lower()}"
    if not os.path.exists(cache_file) or os.path.getsize(cache_file) == 0:
        if item_id.startswith("vod_"):
            vid = item_id.replace("vod_", "")
            _, vod_by_id = await fetch_dispatcharr_vod(session)
            ext = vod_by_id.get(item_id, {}).get("_ContainerExt", "mp4")
            src_url = f"{DISPATCHARR_URL}/movie/{session['username']}/{session['password']}/{vid}.{ext}"
        elif item_id.startswith("ep_"):
            eid = item_id.replace("ep_", "")
            ext = "mp4"
            for cached in SERIES_INFO_CACHE.values():
                if item_id in cached["by_id"]:
                    ext = cached["by_id"][item_id].get("_ContainerExt", "mp4")
                    break
            src_url = f"{DISPATCHARR_URL}/series/{session['username']}/{session['password']}/{eid}.{ext}"
        else:
            raise HTTPException(status_code=404, detail="Subtitle source not found")

        try:
            proc = await _aio.create_subprocess_exec(
                "ffmpeg", "-y", "-v", "quiet", "-i", src_url,
                "-map", f"0:{sub_index}", "-f", out_fmt, cache_file,
                stdout=_aio.subprocess.DEVNULL, stderr=_aio.subprocess.DEVNULL
            )
            await _aio.wait_for(proc.communicate(), timeout=25.0)
        except Exception:
            pass

    if os.path.exists(cache_file):
        return Response(content=open(cache_file, "rb").read(), media_type=mime)
    return Response(content="WEBVTT\n\n", media_type="text/vtt; charset=utf-8")

@app.get("/Items/{item_id}/RemoteSearch/Subtitles/{language}")
async def remote_search_subtitles(request: Request, item_id: str, language: str = "eng"):
    session = get_session(request)
    tmdb_id, imdb_id, season_num, ep_num, is_tv = "", "", None, None, False
    if item_id.startswith("vod_"):
        _, vod_by_id = await fetch_dispatcharr_vod(session)
        pids = (vod_by_id.get(item_id) or {}).get("ProviderIds") or {}
        tmdb_id, imdb_id = str(pids.get("Tmdb") or ""), str(pids.get("Imdb") or "")
    elif item_id.startswith("ep_"):
        is_tv = True
        ep_it = None
        for cached in SERIES_INFO_CACHE.values():
            if item_id in cached["by_id"]:
                ep_it = cached["by_id"][item_id]
                break
        if not ep_it:
            ep_it = db.get_item_by_id(session["user_id"], item_id)
        if ep_it:
            season_num, ep_num = ep_it.get("ParentIndexNumber"), ep_it.get("IndexNumber")
            _, ser_by_id = await fetch_dispatcharr_series(session)
            pids = (ser_by_id.get(ep_it.get("SeriesId", "")) or {}).get("ProviderIds") or {}
            tmdb_id, imdb_id = str(pids.get("Tmdb") or ""), str(pids.get("Imdb") or "")
    if not tmdb_id and not imdb_id:
        return []
    iso2 = {"eng": "en", "spa": "es", "fre": "fr", "fra": "fr", "ger": "de", "deu": "de", "ita": "it", "por": "pt", "jpn": "ja", "kor": "ko"}.get(language.lower(), language.lower()[:2])
    hdrs = {"User-Agent": "Mozilla/5.0 MoonfinShim/1.0", "Accept": "application/json"}
    sub_store = getattr(app.state, "remote_sub_urls", None)
    if sub_store is None:
        sub_store = {}
        app.state.remote_sub_urls = sub_store
    results = []

    async with httpx.AsyncClient(timeout=10.0, headers=hdrs, follow_redirects=True) as client:
        # Resolve IMDB ID & show/movie title via existing _tmdb_get helper
        show_title = ""
        if tmdb_id:
            try:
                kind = "tv" if is_tv else "movie"
                ej = await _tmdb_get(f"{kind}/{tmdb_id}", {"append_to_response": "external_ids"})
                if isinstance(ej, dict):
                    show_title = ej.get("name") or ej.get("title") or ""
                    if not imdb_id:
                        imdb_id = str((ej.get("external_ids") or {}).get("imdb_id") or ej.get("imdb_id") or "")
            except Exception as ex:
                print(f"[TMDB EXT WARN] {ex}")

        h_os_v1 = "https://" + "://opensubtitles.com" + "/api/v1/subtitles"
        h_strem = "https://" + "opensubtitles-v3.strem.io" + "/subtitles/"
        h_leg = "https://" + "rest.opensubtitles.org" + "/search/"

        # Agent 1: Official OpenSubtitles.com REST API v1 (if API key configured in /admin)
        g_cfg = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG)
        os_key = (g_cfg.get("openSubtitlesApiKey") or os.getenv("OPENSUBTITLES_API_KEY", "")).strip()
        if os_key:
            try:
                os_params = {"languages": iso2}
                if tmdb_id:
                    os_params["tmdb_id"] = tmdb_id
                elif imdb_id:
                    os_params["imdb_id"] = imdb_id.replace("tt", "")
                if is_tv and season_num is not None and ep_num is not None:
                    os_params["season_number"] = season_num
                    os_params["episode_number"] = ep_num
                r_os = await client.get(h_os_v1, params=os_params, headers={"Api-Key": os_key, "User-Agent": "MoonfinShim v1.0"})
                if r_os.status_code == 200:
                    for idx, item in enumerate((r_os.json().get("data") or [])[:15]):
                        attr = item.get("attributes") or {}
                        files = attr.get("files") or []
                        if not files:
                            continue
                        f0 = files[0] if isinstance(files, list) else files
                        fid = f0.get("file_id")
                        rel = attr.get("release") or f0.get("file_name") or f"OpenSubtitles #{idx+1}"
                        tok = uuid.uuid4().hex[:12]
                        sub_store[tok] = {"os_file_id": fid, "os_key": os_key, "lang": language, "name": rel}
                        results.append({"Id": tok, "Name": f"[OpenSubtitles] {rel}", "Format": "srt", "Author": (attr.get("uploader") or {}).get("name") or "OpenSubtitles", "DownloadCount": int(attr.get("download_count") or 100), "CommunityRating": float(attr.get("ratings") or 5.0), "ProviderName": "OpenSubtitles", "ThreeLetterISOLanguageName": language})
            except Exception as ex:
                print(f"[OS API WARN] {ex}")

        # Agent 2: Stremio OpenSubtitles v3 Free Agent (by IMDB ID - zero API key)
        if imdb_id:
            try:
                st_path = f"series/{imdb_id}:{season_num}:{ep_num}.json" if (is_tv and season_num is not None and ep_num is not None) else f"movie/{imdb_id}.json"
                r_st = await client.get(h_strem + st_path)
                if r_st.status_code == 200:
                    for idx, sub in enumerate((r_st.json().get("subtitles") or [])[:25]):
                        slang = (sub.get("lang") or "").lower()
                        if slang not in (language.lower(), iso2):
                            continue
                        dl_url = sub.get("url", "")
                        if not dl_url:
                            continue
                        tok = uuid.uuid4().hex[:12]
                        se_tag = f"S{int(season_num):02d}E{int(ep_num):02d} " if (is_tv and season_num is not None and ep_num is not None) else ""
                        disp = f"{show_title or 'Subtitle'} {se_tag}#{len(results)+1}"
                        sub_store[tok] = {"url": dl_url, "lang": language, "name": disp}
                        results.append({"Id": tok, "Name": f"[OS-Free] {disp}", "Format": "srt", "Author": "OpenSubtitles", "DownloadCount": 100, "CommunityRating": 5.0, "ProviderName": "OpenSubtitles", "ThreeLetterISOLanguageName": language})
            except Exception as ex:
                print(f"[STREMIO SUB WARN] {ex}")

        # Agent 3: OpenSubtitles Legacy Public REST Search (zero API key, supports IMDB ID or title)
        if not results and (imdb_id or show_title):
            try:
                parts = []
                if is_tv and ep_num is not None:
                    parts.append(f"episode-{ep_num}")
                if imdb_id:
                    parts.append(f"imdbid-{imdb_id.replace('tt', '')}")
                elif show_title:
                    parts.append(f"query-{urllib.parse.quote(show_title)}")
                if is_tv and season_num is not None:
                    parts.append(f"season-{season_num}")
                parts.append(f"sublanguageid-{language.lower()}")
                r_leg = await client.get(h_leg + "/".join(parts), headers={"X-User-Agent": "TemporaryUserAgent"})
                if r_leg.status_code == 200 and isinstance(r_leg.json(), list):
                    for idx, sub in enumerate(r_leg.json()[:15]):
                        dl_url = sub.get("SubDownloadLink", "")
                        if not dl_url:
                            continue
                        tok = uuid.uuid4().hex[:12]
                        rel = sub.get("MovieReleaseName") or sub.get("SubFileName") or f"Subtitle #{idx+1}"
                        sub_store[tok] = {"url": dl_url, "lang": language, "name": rel, "gz": dl_url.endswith(".gz")}
                        results.append({"Id": tok, "Name": f"[OS-Public] {rel}", "Format": "srt", "Author": sub.get("UserNickName") or "OpenSubtitles", "DownloadCount": int(sub.get("SubDownloadsCnt") or 100), "CommunityRating": 5.0, "ProviderName": "OpenSubtitles", "ThreeLetterISOLanguageName": language})
            except Exception as ex:
                print(f"[OS LEGACY WARN] {ex}")

    print(f"[SUB SEARCH] item={item_id} lang={language} tmdb={tmdb_id} imdb={imdb_id} -> {len(results)} results")
    return results

@app.post("/Items/{item_id}/RemoteSearch/Subtitles/{subtitle_id}")
async def remote_download_subtitle(request: Request, item_id: str, subtitle_id: str):
    session = get_session(request)
    token_q = extract_token(request) or ""
    info = getattr(app.state, "remote_sub_urls", {}).get(subtitle_id)
    if not info:
        raise HTTPException(status_code=404, detail="Subtitle ID expired")
    os.makedirs("/tmp/moonfin_subs", exist_ok=True)
    ext_map = getattr(app.state, "ext_subs", None)
    if ext_map is None:
        ext_map = {}
        app.state.ext_subs = ext_map
    cur_list = ext_map.setdefault(item_id, [])
    new_idx = 50 + len(cur_list)
    raw_srt = f"/tmp/moonfin_subs/{item_id}_raw_{new_idx}.srt"
    out_vtt = f"/tmp/moonfin_subs/{item_id}_ext_{new_idx}.vtt"
    async with httpx.AsyncClient(timeout=15.0, follow_redirects=True) as client:
        dl_url = info.get("url", "")
        if not dl_url and info.get("os_file_id"):
            dr = await client.post(
                "https://opensubtitles.com",
                json={"file_id": info["os_file_id"]},
                headers={"Api-Key": info["os_key"], "User-Agent": "MoonfinShim v1.0", "Accept": "application/json"}
            )
            dr.raise_for_status()
            dl_url = dr.json().get("link", "")
        r = await client.get(dl_url)
        r.raise_for_status()
        import gzip as _gz
        raw_bytes = r.content
        if info.get("gz") or raw_bytes[:2] == b"\x1f\x8b":
            raw_bytes = _gz.decompress(raw_bytes)
        open(raw_srt, "wb").write(raw_bytes)
    srt_txt = open(raw_srt, "rb").read().decode("utf-8", "ignore").replace("\r\n", "\n").strip()
    if srt_txt.startswith("WEBVTT"):
        vtt_txt = srt_txt
    else:
        vtt_txt = "WEBVTT\n\n" + re.sub(r"(\d{2}:\d{2}:\d{2}),(\d{3})", r"\1.\2", srt_txt)
    open(out_vtt, "w", encoding="utf-8").write(vtt_txt)
    cur_list.append({"Type": "Subtitle", "Codec": "vtt", "Index": new_idx, "Language": info["lang"], "DisplayTitle": info["name"], "IsDefault": False, "IsForced": False, "IsExternal": True, "DeliveryMethod": "External", "DeliveryUrl": f"/Videos/{item_id}/{item_id}/Subtitles/{new_idx}/0/Stream.vtt?api_key={token_q}"})
    return Response(status_code=204)

def _find_item_any_cache(uid: str, item_id: str):
    for cache_dict in (VOD_CACHE, SERIES_CACHE):
        for u_entry in cache_dict.values():
            if item_id in (u_entry.get("by_id") or {}):
                return u_entry["by_id"][item_id]
    return db.get_item_by_id(uid, item_id)

def _save_item_everywhere(uid: str, item_obj: dict):
    iid = item_obj.get("Id", "")
    for cache_dict in (VOD_CACHE, SERIES_CACHE):
        for u_entry in cache_dict.values():
            if iid in (u_entry.get("by_id") or {}):
                u_entry["by_id"][iid] = item_obj
                for idx_i, existing in enumerate(u_entry.get("items") or []):
                    if existing.get("Id") == iid:
                        u_entry["items"][idx_i] = item_obj
                        break
    with db.get_conn() as _cn_d:
        _cn_d.execute("DELETE FROM items WHERE id=? AND user_id!=?", (iid, uid))
        _cn_d.commit()
    db.upsert_single_item(uid, item_obj)
    tid = str((item_obj.get("ProviderIds") or {}).get("Tmdb") or "")
    if tid and iid:
        with db.get_conn() as conn:
            _ensure_tmdb_index(conn)
            conn.execute("INSERT OR REPLACE INTO tmdb_index (user_id, tmdb_id, item_id) VALUES (?, ?, ?)", (uid, tid, iid))
            conn.commit()
    safe_name = re.sub(r"[^a-zA-Z0-9_.-]", "_", iid)
    for ext_f in (".bin", ".ct"):
        fp = os.path.join(IMG_CACHE_DIR, safe_name + ext_f)
        if os.path.exists(fp):
            try: os.remove(fp)
            except Exception: pass

@app.post("/Items/RemoteSearch/{search_type}")
async def remote_search_identify(request: Request, search_type: str):
    get_session(request)
    body = await request.json()
    sinfo = body.get("SearchInfo") or body
    name_q = (sinfo.get("Name") or "").strip()
    year_q = sinfo.get("Year") or sinfo.get("ProductionYear")
    tmdb_direct = next((str(v).strip() for k, v in (sinfo.get("ProviderIds") or {}).items() if str(k).lower() == "tmdb" and v), "")
    is_tv = search_type.lower() in ("series", "tv", "tvshow")
    mt = "tv" if is_tv else "movie"
    img_base = "https://" + "image." + "tmdb.org" + "/t/p/w500"
    results = []
    if tmdb_direct and tmdb_direct.isdigit():
        det = await _tmdb_get(f"{mt}/{tmdb_direct}")
        if isinstance(det, dict) and det.get("id"):
            rel = str(det.get("first_air_date" if is_tv else "release_date") or "")
            yr = int(rel[:4]) if len(rel) >= 4 and rel[:4].isdigit() else None
            return [{"Name": det.get("name" if is_tv else "title") or name_q, "ProductionYear": yr, "PremiereDate": f"{rel}T00:00:00Z" if len(rel) == 10 else None, "Overview": det.get("overview") or "", "ImageUrl": f"{img_base}{det['poster_path']}" if det.get("poster_path") else None, "SearchProviderName": "TheMovieDb", "ProviderIds": {"Tmdb": str(det["id"])}}]
    clean_q = _clean_search_query(name_q) or name_q
    if not clean_q:
        return []
    qp = {"query": clean_q}
    if year_q:
        qp["first_air_date_year" if is_tv else "year"] = str(year_q)
    res = await _tmdb_get(f"search/{mt}", qp)
    hits = (res or {}).get("results") or []
    if not hits and year_q:
        res = await _tmdb_get(f"search/{mt}", {"query": clean_q})
        hits = (res or {}).get("results") or []
    for h in hits[:15]:
        rel = str(h.get("first_air_date" if is_tv else "release_date") or "")
        yr = int(rel[:4]) if len(rel) >= 4 and rel[:4].isdigit() else None
        results.append({"Name": h.get("name" if is_tv else "title") or clean_q, "ProductionYear": yr, "PremiereDate": f"{rel}T00:00:00Z" if len(rel) == 10 else None, "Overview": h.get("overview") or "", "ImageUrl": f"{img_base}{h['poster_path']}" if h.get("poster_path") else None, "SearchProviderName": "TheMovieDb", "ProviderIds": {"Tmdb": str(h.get("id") or "")}})
    return results

@app.post("/Items/RemoteSearch/Apply/{item_id}")
async def remote_search_apply(request: Request, item_id: str, ReplaceAllImages: bool = Query(default=True)):
    session = get_session(request)
    uid = session["user_id"]
    rep_qp = request.query_params.get("replaceAllImages") or request.query_params.get("ReplaceAllImages")
    if rep_qp is not None:
        ReplaceAllImages = str(rep_qp).lower() == "true"
    body = await request.json()
    print(f"[IDENTIFY APPLY] item={item_id} replace={ReplaceAllImages} body={json.dumps(body)[:300]}")
    raw_pids = body.get("ProviderIds") or (body.get("SearchResult") or {}).get("ProviderIds") or {}
    new_tid = next((str(v).strip() for k, v in raw_pids.items() if str(k).lower() == "tmdb" and v), "")
    if not new_tid and str(body.get("Id") or "").isdigit():
        new_tid = str(body["Id"]).strip()
    it = _find_item_any_cache(uid, item_id)
    if not it:
        raise HTTPException(status_code=404, detail="Item not found")
    mt = "tv" if item_id.startswith("series_") else "movie"
    if not new_tid:
        hit_fb = await _tmdb_best_match(mt, body.get("Name") or it.get("Name") or "", body.get("ProductionYear") or it.get("ProductionYear"))
        if hit_fb:
            new_tid = str(hit_fb.get("id") or "")
    if new_tid:
        it.setdefault("ProviderIds", {})["Tmdb"] = new_tid
    for k in ("Name", "Overview"):
        if body.get(k): it[k] = body[k]
    if body.get("ProductionYear"):
        it["ProductionYear"] = int(body["ProductionYear"])
    if ReplaceAllImages and body.get("ImageUrl"):
        it["_LogoUrl"] = body["ImageUrl"]
    it.pop("_TmdbFull", None)
    it.pop("_TmdbBackdropUrl", None)
    it.pop("Taglines", None)
    await _enrich_item_full_tmdb(uid, it, mt)
    import hashlib as _hl
    if new_tid:
        det = await _tmdb_get(f"{mt}/{new_tid}")
        if isinstance(det, dict):
            if det.get("poster_path"):
                it["_LogoUrl"] = "https://" + "image." + "tmdb.org" + f"/t/p/w500{det['poster_path']}"
                it["ImageTags"] = {"Primary": "poster_" + _hl.md5(it["_LogoUrl"].encode()).hexdigest()[:8]}
            if det.get("backdrop_path"):
                it["_TmdbBackdropUrl"] = "https://" + "image." + "tmdb.org" + f"/t/p/w1280{det['backdrop_path']}"
                it["BackdropImageTags"] = ["tmdb_" + _hl.md5(it["_TmdbBackdropUrl"].encode()).hexdigest()[:8]]
    _save_item_everywhere(uid, it)
    if item_id.startswith("series_"):
        s_num = item_id.replace("series_", "")
        ck = f"{session['username']}_{s_num}"
        SERIES_INFO_CACHE.pop(ck, None)
        with db.get_conn() as conn:
            conn.execute("DELETE FROM items WHERE type='Episode' AND (data_json LIKE ? OR data_json LIKE ?)", (f'%"SeriesId": "{item_id}"%', f'%"SeriesId":"{item_id}"%'))
            conn.commit()
        await _fetch_series_detail_locked(session, s_num, ck)
        app.state.nextup_cache = {}
        app.state.lib_pool_cache = {}
    return Response(status_code=204)

@app.get("/Items/{item_id}/MetadataEditor")
async def get_metadata_editor_info(request: Request, item_id: str):
    session = get_session(request)
    it = _find_item_any_cache(session["user_id"], item_id) or {}
    return {
        "ParentalRatingOptions": [{"Name": r, "Value": r} for r in ("G", "PG", "PG-13", "R", "NC-17", "TV-Y", "TV-Y7", "TV-G", "TV-PG", "TV-14", "TV-MA")],
        "Countries": [], "Cultures": [], "ContentTypeOptions": [],
        "ExternalIdInfos": [{"Name": "TheMovieDb", "Key": "Tmdb", "Type": it.get("Type", "Movie")}]
    }

@app.delete("/Items/{item_id}")
@app.delete("/Users/{user_id}/Items/{item_id}")
async def delete_library_item(request: Request, item_id: str, user_id: str = ""):
    if item_id.startswith("rec_"):
        return await dvr.delete_recording(request, item_id)
    raise HTTPException(status_code=403, detail="Item deletion is only enabled for DVR recordings")

@app.post("/Items/{item_id}")
async def update_item_metadata(request: Request, item_id: str):
    session = get_session(request)
    uid = session["user_id"]
    body = await request.json()
    it = _find_item_any_cache(uid, item_id)
    if not it:
        raise HTTPException(status_code=404, detail="Item not found")
    for k in ("Name", "OriginalTitle", "Overview", "OfficialRating", "Status"):
        if k in body and body[k] is not None:
            it[k] = body[k]
    for nk, cast_fn in (("ProductionYear", int), ("CommunityRating", float)):
        if body.get(nk) not in (None, ""):
            try: it[nk] = cast_fn(body[nk])
            except Exception: pass
    for lk in ("Genres", "Taglines"):
        if isinstance(body.get(lk), list):
            it[lk] = [str(x) for x in body[lk] if x]
    if isinstance(body.get("ProviderIds"), dict):
        it.setdefault("ProviderIds", {}).update({k: str(v) for k, v in body["ProviderIds"].items() if v is not None})
    _save_item_everywhere(uid, it)
    return Response(status_code=204)

@app.get("/Items/{item_id}/RemoteImages/Providers")
async def get_remote_image_providers(request: Request, item_id: str):
    get_session(request)
    return [{"Name": "TheMovieDb", "SupportedImages": ["Primary", "Backdrop", "Thumb"]}]

@app.get("/Items/{item_id}/RemoteImages")
async def get_remote_images(request: Request, item_id: str, Type: str = Query(default="Primary"), StartIndex: int = Query(default=0), Limit: int = Query(default=30)):
    session = get_session(request)
    it = _find_item_any_cache(session["user_id"], item_id) or {}
    tid = str((it.get("ProviderIds") or {}).get("Tmdb") or "").strip()
    is_tv = item_id.startswith("series_") or it.get("Type") == "Series"
    mt = "tv" if is_tv else "movie"
    if not tid:
        hit = await _tmdb_best_match(mt, it.get("Name") or "", it.get("ProductionYear"))
        if hit:
            tid = str(hit.get("id") or "")
    if not tid:
        return {"Images": [], "TotalRecordCount": 0, "Providers": ["TheMovieDb"]}
    imgs_data = await _tmdb_get(f"{mt}/{tid}/images", {"include_image_language": "en,null"})
    is_bd = Type.lower() in ("backdrop", "thumb", "art")
    raw_list = (imgs_data or {}).get("backdrops" if is_bd else "posters") or []
    img_base = "https://" + "image." + "tmdb.org" + ("/t/p/w1280" if is_bd else "/t/p/w500")
    out_imgs = [{
        "ProviderName": "TheMovieDb",
        "Url": f"{img_base}{row['file_path']}",
        "ThumbnailUrl": "https://" + "image." + "tmdb.org" + f"/t/p/w300{row['file_path']}",
        "Height": row.get("height") or (720 if is_bd else 750),
        "Width": row.get("width") or (1280 if is_bd else 500),
        "CommunityRating": row.get("vote_average") or 0,
        "VoteCount": row.get("vote_count") or 0,
        "Language": row.get("iso_639_1") or "en",
        "Type": Type
    } for row in raw_list if row.get("file_path")]
    return {"Images": out_imgs[StartIndex:StartIndex + Limit], "TotalRecordCount": len(out_imgs), "Providers": ["TheMovieDb"]}

@app.post("/Items/{item_id}/RemoteImages/Download")
async def download_remote_image(request: Request, item_id: str, Type: str = Query(default="Primary"), ImageUrl: str = Query(default="")):
    session = get_session(request)
    uid = session["user_id"]
    if not ImageUrl:
        try:
            body = await request.json()
            ImageUrl = body.get("ImageUrl") or ""
            Type = body.get("Type") or Type
        except Exception:
            pass
    it = _find_item_any_cache(uid, item_id)
    if not it or not ImageUrl:
        raise HTTPException(status_code=404, detail="Item or ImageUrl missing")
    if Type.lower() in ("backdrop", "thumb"):
        it["_TmdbBackdropUrl"] = ImageUrl
        it["BackdropImageTags"] = ["tmdb"]
    else:
        it["_LogoUrl"] = ImageUrl
        it["ImageTags"] = {"Primary": "poster"}
    _save_item_everywhere(uid, it)
    return Response(status_code=204)

@app.delete("/Items/{item_id}/Images/{image_type}")
@app.delete("/Items/{item_id}/Images/{image_type}/{image_index}")
async def delete_item_image(request: Request, item_id: str, image_type: str, image_index: int = 0):
    session = get_session(request)
    uid = session["user_id"]
    it = _find_item_any_cache(uid, item_id)
    if it:
        if image_type.lower() in ("backdrop", "thumb"):
            it.pop("_TmdbBackdropUrl", None)
            it.pop("BackdropImageTags", None)
        else:
            it.pop("_LogoUrl", None)
            it.pop("ImageTags", None)
        _save_item_everywhere(uid, it)
    return Response(status_code=204)

_CREDITS_CACHE_FILE = "/data/credits_cache.json"
_CREDITS_MEM = load_json(_CREDITS_CACHE_FILE)
_CREDITS_SCANNING = set()

async def _bg_detect_episode_credits(session: dict, item_id: str):
    if not item_id.startswith("ep_") or item_id in _CREDITS_MEM or item_id in _CREDITS_SCANNING:
        return
    _CREDITS_SCANNING.add(item_id)
    try:
        target_url, dur_s = await _resolve_vod_or_ep_url(session, item_id)
        # Stage 1: Probe exact duration + chapter markers in one fast ffprobe call (<1s)
        pr = await _aio.create_subprocess_exec(
            "ffprobe", "-v", "error", "-user_agent", "VLC/3.0.18 LibVLC/3.0.18",
            "-show_entries", "format=duration:chapter=start_time,tags",
            "-of", "json", target_url,
            stdout=_aio.subprocess.PIPE, stderr=_aio.subprocess.DEVNULL
        )
        p_out, _ = await _aio.wait_for(pr.communicate(), timeout=12.0)
        pdata = json.loads((p_out or b"{}").decode("utf-8", "ignore"))
        real_dur = float((pdata.get("format") or {}).get("duration") or dur_s or 0)
        if real_dur > 60:
            dur_cache = getattr(app.state, "exact_dur_cache", None)
            if dur_cache is None:
                dur_cache = {}
                app.state.exact_dur_cache = dur_cache
            dur_cache[item_id] = int(real_dur) + 1

        detected_start_s = None
        chapters = pdata.get("chapters") or []
        if chapters and real_dur > 120:
            last_ch = chapters[-1]
            ch_start = float(last_ch.get("start_time") or 0)
            rem_s = real_dur - ch_start
            if 15.0 <= rem_s <= 600.0:
                detected_start_s = ch_start

        # Stage 2: Fast range-seek to final 10 minutes & detect fade-to-black before credits/previews
        if detected_start_s is None and real_dur > 720:
            scan_from = max(0.0, real_dur - 600.0)
            ff = await _aio.create_subprocess_exec(
                "ffmpeg", "-v", "info", "-threads", "2", "-user_agent", "VLC/3.0.18 LibVLC/3.0.18",
                "-copyts", "-ss", f"{scan_from:.2f}", "-i", target_url,
                "-vf", "scale=96:-2,blackdetect=d=0.25:pix_th=0.28",
                "-an", "-f", "null", "-",
                stdout=_aio.subprocess.DEVNULL, stderr=_aio.subprocess.PIPE
            )
            _, ff_err = await _aio.wait_for(ff.communicate(), timeout=55.0)
            log_txt = (ff_err or b"").decode("utf-8", "ignore")
            sustained_cands, brief_cands = [], []
            for m_bd in re.finditer(r"black_start:([0-9.]+)\s+black_end:[0-9.]+\s+black_duration:([0-9.]+)", log_txt):
                raw_t = float(m_bd.group(1))
                abs_t = raw_t if raw_t >= (scan_from - 30.0) else (scan_from + raw_t)
                dur_b = float(m_bd.group(2))
                rem_t = real_dur - abs_t
                if 15.0 <= rem_t <= 600.0:
                    if dur_b >= 2.0:
                        sustained_cands.append(abs_t)
                    else:
                        brief_cands.append(abs_t)
            cands = sorted(sustained_cands) or sorted(brief_cands)
            if cands:
                print(f"[CREDITS CANDS] {item_id}: sustained={[round(x, 1) for x in sustained_cands]} brief={[round(x, 1) for x in brief_cands]}")
                detected_start_s = cands[0]

        _CREDITS_MEM[item_id] = {
            "start_s": round(detected_start_s, 2) if detected_start_s is not None else None,
            "dur_s": round(real_dur, 2) if real_dur > 0 else None,
            "ts": time.time()
        }
        save_json(_CREDITS_CACHE_FILE, _CREDITS_MEM)
        if detected_start_s is not None:
            print(f"[CREDITS DETECT] {item_id}: credits start at {detected_start_s:.1f}s / {real_dur:.1f}s")
            try:
                await _broadcast_ws_user_data(session["user_id"], item_id, {})
            except Exception:
                pass
    except Exception as ex:
        print(f"[CREDITS SCAN WARN] {item_id}: {ex}")
    finally:
        _CREDITS_SCANNING.discard(item_id)

@app.get("/MediaSegments/{item_id}")
async def get_media_segments(request: Request, item_id: str):
    session = get_session(request)
    uid = session["user_id"]
    if item_id.startswith("ep_"):
        if item_id not in _CREDITS_MEM:
            if item_id not in _CREDITS_SCANNING:
                asyncio.create_task(_bg_detect_episode_credits(session, item_id))
            for _ in range(85):
                if item_id in _CREDITS_MEM:
                    break
                await asyncio.sleep(0.2)
        try:
            it_m = db.get_item_by_id(uid, item_id)
            rt = _resolve_item_runtime_ticks(uid, item_id, it_m)
            c_ent = _CREDITS_MEM.get(item_id)
            if isinstance(c_ent, dict) and c_ent.get("start_s") is not None:
                end_t = int(float(c_ent["dur_s"]) * 10_000_000) if c_ent.get("dur_s") else rt
                start_t = int(float(c_ent["start_s"]) * 10_000_000)
                if end_t > start_t > 0:
                    return {
                        "Items": [{
                            "Id": f"seg_outro_{item_id}",
                            "ItemId": item_id,
                            "Type": "Outro",
                            "StartTicks": start_t,
                            "EndTicks": end_t,
                            "StartPositionTicks": start_t,
                            "EndPositionTicks": end_t
                        }],
                        "TotalRecordCount": 1
                    }
            g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG)
            outro_s = int(g.get("nextUpOutroSeconds") if g.get("nextUpOutroSeconds") is not None else 45)
            if outro_s > 0 and rt > 0:
                start_t = max(0, rt - (outro_s * 10_000_000))
                return {
                    "Items": [{
                        "Id": f"seg_outro_{item_id}",
                        "ItemId": item_id,
                        "Type": "Outro",
                        "StartTicks": start_t,
                        "EndTicks": rt
                    }],
                    "TotalRecordCount": 1
                }
        except Exception:
            pass
    return {"Items": [], "TotalRecordCount": 0}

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


import asyncio as _aio
_SYNCING_USERS = set()

async def sync_user_to_sqlite(session: dict):
    uid = session["user_id"]
    if uid in _SYNCING_USERS:
        return
    def _chk_sync_meta():
        c = db.get_conn()
        r = c.execute("SELECT last_sync FROM sync_meta WHERE user_id=?", (uid,)).fetchone()
        c.close()
        return r["last_sync"] if r else 0
    last_s = await _aio.to_thread(_chk_sync_meta)
    row = {"last_sync": last_s} if last_s else None
    import time as _t
    if row and (_t.time() - row["last_sync"] < 14400):
        return
    _SYNCING_USERS.add(uid)
    try:
        chans, _, _ = await fetch_dispatcharr_channels(session)
        movies, _ = await fetch_dispatcharr_vod(session)
        series, _ = await fetch_dispatcharr_series(session)
        all_recs = chans + movies + series
        await _aio.to_thread(db.upsert_catalog, uid, all_recs)
        _NORM_LIB_INDEX.pop(uid, None)
        print(f"[SQLITE] Indexed {len(all_recs)} items into FTS5 for user {session['username']}")
    finally:
        _SYNCING_USERS.discard(uid)

@app.websocket("/socket")
async def jellyfin_websocket(websocket: WebSocket):
    await websocket.accept()
    ACTIVE_WS.add(websocket)
    try:
        while True:
            await websocket.receive_text()
    except Exception:
        pass

@app.get("/Search/Hints")
async def search_hints(request: Request, SearchTerm: str = Query(default=""), Limit: int = Query(default=30)):
    session = get_session(request)
    _aio.create_task(sync_user_to_sqlite(session))
    q = SearchTerm.strip()
    if not q:
        return {"SearchHints": [], "TotalRecordCount": 0}
    hits = db.search_fts(session["user_id"], q, limit=Limit)
    hints = [{
        "Id": h["Id"], "ItemId": h["Id"], "Name": h["Name"], "Type": h["Type"],
        "ProductionYear": h.get("ProductionYear"),
        "PrimaryImageTag": "vod" if h["Type"] == "Movie" else ("series" if h["Type"] == "Series" else "logo")
    } for h in hits]
    return {"SearchHints": hints, "TotalRecordCount": len(hints)}

# ---------------------------------------------------------
# SQLITE WATCH HISTORY, CONTINUE WATCHING & NEXT UP
# ---------------------------------------------------------
def _record_active_stream(request: Request, session: dict, item_id: str, ticks: int = 0, stopped: bool = False):
    streams = getattr(app.state, "active_streams", None)
    if not isinstance(streams, dict):
        streams = {}
        app.state.active_streams = streams
    uid = session.get("user_id", "")
    uname = session.get("username", uid)
    ip = (request.headers.get("x-forwarded-for") or (request.client.host if request.client else "")).split(",")[0].strip()
    ua = (request.headers.get("X-Emby-Authorization") or request.headers.get("User-Agent") or "")
    dev = "Mobile" if any(k in ua.lower() for k in ("mobile", "iphone", "ipad", "ios")) or ("android" in ua.lower() and "tv" not in ua.lower()) else ("Desktop" if "mozilla" in ua.lower() and "tv" not in ua.lower() else "TV")
    skey = f"{uid}:{item_id}:{ip}"
    if stopped:
        for k_del in list(streams.keys()):
            if k_del == skey or (k_del.startswith(f"{uid}:") and (not item_id or f":{item_id}:" in k_del)):
                streams.pop(k_del, None)
        return
    title = item_id
    stype = "Live TV" if item_id.startswith("live_") else ("Movie" if item_id.startswith("vod_") else "Episode")
    rt_ticks = 0
    if item_id.startswith("live_"):
        for c in (CHANNEL_CACHE.get(uname) or {}).get("items") or []:
            if c.get("Id") == item_id:
                cp = (c.get("CurrentProgram") or {}).get("_RawTitle") or (c.get("CurrentProgram") or {}).get("Name") or ""
                title = f"{c.get('Name', item_id)}" + (f" ({cp})" if cp else "")
                break
    else:
        it = _find_item_any_cache(uid, item_id)
        if not it:
            for cached in SERIES_INFO_CACHE.values():
                if item_id in cached.get("by_id", {}):
                    it = cached["by_id"][item_id]
                    break
        if it:
            rt_ticks = int(it.get("RunTimeTicks") or 0)
            if it.get("Type") == "Episode":
                sn = it.get("SeriesName") or ""
                s_n = int(it.get("ParentIndexNumber") or 1)
                e_n = int(it.get("IndexNumber") or 0)
                title = f"{sn} - S{s_n:02d}E{e_n:02d} ({it.get('Name', '')})".strip()
            else:
                title = it.get("Name") or item_id
    streams[skey] = {
        "user": uname, "userId": uid, "itemId": item_id, "title": title,
        "type": stype, "device": dev, "ip": ip, "ticks": ticks,
        "runTimeTicks": rt_ticks, "updatedAt": time.time()
    }

@app.post("/Sessions/Playing")
async def session_playing_start(request: Request):
    session = get_session(request)
    body = await request.json()
    item_id = body.get("ItemId", "")
    ticks = int(body.get("PositionTicks") or 0)
    sub_idx = body.get("SubtitleStreamIndex")
    sub_dict = {}
    if sub_idx is not None:
        try:
            sub_dict["SubtitleStreamIndex"] = int(sub_idx)
        except Exception:
            pass
    if item_id:
        _record_active_stream(request, session, item_id, ticks=ticks)
    if item_id:
        _record_active_stream(request, session, item_id, stopped=True)
    if item_id.startswith(("sxm_", "sxmalb_")):
        sid = item_id.split("~", 1)[0].split("_", 1)[1]
        now_sxm = datetime.now(timezone.utc).isoformat()
        for k_sxm in (f"sxm_{sid}", f"sxmalb_{sid}"):
            cur_sxm = get_user_item_state(session["user_id"], k_sxm)
            update_user_item_state(session["user_id"], k_sxm, {"Played": True, "PlayCount": int(cur_sxm.get("PlayCount") or 0) + 1, "LastPlayedDate": now_sxm})
    elif item_id and not item_id.startswith("live_"):
        db.update_watch(session["user_id"], item_id, ticks=ticks)
        if item_id.startswith("ep_") and item_id not in _CREDITS_MEM:
            asyncio.create_task(_bg_detect_episode_credits(session, item_id))
    return Response(status_code=204)

def _resolve_item_runtime_ticks(uid: str, item_id: str, item_obj: dict = None) -> int:
    exact_d = (getattr(app.state, "exact_dur_cache", None) or {}).get(item_id)
    if exact_d and int(exact_d) > 10:
        return int(exact_d) * 10_000_000
    rt = int((item_obj or {}).get("RunTimeTicks") or 0)
    if rt > 0:
        return rt
    for cached in SERIES_INFO_CACHE.values():
        if item_id in cached.get("by_id", {}):
            rt_c = int(cached["by_id"][item_id].get("RunTimeTicks") or 0)
            if rt_c > 0:
                return rt_c
    return 0

def _get_watched_threshold_ratio() -> float:
    try:
        g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG)
        pct = int(g.get("watchedThresholdPct") or 85)
        return max(0.50, min(0.99, pct / 100.0))
    except Exception:
        return 0.85

@app.post("/Sessions/Playing/Progress")
async def session_playing_progress(request: Request):
    session = get_session(request)
    uid = session["user_id"]
    body = await request.json()
    item_id = body.get("ItemId", "")
    ticks = int(body.get("PositionTicks") or 0)
    sub_dict = {}
    if item_id:
        _record_active_stream(request, session, item_id, ticks=ticks)
    if item_id and not item_id.startswith(("live_", "sxm_", "sxmalb_")) and ticks > 0:
        it_p = db.get_item_by_id(uid, item_id)
        rt = _resolve_item_runtime_ticks(uid, item_id, it_p)
        is_done = (rt > 0 and ticks >= rt * _get_watched_threshold_ratio())
        now_iso_p = datetime.now(timezone.utc).isoformat()
        if is_done:
            _UNPLAYED_MEM_CACHE["played_by_user"].pop(uid, None)
            db.update_watch(uid, item_id, ticks=0, played=True)
            update_user_item_state(uid, item_id, {"PlaybackPositionTicks": 0, "Played": True, "PlayCount": 1, "_LiveWatched": True, "HideFromResume": False, "LastPlayedDate": now_iso_p, **sub_dict})
            app.state.nextup_cache = {}
        else:
            db.update_watch(uid, item_id, ticks=ticks, played=False)
            update_user_item_state(uid, item_id, {"PlaybackPositionTicks": ticks, "_LiveWatched": True, "HideFromResume": False, "LastPlayedDate": now_iso_p, **sub_dict})
        if it_p and it_p.get("SeriesId"):
            update_user_item_state(uid, it_p["SeriesId"], {"_LiveWatched": True, "HideFromResume": False})
    return Response(status_code=204)

@app.post("/Sessions/Playing/Stopped")
@app.delete("/Sessions/Playing")
async def session_playing_stopped(request: Request):
    session = get_session(request)
    uid = session["user_id"]
    try:
        body = await request.json()
        if not isinstance(body, dict):
            body = {}
    except Exception:
        body = {}
    item_id = body.get("ItemId") or body.get("itemId") or request.query_params.get("ItemId") or request.query_params.get("itemId") or ""
    ticks = int(body.get("PositionTicks") or body.get("positionTicks") or request.query_params.get("PositionTicks") or 0)
    sub_idx = body.get("SubtitleStreamIndex") if body.get("SubtitleStreamIndex") is not None else request.query_params.get("SubtitleStreamIndex")
    sub_dict = {}
    if sub_idx is not None:
        try:
            sub_dict["SubtitleStreamIndex"] = int(sub_idx)
        except Exception:
            pass
    if item_id:
        _record_active_stream(request, session, item_id, stopped=True)
    if item_id and not item_id.startswith(("live_", "sxm_", "sxmalb_")):
        item = db.get_item_by_id(uid, item_id)
        rt = _resolve_item_runtime_ticks(uid, item_id, item)
        is_done = (rt > 0 and ticks >= rt * _get_watched_threshold_ratio())
        now_iso_s = datetime.now(timezone.utc).isoformat()
        _UNPLAYED_MEM_CACHE["played_by_user"].pop(uid, None)
        db.update_watch(uid, item_id, ticks=(0 if is_done else ticks), played=is_done)
        if is_done:
            update_user_item_state(uid, item_id, {"PlaybackPositionTicks": 0, "Played": True, "PlayCount": 1, "LastPlayedDate": now_iso_s, **sub_dict})
            app.state.nextup_cache = {}
            asyncio.create_task(_broadcast_ws_user_data(uid, item_id, {"Played": True, "PlaybackPositionTicks": 0, "PlayCount": 1, "LastPlayedDate": now_iso_s}))
        elif ticks > 0:
            update_user_item_state(uid, item_id, {"PlaybackPositionTicks": ticks, "Played": False, "LastPlayedDate": now_iso_s, **sub_dict})
    return Response(status_code=204)

async def _broadcast_ws_user_data(uid: str, item_id: str, ud_dict: dict, extra_ids: list = None):
    if not ACTIVE_WS:
        return
    all_ids = [item_id] + [x for x in (extra_ids or []) if x and x != item_id]
    ud_entries = [{
        "ItemId": iid_w,
        "Key": iid_w,
        "PlaybackPositionTicks": ud_dict.get("PlaybackPositionTicks", 0),
        "PlayCount": ud_dict.get("PlayCount", 0),
        "IsFavorite": bool(ud_dict.get("IsFavorite", False)),
        "Played": bool(ud_dict.get("Played", False)),
        "LastPlayedDate": ud_dict.get("LastPlayedDate")
    } for iid_w in all_ids]
    msg = json.dumps({
        "MessageType": "UserDataChanged",
        "MessageId": uuid.uuid4().hex,
        "ServerId": SERVER_ID,
        "Data": {
            "UserId": uid,
            "UserDataList": ud_entries
        }
    })
    lib_msg = json.dumps({
        "MessageType": "LibraryChanged",
        "MessageId": uuid.uuid4().hex,
        "ServerId": SERVER_ID,
        "Data": {"ItemsUpdated": all_ids, "ItemsAdded": [], "ItemsRemoved": [], "FoldersUpdated": [SERIES_VIEW_ID, MOVIES_VIEW_ID]}
    })
    for ws in list(ACTIVE_WS):
        try:
            await ws.send_text(msg)
        except Exception:
            ACTIVE_WS.discard(ws)

async def _bg_hydrate_and_push_next_ep(session: dict, uid: str, sid_m: str, cur_pos: tuple, now_iso_mp: str):
    try:
        s_num = sid_m.replace("series_", "")
        _, all_eps, _ = await _fetch_series_detail_locked(session, s_num, f"{session['username']}_{s_num}")
        if not all_eps:
            return
        for _cand_m in all_eps:
            _cp = (int(_cand_m.get("ParentIndexNumber") or 0), int(_cand_m.get("IndexNumber") or 0))
            if _cp <= cur_pos:
                continue
            _st_cm = await asyncio.to_thread(db.get_watch_state, uid, _cand_m["Id"])
            if not _st_cm or not _st_cm.get("played"):
                _nxt = dict(_cand_m)
                _nxt["ParentBackdropItemId"] = sid_m
                _nxt["ParentBackdropImageTags"] = [f"bd_{sid_m}"]
                _nxt.pop("BackdropImageTags", None)
                _nxt["UserData"] = {"PlaybackPositionTicks": (_st_cm.get("ticks", 0) if _st_cm else 0), "Played": False, "LastPlayedDate": now_iso_mp}
                _nuc = getattr(app.state, "nextup_cache", None)
                if isinstance(_nuc, dict) and uid in _nuc:
                    _cur_l = [x for x in _nuc[uid].get("items", []) if x.get("SeriesId") != sid_m]
                    _nuc[uid]["items"] = [_nxt] + _cur_l
                    _nuc[uid]["ts"] = time.time()
                await _broadcast_ws_user_data(uid, _nxt["Id"], _nxt["UserData"])
                break
    except Exception:
        pass

async def _expand_season_or_series_eps(session: dict, item_id: str) -> list:
    if item_id.startswith("season_"):
        parts = item_id.split("_")
        if len(parts) >= 3:
            _, all_eps, _ = await fetch_series_detail(session, parts[1])
            return [e for e in all_eps if e.get("SeasonId") == item_id]
    elif item_id.startswith("series_"):
        s_num = item_id.replace("series_", "")
        _, all_eps, _ = await fetch_series_detail(session, s_num)
        return list(all_eps)
    return []

@app.post("/UserPlayedItems/{item_id}")
@app.post("/Users/{user_id}/PlayedItems/{item_id}")
async def mark_item_played(request: Request, item_id: str, user_id: str = ""):
    session = get_session(request)
    uid = session["user_id"]
    now_iso_mp = datetime.now(timezone.utc).isoformat()
    _UNPLAYED_MEM_CACHE["played_by_user"].pop(uid, None)
    if item_id.startswith(("season_", "series_")):
        child_eps = await _expand_season_or_series_eps(session, item_id)
        def _bulk_play():
            all_state = _get_pb_mem()
            u_map = all_state.setdefault(uid, {})
            u_map.setdefault(item_id, {"PlaybackPositionTicks": 0, "PlayCount": 0, "IsFavorite": False, "Played": False}).update({"PlaybackPositionTicks": 0, "Played": True, "PlayCount": 1, "LastPlayedDate": now_iso_mp})
            sid_bulk = f"series_{item_id.split('_')[1]}" if item_id.startswith("season_") else item_id
            u_map.setdefault(sid_bulk, {"PlaybackPositionTicks": 0, "PlayCount": 0, "IsFavorite": False, "Played": False}).update({"_LiveWatched": True, "HideFromResume": False})
            for ep_o in child_eps:
                eid_b = ep_o["Id"]
                db.upsert_single_item(uid, ep_o)
                db.update_watch(uid, eid_b, ticks=0, played=True)
                u_map.setdefault(eid_b, {"PlaybackPositionTicks": 0, "PlayCount": 0, "IsFavorite": False, "Played": False}).update({"PlaybackPositionTicks": 0, "Played": True, "PlayCount": 1, "LastPlayedDate": now_iso_mp})
                for _alt_b in (ep_o.get("_AltSources") or []):
                    if _alt_b.get("id") and _alt_b["id"] != eid_b:
                        db.update_watch(uid, _alt_b["id"], ticks=0, played=True)
            save_json(PLAYBACK_FILE, all_state)
        await asyncio.to_thread(_bulk_play)
        _UNPLAYED_MEM_CACHE["played_by_user"].pop(uid, None)
        app.state.nextup_cache = {}
        res_ud = {"Played": True, "PlaybackPositionTicks": 0, "PlayCount": 1, "LastPlayedDate": now_iso_mp}
        asyncio.create_task(_broadcast_ws_user_data(uid, item_id, res_ud, [e["Id"] for e in child_eps]))
        return res_ud
    it_mp = None
    for cached in SERIES_INFO_CACHE.values():
        if item_id in cached["by_id"]:
            it_mp = cached["by_id"][item_id]
            break
    if not it_mp:
        it_mp = await asyncio.to_thread(db.get_item_by_id, uid, item_id)

    def _persist_played_sync():
        if it_mp:
            db.upsert_single_item(uid, it_mp)
        db.update_watch(uid, item_id, ticks=0, played=True)
        for _alt_p in ((it_mp or {}).get("_AltSources") or []):
            if _alt_p.get("id") and _alt_p["id"] != item_id:
                db.update_watch(uid, _alt_p["id"], ticks=0, played=True)
        all_state = _get_pb_mem()
        u_map = all_state.setdefault(uid, {})
        u_map.setdefault(item_id, {"PlaybackPositionTicks": 0, "PlayCount": 0, "IsFavorite": False, "Played": False}).update(
            {"PlaybackPositionTicks": 0, "Played": True, "PlayCount": 1, "LastPlayedDate": now_iso_mp}
        )
        if it_mp and it_mp.get("SeriesId"):
            u_map.setdefault(it_mp["SeriesId"], {"PlaybackPositionTicks": 0, "PlayCount": 0, "IsFavorite": False, "Played": False}).update(
                {"_LiveWatched": True, "HideFromResume": False}
            )
            if isinstance(u_map.get("__emby_nu_ep_ids__"), list):
                u_map["__emby_nu_ep_ids__"] = [x for x in u_map["__emby_nu_ep_ids__"] if x != item_id]
        save_json(PLAYBACK_FILE, all_state)

    asyncio.create_task(asyncio.to_thread(_persist_played_sync))

    _nuc = getattr(app.state, "nextup_cache", None)
    found_next_in_ram = False
    if isinstance(_nuc, dict) and uid in _nuc:
        _cur_list = [x for x in _nuc[uid].get("items", []) if x.get("Id") != item_id]
        if it_mp and it_mp.get("SeriesId"):
            _sid_m = it_mp["SeriesId"]
            _cur_pos = (int(it_mp.get("ParentIndexNumber") or 0), int(it_mp.get("IndexNumber") or 0))
            _eps_m = (getattr(app.state, "eps_by_ser_mem", None) or {}).get(_sid_m) or {}
            if _eps_m:
                _sorted_m = sorted(_eps_m.values(), key=lambda x: (int(x.get("ParentIndexNumber") or 1), int(x.get("IndexNumber") or 1)))
                for _cand_m in _sorted_m:
                    _cp = (int(_cand_m.get("ParentIndexNumber") or 0), int(_cand_m.get("IndexNumber") or 0))
                    if _cp <= _cur_pos:
                        continue
                    _st_cm = await asyncio.to_thread(db.get_watch_state, uid, _cand_m["Id"])
                    if not _st_cm or not _st_cm.get("played"):
                        _nxt = dict(_cand_m)
                        _nxt["ParentBackdropItemId"] = _sid_m
                        _nxt["ParentBackdropImageTags"] = [f"bd_{_sid_m}"]
                        _nxt.pop("BackdropImageTags", None)
                        _nxt["UserData"] = {"PlaybackPositionTicks": (_st_cm.get("ticks", 0) if _st_cm else 0), "Played": False, "LastPlayedDate": now_iso_mp}
                        _cur_list = [_nxt] + [x for x in _cur_list if x.get("SeriesId") != _sid_m]
                        found_next_in_ram = True
                        break
            if not found_next_in_ram:
                asyncio.create_task(_bg_hydrate_and_push_next_ep(session, uid, _sid_m, _cur_pos, now_iso_mp))
        _nuc[uid]["items"] = _cur_list
        _nuc[uid]["ts"] = time.time()
    res_ud = {"Played": True, "PlaybackPositionTicks": 0, "PlayCount": 1, "LastPlayedDate": now_iso_mp}
    asyncio.create_task(_broadcast_ws_user_data(uid, item_id, res_ud))
    return res_ud

@app.delete("/UserPlayedItems/{item_id}")
@app.delete("/Users/{user_id}/PlayedItems/{item_id}")
async def mark_item_unplayed(request: Request, item_id: str, user_id: str = ""):
    session = get_session(request)
    uid = session["user_id"]
    _UNPLAYED_MEM_CACHE["played_by_user"].pop(uid, None)
    if item_id.startswith(("season_", "series_")):
        child_eps = await _expand_season_or_series_eps(session, item_id)
        def _bulk_unplay():
            all_state = _get_pb_mem()
            u_map = all_state.setdefault(uid, {})
            u_map.setdefault(item_id, {"PlaybackPositionTicks": 0, "PlayCount": 0, "IsFavorite": False, "Played": False}).update({"PlaybackPositionTicks": 0, "Played": False, "PlayCount": 0})
            for ep_o in child_eps:
                eid_b = ep_o["Id"]
                db.update_watch(uid, eid_b, ticks=0, played=False)
                u_map.setdefault(eid_b, {"PlaybackPositionTicks": 0, "PlayCount": 0, "IsFavorite": False, "Played": False}).update({"PlaybackPositionTicks": 0, "Played": False, "PlayCount": 0})
                for _alt_b in (ep_o.get("_AltSources") or []):
                    if _alt_b.get("id") and _alt_b["id"] != eid_b:
                        db.update_watch(uid, _alt_b["id"], ticks=0, played=False)
            save_json(PLAYBACK_FILE, all_state)
        await asyncio.to_thread(_bulk_unplay)
        _UNPLAYED_MEM_CACHE["played_by_user"].pop(uid, None)
        app.state.nextup_cache = {}
        res_ud = {"Played": False, "PlaybackPositionTicks": 0, "PlayCount": 0}
        asyncio.create_task(_broadcast_ws_user_data(uid, item_id, res_ud, [e["Id"] for e in child_eps]))
        return res_ud
    db.update_watch(uid, item_id, ticks=0, played=False)
    _it_alt_u = db.get_item_by_id(uid, item_id) or {}
    for _alt_u in (_it_alt_u.get("_AltSources") or []):
        if _alt_u.get("id") and _alt_u["id"] != item_id:
            db.update_watch(uid, _alt_u["id"], ticks=0, played=False)
    update_user_item_state(uid, item_id, {"PlaybackPositionTicks": 0, "Played": False, "PlayCount": 0})
    app.state.nextup_cache = {}
    res_ud = {"Played": False, "PlaybackPositionTicks": 0, "PlayCount": 0}
    asyncio.create_task(_broadcast_ws_user_data(uid, item_id, res_ud))
    return res_ud

async def _attach_home_backdrops(session: dict, items: list):
    if not items:
        return items
    _, vod_by_id = await fetch_dispatcharr_vod(session)
    _, ser_by_id = await fetch_dispatcharr_series(session)
    out = []
    for raw in items:
        it = dict(raw)
        iid = it.get("Id", "")
        sid = it.get("SeriesId", "")
        live = vod_by_id.get(iid) or ser_by_id.get(iid)
        if live:
            if not it.get("BackdropImageTags") and live.get("BackdropImageTags"):
                it["BackdropImageTags"] = list(live["BackdropImageTags"])
            if not (it.get("ImageTags") or {}).get("Primary") and (live.get("ImageTags") or {}).get("Primary"):
                it.setdefault("ImageTags", {})["Primary"] = live["ImageTags"]["Primary"]
        if sid:
            it["ParentBackdropItemId"] = sid
            it["ParentBackdropImageTags"] = [f"bd_{sid}"]
            it.pop("BackdropImageTags", None)
        else:
            it["BackdropImageTags"] = [f"bd_{iid}"]
        out.append(it)
    return out

@app.delete("/PlayingItems/{item_id}")
@app.delete("/Users/{user_id}/PlayingItems/{item_id}")
async def remove_from_continue_watching(request: Request, item_id: str, user_id: str = ""):
    session = get_session(request)
    uid = session["user_id"]
    db.update_watch(uid, item_id, ticks=0)
    update_user_item_state(uid, item_id, {"PlaybackPositionTicks": 0, "HideFromResume": True})
    it = db.get_item_by_id(uid, item_id)
    if it:
        sn_hide = _norm_title_str(it.get("SeriesName") or (it.get("Name") if it.get("Type") == "Series" else "") or "")
        if sn_hide:
            _pb_h = _get_pb_mem().setdefault(uid, {})
            _hn_list = set(_pb_h.get("__emby_hidden_norms__") or [])
            _hn_list.add(sn_hide)
            _pb_h["__emby_hidden_norms__"] = sorted(_hn_list)
            save_json(PLAYBACK_FILE, _get_pb_mem())
        if it.get("SeriesId"):
            update_user_item_state(uid, it["SeriesId"], {"HideFromResume": True})
    _nuc = getattr(app.state, "nextup_cache", None)
    if isinstance(_nuc, dict) and uid in _nuc:
        _ser_hide = it.get("SeriesId") if it else None
        _nuc[uid]["items"] = [x for x in _nuc[uid].get("items", []) if x.get("Id") != item_id and (not _ser_hide or x.get("SeriesId") != _ser_hide)]
        _nuc[uid]["ts"] = time.time()
    res_ud = {"PlaybackPositionTicks": 0, "HideFromResume": True, "Played": False}
    asyncio.create_task(_broadcast_ws_user_data(uid, item_id, res_ud))
    return res_ud

@app.get("/UserItems/Resume")
@app.get("/Users/{user_id}/Items/Resume")
async def get_resume_items_sqlite(request: Request, Limit: int = Query(default=20)):
    session = get_session(request)
    uid = session["user_id"]
    u_pb = _get_pb_mem().get(uid, {})
    dvr_cw_recs = []
    try:
        all_recs = await dvr._build_enriched_recordings(session)
        for r in all_recs:
            rid = r.get("Id", "")
            ud_r = r.get("UserData") or {}
            if ud_r.get("Played") or (isinstance(u_pb.get(rid), dict) and u_pb[rid].get("HideFromResume")):
                continue
            r_cp = dict(r)
            ud_cp = dict(ud_r)
            rt_r = int(r_cp.get("RunTimeTicks") or 0)
            if int(ud_cp.get("PlaybackPositionTicks") or 0) <= 10_000_000 and rt_r > 0:
                ud_cp["PlaybackPositionTicks"] = max(10_000_000, int(rt_r * 0.03))
                ud_cp["PlayedPercentage"] = 3.0
            ud_cp.setdefault("LastPlayedDate", r_cp.get("EndDate") or r_cp.get("StartDate") or datetime.now(timezone.utc).isoformat())
            r_cp["UserData"] = ud_cp
            dvr_cw_recs.append(r_cp)
    except Exception:
        pass
    dvr_cw_ids = {x["Id"] for x in dvr_cw_recs}
    eff_limit = max(Limit, 50)
    raw_items = dvr_cw_recs + [
        x for x in await _attach_home_backdrops(session, db.get_resume_items(uid, limit=eff_limit * 5))
        if x.get("Id") not in dvr_cw_ids and not str(x.get("Id", "")).startswith(("sxm_", "sxmalb_", "sxmart_", "live_")) and not u_pb.get(x.get("Id", ""), {}).get("HideFromResume")
        and not u_pb.get(x.get("SeriesId", ""), {}).get("HideFromResume")
        and not u_pb.get(x.get("Id", ""), {}).get("Played")
        and not db.get_watch_state(uid, x.get("Id", "")).get("played")
        and int((x.get("UserData") or {}).get("PlaybackPositionTicks") or u_pb.get(x.get("Id", ""), {}).get("PlaybackPositionTicks") or 0) > 0
        and str((x.get("UserData") or {}).get("LastPlayedDate") or u_pb.get(x.get("Id", ""), {}).get("LastPlayedDate") or "") > "1970-01-02"
        and (x.get("Type") != "Episode" or not x.get("SeriesId") or _get_series_unplayed_count(uid, x.get("SeriesId")) > 0)
    ]
    earliest_by_series = {}
    for it in raw_items:
        if it.get("Type") == "Episode":
            sk = _series_identity_key(it.get("SeriesName") or "", it.get("ProductionYear"))
            pos = (int(it.get("ParentIndexNumber") or 999), int(it.get("IndexNumber") or 999))
            prev = earliest_by_series.get(sk)
            if not prev or pos < prev[0]:
                earliest_by_series[sk] = (pos, it)
    deduped, seen_keys = [], set()
    for it in raw_items:
        if it.get("Type") == "Episode":
            sk = _series_identity_key(it.get("SeriesName") or "", it.get("ProductionYear"))
            dk = ("ep", sk)
            if dk in seen_keys:
                continue
            seen_keys.add(dk)
            deduped.append(earliest_by_series[sk][1])
        else:
            dk = ("mov", _norm_title_str(it.get("Name", "")))
            if dk in seen_keys:
                continue
            seen_keys.add(dk)
            deduped.append(it)
        if len(deduped) >= eff_limit:
            break
    deduped.sort(key=lambda x: str((x.get("UserData") or {}).get("LastPlayedDate") or u_pb.get(x.get("Id", ""), {}).get("LastPlayedDate") or ""), reverse=True)
    ep_sids = list({it["SeriesId"] for it in deduped if it.get("Type") == "Episode" and it.get("SeriesId")})
    if ep_sids:
        try:
            ph = ",".join("?" for _ in ep_sids)
            with db.get_conn() as conn:
                tot_rows = conn.execute(f"SELECT series_id, COUNT(*) AS c FROM items WHERE user_id=? AND type='Episode' AND series_id IN ({ph}) GROUP BY series_id", [uid] + ep_sids).fetchall()
                pl_rows = conn.execute(f"SELECT i.series_id, COUNT(*) AS c FROM watch_state w JOIN items i ON w.user_id=i.user_id AND w.item_id=i.id WHERE w.user_id=? AND w.played=1 AND i.type='Episode' AND i.series_id IN ({ph}) GROUP BY i.series_id", [uid] + ep_sids).fetchall()
            tot_m = {r["series_id"]: int(r["c"]) for r in tot_rows}
            pl_m = {r["series_id"]: int(r["c"]) for r in pl_rows}
            for it in deduped:
                sid_r = it.get("SeriesId")
                if it.get("Type") == "Episode" and sid_r in tot_m:
                    unp = max(0, tot_m[sid_r] - pl_m.get(sid_r, 0))
                    if unp > 0:
                        it.setdefault("UserData", {})["UnplayedItemCount"] = unp
                        it["SeriesUnplayedItemCount"] = unp
        except Exception:
            pass
    for it in deduped:
        if it.get("Type") == "Episode" and it.get("SeriesId"):
            sid_r = it["SeriesId"]
            try:
                unp = _get_series_unplayed_count(uid, sid_r)
                if unp > 0:
                    it.setdefault("UserData", {})["UnplayedItemCount"] = unp
                    if it.get("SeriesPrimaryImageTag"):
                        it["SeriesPrimaryImageTag"] = f"unp_{unp}"
                    if isinstance(it.get("ImageTags"), dict) and "Primary" in it["ImageTags"]:
                        it["ImageTags"] = dict(it["ImageTags"])
                        it["ImageTags"]["Primary"] = f"unp_{unp}"
            except Exception:
                pass
    return {"Items": deduped, "TotalRecordCount": len(deduped)}

@app.get("/Shows/NextUp")
async def get_next_up_sqlite(request: Request, Limit: int = Query(default=15), SeriesId: str = Query(default="")):
    session = get_session(request)
    uid = session["user_id"]
    if isinstance(SeriesId, str) and SeriesId:
        sid_num = SeriesId.replace("series_", "")
        try:
            _, all_eps, _ = await fetch_series_detail(session, sid_num)
            played_eps = [e for e in db.get_played_episodes(uid, limit=100) if e.get("SeriesId") == SeriesId]
            last_pos = max(((int(e.get("ParentIndexNumber") or 0), int(e.get("IndexNumber") or 0)) for e in played_eps), default=(0, 0))
            series_nu = []
            for cand in all_eps:
                db.upsert_single_item(uid, cand)
                c_pos = (int(cand.get("ParentIndexNumber") or 0), int(cand.get("IndexNumber") or 0))
                if c_pos <= last_pos:
                    continue
                st_w = db.get_watch_state(uid, cand["Id"])
                if not st_w or not st_w.get("played"):
                    if st_w and st_w.get("ticks", 0) > 0:
                        cand["UserData"] = {"PlaybackPositionTicks": st_w["ticks"], "Played": False}
                    series_nu.append(cand)
                    if len(series_nu) >= Limit:
                        break
            series_nu = await _attach_home_backdrops(session, series_nu)
            return {"Items": series_nu, "TotalRecordCount": len(series_nu)}
        except Exception:
            return {"Items": [], "TotalRecordCount": 0}
    nu_cache = getattr(app.state, "nextup_cache", None)
    if nu_cache is None:
        nu_cache = {}
        app.state.nextup_cache = nu_cache
    c_ent = nu_cache.get(uid)
    now_t = time.time()
    # Only return from cache if it has items AND is less than 120s old
    if c_ent and isinstance(c_ent.get("items"), list) and c_ent.get("items") and (now_t - c_ent.get("ts", 0)) < 120:
        _c_sub = _apply_episode_unplayed_badges(uid, [dict(x) for x in c_ent["items"][:max(Limit, 50)]])
        return {"Items": _c_sub, "TotalRecordCount": len(c_ent["items"])}

    Limit = max(Limit, 50)
    played_eps = await asyncio.to_thread(db.get_played_episodes, uid, 20000)

    # 1. Collect all series actively in Resume (in-progress) so Next Up NEVER duplicates them!
    resume_series_keys = set()
    resume_ep_ids = set()
    for r_it in await asyncio.to_thread(db.get_resume_items, uid, 60):
        if r_it.get("Id"):
            resume_ep_ids.add(r_it["Id"])
        if r_it.get("Type") == "Episode":
            r_sk = _series_identity_key(r_it.get("SeriesName") or "", r_it.get("ProductionYear"))
            if r_sk:
                resume_series_keys.add(r_sk)

    u_pb_nu = _get_pb_mem().get(uid, {})
    hidden_norms = set(u_pb_nu.get("__emby_hidden_norms__") or [])
    for _hk, _hv in u_pb_nu.items():
        if str(_hk).startswith("series_") and isinstance(_hv, dict) and _hv.get("HideFromResume"):
            _hit_s = db.get_item_by_id(uid, _hk)
            if _hit_s and _hit_s.get("Name"):
                hidden_norms.add(_series_identity_key(_hit_s.get("Name") or "", _hit_s.get("ProductionYear")))

    final_nu_list = []
    seen_series = set(resume_series_keys)  # Supress any series already in Resume!
    seen_episodes = set(resume_ep_ids)     # Suppress any episode already in Resume!

    # 2. Add explicit Emby Next Up items (if not already in Resume or seen)
    for _nid in (u_pb_nu.get("__emby_nu_ep_ids__") or []):
        if _nid in seen_episodes:
            continue
        _nit = db.get_item_by_id(uid, _nid)
        if not _nit:
            continue
        _st_n = db.get_watch_state(uid, _nid)
        if _st_n and _st_n.get("played"):
            continue
        _sn = _series_identity_key(_nit.get("SeriesName") or "", _nit.get("ProductionYear"))
        if _sn in seen_series or _sn in hidden_norms:
            continue

        seen_series.add(_sn)
        seen_episodes.add(_nid)

        _prev_lp = ""
        with db.get_conn() as _cn:
            _pr = _cn.execute("SELECT MAX(w.last_played) FROM watch_state w JOIN items i ON w.user_id=i.user_id AND w.item_id=i.id WHERE w.user_id=? AND w.played=1 AND i.data_json LIKE ?", (uid, f'%"SeriesId": "{_nit.get("SeriesId", "")}"%')).fetchone()
            if _pr and _pr[0]:
                _prev_lp = _pr[0]
        _lp_n = u_pb_nu.get(_nid, {}).get("LastPlayedDate") or _prev_lp or "1970-01-01T00:00:00+00:00"
        _nit["UserData"] = {"PlaybackPositionTicks": (_st_n.get("ticks", 0) if _st_n else 0), "Played": False, "LastPlayedDate": _lp_n}
        final_nu_list.append(_nit)

    # 3. Find latest played position for remaining active series
    best_by_series = {}
    for ep in played_eps:
        sid = ep.get("SeriesId", "")
        if not sid or u_pb_nu.get(sid, {}).get("HideFromResume") or u_pb_nu.get(ep.get("Id", ""), {}).get("HideFromResume"):
            continue
        s_norm = _series_identity_key(ep.get("SeriesName") or "", ep.get("ProductionYear"))
        if s_norm in seen_series or s_norm in hidden_norms:
            continue
        pos = (int(ep.get("ParentIndexNumber") or 0), int(ep.get("IndexNumber") or 0))
        lp_v = str((ep.get("UserData") or {}).get("LastPlayedDate") or "")
        prev = best_by_series.get(s_norm)
        if not prev or pos > prev[0]:
            best_by_series[s_norm] = (pos, sid, ep, max(lp_v, prev[3] if prev else ""))
        elif lp_v > prev[3]:
            best_by_series[s_norm] = (prev[0], prev[1], prev[2], lp_v)

    def _fast_single_conn_nextup(cands_map):
        if not cands_map:
            return []
        found_nu = []
        with db.get_conn() as conn:
            ws_map = {r[0]: (r[1], r[2]) for r in conn.execute("SELECT item_id, ticks, played FROM watch_state WHERE user_id=?", (uid,)).fetchall()}
            eps_by_ser = getattr(app.state, "eps_by_ser_mem", None)
            if not eps_by_ser:
                ep_rows = conn.execute("SELECT data_json FROM items WHERE type='Episode'").fetchall()
                eps_by_ser = {}
                for r in ep_rows:
                    ej = json.loads(r[0])
                    esid = ej.get("SeriesId")
                    if esid and ej.get("Id"):
                        eps_by_ser.setdefault(esid, {})[ej["Id"]] = ej
                app.state.eps_by_ser_mem = eps_by_ser

        for s_norm, (last_pos, sid_c, last_ep_c, max_lp) in cands_map.items():
            ser_eps = list((eps_by_ser.get(sid_c) or {}).values())
            if not ser_eps:
                continue
            ser_eps.sort(key=lambda x: (int(x.get("ParentIndexNumber") or 1), int(x.get("IndexNumber") or 1)))
            for cand in ser_eps:
                c_pos = (int(cand.get("ParentIndexNumber") or 0), int(cand.get("IndexNumber") or 0))
                if c_pos <= last_pos:
                    continue
                ws = ws_map.get(cand["Id"])
                if not ws or not ws[1]:
                    if cand["Id"] in seen_episodes:
                        continue
                    cw_all = set(u_pb_nu.get("__emby_cw_norms__") or [])
                    _in_active_cw = (s_norm in cw_all) or (s_norm.split("_")[0] in cw_all) or bool(u_pb_nu.get(sid_c, {}).get("_LiveWatched"))
                    if not _in_active_cw:
                        _pdate = str(cand.get("PremiereDate") or "")[:10]
                        _cutoff = (datetime.now(timezone.utc) - timedelta(days=90)).strftime("%Y-%m-%d")
                        if not _pdate or _pdate < _cutoff:
                            break
                    from datetime import timedelta as _td_nu
                    cand_lp = max_lp if max_lp and str(max_lp) > "1970-01-02" else (datetime.now(timezone.utc) - _td_nu(hours=len(found_nu) * 4)).isoformat()
                    cand["UserData"] = {
                        "PlaybackPositionTicks": (ws[0] if ws else 0),
                        "Played": False,
                        "LastPlayedDate": cand_lp
                    }
                    found_nu.append(cand)
                    break
        return found_nu

    nu_hits = await asyncio.to_thread(_fast_single_conn_nextup, best_by_series)
    cw_all = set(u_pb_nu.get("__emby_cw_norms__") or [])

    # Strictly deduplicate so each series appears EXACTLY ONCE!
    seen_base_titles = set()
    for r_sk in resume_series_keys:
        seen_base_titles.add(r_sk.split("_")[0])

    # 1. Deduplicate primary Next Up items from explicit Emby nextup list
    deduped_primary = []
    for _nit in final_nu_list:
        base_t = _norm_title_str(_nit.get("SeriesName") or "")
        if base_t and base_t not in seen_base_titles:
            seen_base_titles.add(base_t)
            deduped_primary.append(_nit)

    # 2. Add candidates from nu_hits, keeping strictly 1 card per series (furthest progress)
    # Sort nu_hits by position descending so highest Season/Episode wins!
    nu_hits.sort(key=lambda x: (int(x.get("ParentIndexNumber") or 0), int(x.get("IndexNumber") or 0)), reverse=True)
    
    for _h in nu_hits:
        base_t = _norm_title_str(_h.get("SeriesName") or "")
        _hsn = _series_identity_key(_h.get("SeriesName") or "", _h.get("ProductionYear"))
        if not base_t or base_t in seen_base_titles:
            continue
        if _hsn in cw_all or (base_t in cw_all) or bool(u_pb_nu.get(_h.get("SeriesId", ""), {}).get("_LiveWatched")):
            seen_base_titles.add(base_t)
            deduped_primary.append(_h)

    deduped_primary.sort(key=lambda x: str((x.get("UserData") or {}).get("LastPlayedDate") or ""), reverse=True)
    next_up = deduped_primary
    next_up = _apply_episode_unplayed_badges(uid, await _attach_home_backdrops(session, next_up))
    nu_cache[uid] = {"ts": time.time(), "items": next_up}
    return {"Items": next_up[:max(Limit, 50)], "TotalRecordCount": len(next_up)}

SYNC_STATUS_FILE = "/data/sync_status.json"

def _cron_match_field(expr: str, val: int, min_v: int, max_v: int) -> bool:
    for part in expr.split(","):
        part = part.strip()
        if not part:
            continue
        step = 1
        if "/" in part:
            part, s_str = part.split("/", 1)
            step = max(1, int(s_str))
        if part == "*":
            lo, hi = min_v, max_v
        elif "-" in part:
            a, b = part.split("-", 1)
            lo, hi = int(a), int(b)
        else:
            lo = hi = int(part)
        if lo <= val <= hi and (val - lo) % step == 0:
            return True
    return False

def cron_matches_now(cron_expr: str, dt: datetime) -> bool:
    parts = (cron_expr or "").strip().split()
    if len(parts) != 5:
        return False
    dow = (dt.weekday() + 1) % 7
    try:
        return (
            _cron_match_field(parts[0], dt.minute, 0, 59)
            and _cron_match_field(parts[1], dt.hour, 0, 23)
            and _cron_match_field(parts[2], dt.day, 1, 31)
            and _cron_match_field(parts[3], dt.month, 1, 12)
            and _cron_match_field(parts[4], dow, 0, 6)
        )
    except Exception:
        return False

async def force_full_dispatcharr_sync():
    sessions = load_json(SESSIONS_FILE)
    sess = next(iter(sessions.values()), None) if isinstance(sessions, dict) else None
    if not sess:
        g_cfg = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG)
        u = (g_cfg.get("dispatcharrUser") or os.getenv("DISPATCHARR_USER") or "").strip()
        p = (g_cfg.get("dispatcharrPass") or os.getenv("DISPATCHARR_PASS") or "").strip()
        if u and p:
            sess = {"user_id": "563a127d-87fe-5d90-bc5e-a719a2965f50", "username": u, "password": p}
            save_json(SESSIONS_FILE, {"admin_bootstrap_session": sess})
    if not sess:
        return {"ok": False, "detail": "No active session. Please enter Dispatcharr Username & Password in Admin UI."}
    uname, uid = sess["username"], sess["user_id"]
    meta_by_key, mov_ws_snap, ep_ws_snap = {}, [], []
    with db.get_conn() as conn:
        for r in conn.execute("SELECT type, name, year, data_json FROM items WHERE type IN ('Movie', 'Series') AND data_json LIKE ?", ('%"Tmdb"%',)).fetchall():
            dj = json.loads(r[3])
            nn = _norm_title_str(r[1] or "")
            if nn:
                meta_by_key[(r[0], nn, r[2] or 0)] = (dj.get("ProviderIds"), dj.get("_TmdbBackdropUrl"), dj.get("BackdropImageTags"), dj.get("Genres"), dj.get("GenreItems"))
        for r in conn.execute("SELECT w.user_id, w.item_id, w.ticks, w.played, w.last_played, i.type, i.name, i.year, i.data_json FROM watch_state w JOIN items i ON w.user_id=i.user_id AND w.item_id=i.id").fetchall():
            dj = json.loads(r[8])
            if r[5] == "Movie":
                mov_ws_snap.append((r[0], r[1], _norm_title_str(r[6] or ""), r[7] or 0, r[2], r[3], r[4]))
            elif r[5] == "Episode":
                s_ident = _series_identity_key(dj.get("SeriesName") or "", dj.get("ProductionYear"))
                ep_ws_snap.append((r[0], r[1], s_ident, int(dj.get("ParentIndexNumber") or 1), int(dj.get("IndexNumber") or 0), r[2], r[3], r[4]))
        old_ser_dc = dict(conn.execute("SELECT id, date_created FROM items WHERE user_id=? AND type='Series'", (uid,)).fetchall())
        old_ser_names = {r[0]: _series_identity_key(r[1] or "", r[2]) for r in conn.execute("SELECT id, name, year FROM items WHERE type='Series'").fetchall()}
        conn.execute("DELETE FROM items WHERE user_id=? AND type IN ('Movie', 'Series')", (uid,))
        conn.commit()
    CHANNEL_CACHE.pop(uname, None); VOD_CACHE.pop(uname, None); SERIES_CACHE.pop(uname, None); SERIES_INFO_CACHE.clear(); _NORM_LIB_INDEX.clear()
    app.state.cg_resp_cache = {}; app.state.livetv_resp_cache = {}; app.state.chan_list_dict = None
    chans, _, _ = await fetch_dispatcharr_channels(sess)
    vods, _ = await fetch_dispatcharr_vod(sess)
    sers, _ = await fetch_dispatcharr_series(sess)
    new_mov_map, new_ser_map = {}, {}
    for it in (vods + sers):
        nn = _norm_title_str(it.get("Name") or "")
        yr = it.get("ProductionYear") or 0
        pm = meta_by_key.get((it.get("Type"), nn, yr)) or meta_by_key.get((it.get("Type"), nn, 0))
        if pm:
            if pm[0]: it.setdefault("ProviderIds", {}).update(pm[0])
            if pm[1]: it["_TmdbBackdropUrl"] = pm[1]
            if pm[2]: it["BackdropImageTags"] = pm[2]
            if len(pm) > 3 and pm[3]: it["Genres"] = pm[3]
            if len(pm) > 4 and pm[4]: it["GenreItems"] = pm[4]
        if it.get("Type") == "Movie" and nn:
            new_mov_map.setdefault((nn, yr), it["Id"]); new_mov_map.setdefault((nn, 0), it["Id"])
        elif it.get("Type") == "Series" and nn:
            s_ident = _series_identity_key(it.get("Name") or "", it.get("ProductionYear"))
            new_ser_map.setdefault(s_ident, []).append(it["Id"])
            new_ser_map.setdefault(nn, []).append(it["Id"])
    db.upsert_catalog(uid, vods + sers)
    pb_all = _get_pb_mem()
    migrated_ws = []
    stale_ws_ids = []

    # 1. Migrate Movies in watch_state and pb_all
    for u_i, old_id, nn, yr, ticks, played, lp in mov_ws_snap:
        nid = new_mov_map.get((nn, yr)) or new_mov_map.get((nn, 0))
        if nid and nid != old_id:
            migrated_ws.append((u_i, nid, ticks, played, lp))
            stale_ws_ids.append((u_i, old_id))
            if old_id in pb_all.get(u_i, {}):
                pb_all[u_i][nid] = pb_all[u_i].pop(old_id)

    # 2. Migrate Series Favorites and Settings in pb_all
    for u_i, u_state in list(pb_all.items()):
        if not isinstance(u_state, dict):
            continue
        for old_sid in list(u_state.keys()):
            if str(old_sid).startswith("series_"):
                s_norm = old_ser_names.get(old_sid)
                if s_norm:
                    new_sids = new_ser_map.get(s_norm) or []
                    if new_sids and new_sids[0] != old_sid:
                        new_sid = new_sids[0]
                        u_state[new_sid] = u_state.pop(old_sid)

    # 3. Migrate Episodes in watch_state and pb_all
    needed_sids = {sid for _, _, snn, _, _, _, _, _ in ep_ws_snap for sid in (new_ser_map.get(snn) or [])}
    ser_ep_lookup = {}
    for sid in needed_sids:
        try:
            _, eps_l, _ = await _fetch_series_detail_locked(sess, sid.replace("series_", ""), f"{uname}_{sid.replace('series_', '')}")
            ser_ep_lookup[sid] = {(int(e.get("ParentIndexNumber") or 1), int(e.get("IndexNumber") or 0)): e["Id"] for e in eps_l}
        except Exception:
            pass
    for u_i, old_id, snn, sn, en, ticks, played, lp in ep_ws_snap:
        nid = next((ser_ep_lookup.get(sid, {}).get((sn, en)) for sid in (new_ser_map.get(snn) or []) if ser_ep_lookup.get(sid, {}).get((sn, en))), None)
        if nid and nid != old_id:
            migrated_ws.append((u_i, nid, ticks, played, lp))
            stale_ws_ids.append((u_i, old_id))
            if old_id in pb_all.get(u_i, {}):
                pb_all[u_i][nid] = pb_all[u_i].pop(old_id)
            if old_id in (pb_all.get(u_i, {}).get("__emby_nu_ep_ids__") or []):
                pb_all[u_i]["__emby_nu_ep_ids__"] = [nid if x == old_id else x for x in pb_all[u_i]["__emby_nu_ep_ids__"]]

    # 4. Commit watch_state changes and delete old stale records
    with db.get_conn() as conn:
        if stale_ws_ids:
            conn.executemany("DELETE FROM watch_state WHERE user_id=? AND item_id=?", stale_ws_ids)
        if migrated_ws:
            conn.executemany("INSERT OR REPLACE INTO watch_state VALUES (?,?,?,?,?)", migrated_ws)
        # Purge orphan ghost episodes whose series no longer exists
        live_sids = {s["Id"] for s in sers}
        orphan_eps = []
        for r in conn.execute("SELECT id, data_json FROM items WHERE type='Episode'").fetchall():
            dj = json.loads(r[1]) if r[1] else {}
            if dj.get("SeriesId") and dj["SeriesId"] not in live_sids:
                orphan_eps.append((r[0],))
        if orphan_eps:
            conn.executemany("DELETE FROM items WHERE id=?", orphan_eps)
            conn.executemany("DELETE FROM watch_state WHERE item_id=?", orphan_eps)
        conn.commit()
    save_json(PLAYBACK_FILE, pb_all)

    # 5. Delta check for updated series
    try:
        u_pb_s = pb_all.get(uid, {})
        watched_sids = set()
        with db.get_conn() as _cns:
            for _rw in _cns.execute("SELECT DISTINCT json_extract(i.data_json, '$.SeriesId') FROM watch_state w JOIN items i ON w.item_id=i.id WHERE w.user_id=? AND i.type='Episode' AND (w.played=1 OR w.ticks>0)", (uid,)).fetchall():
                if _rw[0] and str(_rw[0]).startswith("series_") and not u_pb_s.get(_rw[0], {}).get("HideFromResume"):
                    watched_sids.add(_rw[0])
        changed_watched = [s["Id"] for s in sers if s["Id"] in watched_sids and str(s.get("DateCreated") or "") > str(old_ser_dc.get(s["Id"]) or "")]
        if changed_watched:
            sem_cw = asyncio.Semaphore(4)
            async def _upd_cw(sid_u):
                async with sem_cw:
                    try:
                        sn_u = sid_u.replace("series_", "")
                        await _fetch_series_detail_locked(sess, sn_u, f"{uname}_{sn_u}")
                    except Exception:
                        pass
            await asyncio.gather(*(_upd_cw(x) for x in changed_watched[:40]))
    except Exception:
        pass
    app.state.nextup_cache = {}
    _NORM_LIB_INDEX.clear()
    res = {"ok": True, "channels": len(chans), "movies": len(vods), "series": len(sers), "migratedWatchItems": len(migrated_ws), "lastSync": datetime.now(ZoneInfo(os.getenv("TZ") or "America/Chicago")).strftime("%Y-%m-%d %I:%M %p")}
    save_json(SYNC_STATUS_FILE, res)
    asyncio.create_task(asyncio.to_thread(_save_ram_snapshot_sync))
    return res

@app.get("/admin/api/sync-status")
async def get_sync_status():
    return load_json(SYNC_STATUS_FILE)

@app.post("/Moonfin/SyncLibrary")
@app.post("/admin/api/sync-library")
async def trigger_library_sync():
    res = await force_full_dispatcharr_sync()
    asyncio.create_task(_prewarm_tmdb_rows())
    return res

async def _periodic_dispatcharr_sync_loop():
    last_ran_min = ""
    while True:
        await asyncio.sleep(20)
        now = datetime.now()
        min_key = now.strftime("%Y-%m-%d %H:%M")
        if min_key == last_ran_min:
            continue
        g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG)
        if not g.get("autoSyncEnabled", True):
            continue
        cron_expr = (g.get("autoSyncCron") or "*/30 * * * *").strip()
        if cron_matches_now(cron_expr, now):
            last_ran_min = min_key
            try:
                await force_full_dispatcharr_sync()
                asyncio.create_task(_prewarm_tmdb_rows(wipe_index=True))
            except Exception:
                pass

@app.on_event("startup")
async def _start_periodic_sync():
    try:
        with db.get_conn() as conn:
            _ensure_tmdb_index(conn)
            for ck, iid in list(_TMDB_MATCH_CACHE.items()):
                if iid and ":" in ck:
                    parts = ck.split(":")
                    if len(parts) == 3:
                        conn.execute("INSERT OR REPLACE INTO tmdb_index (user_id, tmdb_id, item_id) VALUES (?, ?, ?)", (parts[0], parts[2], iid))
    except Exception:
        pass
    asyncio.create_task(_periodic_dispatcharr_sync_loop())
    class _DiscoveryProto(asyncio.DatagramProtocol):
        def __init__(self):
            self.transport = None
        def connection_made(self, transport):
            self.transport = transport
        def datagram_received(self, data, addr):
            msg = data.decode("utf-8", "ignore").lower()
            if ("jellyfinserver" in msg or "embyserver" in msg) and self.transport:
                dynamic_payload = json.dumps({
                    "Address": _get_server_broadcast_url(),
                    "Id": SERVER_ID.replace("-", ""),
                    "Name": _get_server_name()
                }).encode("utf-8")
                self.transport.sendto(dynamic_payload, addr)
    try:
        await asyncio.get_running_loop().create_datagram_endpoint(_DiscoveryProto, local_addr=("0.0.0.0", 7359), allow_broadcast=True)
        print("[DISCOVERY] Listening on UDP 7359")
    except Exception as ex:
        print(f"[DISCOVERY WARN] {ex}")
    async def _warm_guide_loop():
        while True:
            await asyncio.sleep(1500)
            s_all = load_json(SESSIONS_FILE)
            if isinstance(s_all, dict):
                seen_uids = set()
                for sv in s_all.values():
                    uid_w = sv.get("user_id") if isinstance(sv, dict) else None
                    if uid_w and uid_w not in seen_uids and sv.get("username") and sv.get("password"):
                        seen_uids.add(uid_w)
                        try:
                            EPG_CACHE["ts"] = 0
                            items_w, _, _ = await _build_dispatcharr_channels(sv)
                            allowed_w = filter_allowed_channels(items_w)
                            tmap_w = await dvr.get_active_timer_maps(uid_w)
                            ch_list_w, cg_out_w, pcats_w = [], [], set()
                            for c in allowed_w:
                                ci = attach_user_data(uid_w, c)
                                if ci.get("CurrentProgram"):
                                    ci["CurrentProgram"] = dvr.annotate_program_timer(ci["CurrentProgram"], tmap_w)
                                ch_list_w.append(ci)
                                cname = c.get("_CategoryName") or "General"
                                cg_out_w.append({"Id": ci["Id"], "Name": ci.get("Name", ""), "ChannelNumber": ci.get("ChannelNumber", ""), "ServerId": ci.get("ServerId", SERVER_ID), "Type": "TvChannel", "MediaType": "Video", "ImageTags": ci.get("ImageTags") or {}, "UserData": ci.get("UserData") or {}, "groups": [cname]})
                                for g in ((ci.get("CurrentProgram") or {}).get("Genres") or []):
                                    if g: pcats_w.add(str(g))
                            app.state.chan_list_dict = {"uid": uid_w, "ts": time.time(), "items": list(ch_list_w)}
                            if not isinstance(getattr(app.state, "livetv_resp_cache", None), dict):
                                app.state.livetv_resp_cache = {}
                            app.state.livetv_resp_cache[f"{uid_w}:0:0:False"] = json.dumps({"Items": ch_list_w, "TotalRecordCount": len(ch_list_w)}).encode("utf-8")
                            if cg_out_w:
                                if not isinstance(getattr(app.state, "cg_resp_cache", None), dict):
                                    app.state.cg_resp_cache = {}
                                app.state.cg_resp_cache[uid_w] = {"ts": time.time(), "bytes": json.dumps({"supported": True, "partial": False, "channels": cg_out_w, "programmeCategories": sorted(pcats_w)}).encode("utf-8")}
                        except Exception:
                            pass
            await asyncio.sleep(1500)
    asyncio.create_task(_warm_guide_loop())


async def _prewarm_tmdb_rows(wipe_index: bool = False):
    try:
        with db.get_conn() as conn:
            _ensure_tmdb_index(conn)
            if wipe_index:
                conn.execute("DELETE FROM tmdb_index")
                _TMDB_MATCH_CACHE.clear()
                _NORM_LIB_INDEX.clear()
        s_all = load_json(SESSIONS_FILE)
        if isinstance(s_all, dict):
            for _sv in s_all.values():
                if isinstance(_sv, dict) and _sv.get("username") and _sv.get("password"):
                    try:
                        await fetch_dispatcharr_vod(_sv)
                        await fetch_dispatcharr_series(_sv)
                        await fetch_dispatcharr_channels(_sv)
                    except Exception:
                        pass
        uids = list({v.get("user_id") for v in (s_all.values() if isinstance(s_all, dict) else []) if isinstance(v, dict) and v.get("user_id")})
        if not uids:
            with db.get_conn() as conn:
                uids = [r[0] for r in conn.execute("SELECT DISTINCT user_id FROM items").fetchall()]
        charts = ["movie/top_rated", "tv/top_rated", "trending/movie/week", "trending/tv/week", "movie/popular", "tv/popular", "movie/now_playing", "movie/upcoming", "tv/airing_today", "tv/on_the_air", "trending/movie/day", "trending/tv/day", "trending/all/week"]
        for ch in charts:
            data = await _tmdb_get(ch, {"page": 1})
            raw_res = (data or {}).get("results") or []
            hint = "tv" if ch.startswith("tv/") or "/tv/" in ch else "movie"
            to_chk = []
            for r in raw_res[:20]:
                is_tv_r = (hint == "tv" or bool(r.get("first_air_date")) or ("name" in r and "title" not in r))
                mt_r = "Series" if is_tv_r else "Movie"
                rel_r = r.get("release_date") or r.get("first_air_date") or ""
                yr_r = int(rel_r[:4]) if len(rel_r) >= 4 and rel_r[:4].isdigit() else None
                to_chk.append((mt_r, str(int(r.get("id") or 0)), r.get("title") or r.get("name") or "", yr_r, r.get("backdrop_path") or "", r.get("original_title") or r.get("original_name") or ""))
            for u in uids:
                await asyncio.to_thread(_match_tmdb_batch_sync, u, to_chk)
        print("[TMDB] Rebuilt tmdb_index with fresh post-sync item IDs!")
        if wipe_index and hasattr(admin_ui, "_run_tmdb_enrich_task"):
            asyncio.create_task(admin_ui._run_tmdb_enrich_task(active_only=True))
    except Exception as e:
        print("[TMDB] Prewarm error:", e)

_RAM_SNAP_FILE = "/data/ram_snapshot.pkl"

def _save_ram_snapshot_sync():
    try:
        import pickle
        s_all = load_json(SESSIONS_FILE)
        ltv_r = dict(getattr(app.state, "livetv_resp_cache", None) or {})
        cg_r = dict(getattr(app.state, "cg_resp_cache", None) or {})
        ch_d = getattr(app.state, "chan_list_dict", None)
        if isinstance(s_all, dict) and CHANNEL_CACHE:
            seen_u = set()
            for sv in s_all.values():
                if not isinstance(sv, dict) or not sv.get("user_id") or not sv.get("username"):
                    continue
                uid_s, un_s = sv["user_id"], sv["username"]
                if uid_s in seen_u:
                    continue
                seen_u.add(uid_s)
                items_s = (CHANNEL_CACHE.get(un_s) or {}).get("items") or []
                if items_s:
                    ch_list_s, cg_out_s, pcats_s = [], [], set()
                    for c in filter_allowed_channels(items_s):
                        ci = attach_user_data(uid_s, c)
                        ch_list_s.append(ci)
                        cname = c.get("_CategoryName") or "General"
                        cg_out_s.append({"Id": ci["Id"], "Name": ci.get("Name", ""), "ChannelNumber": ci.get("ChannelNumber", ""), "ServerId": ci.get("ServerId", SERVER_ID), "Type": "TvChannel", "MediaType": "Video", "ImageTags": ci.get("ImageTags") or {}, "UserData": ci.get("UserData") or {}, "groups": [cname]})
                        for g in ((ci.get("CurrentProgram") or {}).get("Genres") or []):
                            if g: pcats_s.add(str(g))
                    ch_d = {"uid": uid_s, "ts": time.time(), "items": list(ch_list_s)}
                    ltv_r[f"{uid_s}:0:0:False"] = json.dumps({"Items": ch_list_s, "TotalRecordCount": len(ch_list_s)}).encode("utf-8")
                    if cg_out_s:
                        cg_r[uid_s] = {"ts": time.time(), "bytes": json.dumps({"supported": True, "partial": False, "channels": cg_out_s, "programmeCategories": sorted(pcats_s)}).encode("utf-8")}
            app.state.chan_list_dict = ch_d
            app.state.livetv_resp_cache = ltv_r
            app.state.cg_resp_cache = cg_r
        eps_mem = getattr(app.state, "eps_by_ser_mem", None)
        if not eps_mem:
            with db.get_conn() as _cne:
                _erows = _cne.execute("SELECT data_json FROM items WHERE type='Episode'").fetchall()
            eps_mem = {}
            for _er in _erows:
                _ej = json.loads(_er[0])
                _esid = _ej.get("SeriesId")
                if _esid and _ej.get("Id"):
                    eps_mem.setdefault(_esid, {})[_ej["Id"]] = _ej
            app.state.eps_by_ser_mem = eps_mem
        snap = {
            "ts": time.time(),
            "vod": VOD_CACHE,
            "series": SERIES_CACHE,
            "channels": CHANNEL_CACHE,
            "epg": EPG_CACHE,
            "ltv_resp": ltv_r,
            "cg_resp": cg_r,
            "chan_dict": ch_d,

            "eps_mem": eps_mem,
        }
        tmp_f = _RAM_SNAP_FILE + ".tmp"
        with open(tmp_f, "wb") as f:
            pickle.dump(snap, f, protocol=pickle.HIGHEST_PROTOCOL)
        os.replace(tmp_f, _RAM_SNAP_FILE)
        print(f"[SSD SNAPSHOT] Saved RAM snapshot ({os.path.getsize(_RAM_SNAP_FILE) // 1024} KB)")
    except Exception as ex:
        print("[SSD SNAPSHOT SAVE WARN]", ex)

def _hydrate_caches_from_sqlite_sync() -> bool:
    t0 = time.time()
    try:
        if os.path.exists(_RAM_SNAP_FILE):
            import pickle
            with open(_RAM_SNAP_FILE, "rb") as f:
                snap = pickle.load(f)
            if isinstance(snap, dict) and (snap.get("vod") or snap.get("series")):
                now_ts = time.time()
                for k, v in (snap.get("vod") or {}).items():
                    v["ts"] = now_ts
                    VOD_CACHE[k] = v
                for k, v in (snap.get("series") or {}).items():
                    v["ts"] = now_ts
                    SERIES_CACHE[k] = v
                for k, v in (snap.get("channels") or {}).items():
                    v["ts"] = now_ts
                    CHANNEL_CACHE[k] = v
                if isinstance(snap.get("epg"), dict) and snap["epg"].get("by_epg_id"):
                    EPG_CACHE.update(snap["epg"])
                    EPG_CACHE["ts"] = now_ts
                if snap.get("ltv_resp"):
                    app.state.livetv_resp_cache = snap["ltv_resp"]
                if snap.get("cg_resp"):
                    for _cg_v in snap["cg_resp"].values():
                        if isinstance(_cg_v, dict):
                            _cg_v["ts"] = now_ts
                    app.state.cg_resp_cache = snap["cg_resp"]
                if snap.get("chan_dict"):
                    if isinstance(snap["chan_dict"], dict):
                        snap["chan_dict"]["ts"] = now_ts
                    app.state.chan_list_dict = snap["chan_dict"]

                if snap.get("eps_mem"):
                    app.state.eps_by_ser_mem = snap["eps_mem"]
                print(f"[FAST BOOT] Restored full RAM state from SSD snapshot in {time.time() - t0:.2f}s!")
                return True
    except Exception as ex:
        print("[FAST BOOT SNAPSHOT WARN]", ex)

    try:
        import gzip
        epg_disk = None
        if os.path.exists("/data/epg_cache.json.gz"):
            try:
                with gzip.open("/data/epg_cache.json.gz", "rt", encoding="utf-8") as _gzf:
                    epg_disk = json.load(_gzf)
            except Exception:
                pass
        if not epg_disk and os.path.exists("/data/epg_cache.json"):
            epg_disk = load_json("/data/epg_cache.json")
        if isinstance(epg_disk, dict) and epg_disk.get("by_epg_id"):
            EPG_CACHE["ts"] = float(epg_disk.get("ts") or now_ts)
            EPG_CACHE["by_epg_id"] = epg_disk["by_epg_id"]
            print(f"[STARTUP HYDRATE] Loaded EPG for {len(EPG_CACHE['by_epg_id'])} channels from disk (GZ/JSON)")
    except Exception as _ex:
        print("[STARTUP HYDRATE WARN]", _ex)
    try:
        conn = db.get_conn()
        u_rows = conn.execute("SELECT DISTINCT user_id FROM items").fetchall()
        s_all = load_json(SESSIONS_FILE)
        uid_to_uname = {}
        if isinstance(s_all, dict):
            for _sv in s_all.values():
                if isinstance(_sv, dict) and _sv.get("user_id") and _sv.get("username"):
                    uid_to_uname[_sv["user_id"]] = _sv["username"]
        now_ts = time.time()
        for ur in u_rows:
            uid = ur["user_id"]
            uname = uid_to_uname.get(uid) or uid
            m_rows = conn.execute("SELECT data_json FROM items WHERE user_id=? AND type='Movie'", (uid,)).fetchall()
            if m_rows:
                m_items = [json.loads(r["data_json"]) for r in m_rows]
                VOD_CACHE[uname] = {"ts": now_ts, "items": m_items, "by_id": {x["Id"]: x for x in m_items}, "cats": []}
            s_rows = conn.execute("SELECT data_json FROM items WHERE user_id=? AND type='Series'", (uid,)).fetchall()
            if s_rows:
                s_items = [json.loads(r["data_json"]) for r in s_rows]
                SERIES_CACHE[uname] = {"ts": now_ts, "items": s_items, "by_id": {x["Id"]: x for x in s_items}, "cats": []}
            print(f"[STARTUP HYDRATE] Loaded {len(m_rows)} movies & {len(s_rows)} series into RAM for {uname} in {time.time() - t0:.2f}s")
        conn.close()
        _save_ram_snapshot_sync()
    except Exception as ex:
        print("[STARTUP HYDRATE WARN]", ex)
    return False

@app.on_event("startup")
async def _on_startup_prewarm():
    app.state.server_ready = False
    fast_ok = await asyncio.to_thread(_hydrate_caches_from_sqlite_sync)
    s_all = load_json(SESSIONS_FILE)
    if not fast_ok:
        if isinstance(s_all, dict):
            for _sv in s_all.values():
                if isinstance(_sv, dict) and _sv.get("username") and _sv.get("password"):
                    await _refresh_channels_bg(_sv)
                    break
        if isinstance(s_all, dict):
            for _sv in s_all.values():
                if isinstance(_sv, dict) and _sv.get("user_id") and _sv.get("username"):
                    try:
                        from starlette.requests import Request as _Req
                        _fake_req = _Req({"type": "http", "headers": [], "query_string": b""})
                        await get_next_up_sqlite(_fake_req, Limit=50)
                    except Exception:
                        pass
                    break
        await asyncio.to_thread(_save_ram_snapshot_sync)
        app.state.server_ready = True
        print("[READY] Cold hydration complete — server ready for clients!")
        asyncio.create_task(_prewarm_tmdb_rows())
    else:
        app.state.server_ready = True
        print("[READY] Fast SSD snapshot loaded — server ready for clients!")
        async def _deferred_bg_refresh():
            await asyncio.sleep(120)
            if isinstance(s_all, dict):
                for _sv in s_all.values():
                    if isinstance(_sv, dict) and _sv.get("username") and _sv.get("password"):
                        await _refresh_channels_bg(_sv)
                        break
            await asyncio.to_thread(_save_ram_snapshot_sync)
        asyncio.create_task(_deferred_bg_refresh())


# --- Genres Implementation for Moonfin & Jellyfin Clients ---
import hashlib

_GENRE_CACHE = {"ts": 0, "genres": [], "by_id": {}, "by_name": {}}

# Filter out obvious non-genre IPTV provider categories
_EXCLUDED_GENRE_TAGS = {
    "4k movies", "4k series", "unlabeled movies", "unlabeled series",
    "amazon prime video", "netflix", "apple tv+", "disney+", "hulu",
    "paramount+", "peacock", "max", "general"
}

def _build_genre_catalog(target_type: str = None):
    now = time.time()
    cache_key = target_type or "all"
    if not hasattr(_build_genre_catalog, "_typed_cache"):
        _build_genre_catalog._typed_cache = {}
    cached = _build_genre_catalog._typed_cache.get(cache_key)
    if cached and (now - cached["ts"]) < 600:
        return cached["genres"], cached["by_id"], cached["by_name"]

    with db.get_conn() as conn:
        if target_type == "Movie":
            rows = conn.execute("SELECT type, data_json FROM items WHERE type = 'Movie'").fetchall()
        elif target_type == "Series":
            rows = conn.execute("SELECT type, data_json FROM items WHERE type = 'Series'").fetchall()
        else:
            rows = conn.execute("SELECT type, data_json FROM items WHERE type IN ('Movie', 'Series')").fetchall()

    counts = {}
    sample_art = {}

    for itype, raw in rows:
        if not raw:
            continue
        try:
            d = json.loads(raw)
        except Exception:
            continue
        g_raw = d.get("Genres") or []
        if isinstance(g_raw, str):
            g_raw = [x.strip() for x in g_raw.split(",") if x.strip()]

        primary_tag = (d.get("ImageTags") or {}).get("Primary")
        item_id = d.get("Id")

        matched_tmdb = set()
        for g in g_raw:
            g_clean = g.strip()
            if g_clean.lower() in OFFICIAL_TMDB_GENRES_LOWER:
                canonical = next((og for og in OFFICIAL_TMDB_GENRES if og.lower() == g_clean.lower()), g_clean)
                matched_tmdb.add(canonical)

        if matched_tmdb:
            for g_name in matched_tmdb:
                counts[g_name] = counts.get(g_name, 0) + 1
                if g_name not in sample_art and primary_tag and item_id:
                    sample_art[g_name] = (item_id, primary_tag)
        else:
            # Lump all items without official TMDB genres into "Genre Not Found"
            gnf = "Genre Not Found"
            counts[gnf] = counts.get(gnf, 0) + 1
            if gnf not in sample_art and primary_tag and item_id:
                sample_art[gnf] = (item_id, primary_tag)

    genres_list = []
    by_id = {}
    by_name = {}

    # Official genres sorted A-Z, with "Genre Not Found" at the end
    sorted_names = sorted([g for g in counts.keys() if g != "Genre Not Found"])
    if "Genre Not Found" in counts:
        sorted_names.append("Genre Not Found")

    for g_name in sorted_names:
        gid = "genre_" + hashlib.md5(g_name.lower().encode()).hexdigest()[:10]
        dto = {
            "Name": g_name,
            "ServerId": SERVER_ID,
            "Id": gid,
            "Type": "Genre",
            "IsFolder": True,
            "ItemCount": counts[g_name]
        }
        if g_name in sample_art:
            dto["ImageTags"] = {"Primary": sample_art[g_name][1]}
            dto["_SampleItemId"] = sample_art[g_name][0]
        genres_list.append(dto)
        by_id[gid] = dto
        by_name[g_name.lower()] = dto

    _GENRE_CACHE["ts"] = now
    _GENRE_CACHE["genres"] = genres_list
    _GENRE_CACHE["by_id"] = by_id
    _GENRE_CACHE["by_name"] = by_name
    _build_genre_catalog._typed_cache[cache_key] = {
        "ts": now,
        "genres": genres_list,
        "by_id": by_id,
        "by_name": by_name
    }
    return genres_list, by_id, by_name

@app.get("/Genres")
@app.get("/Users/{user_id}/Genres")
async def get_genres(
    request: Request,
    user_id: str = "",
    StartIndex: int = Query(default=0),
    Limit: int = Query(default=100),
    SearchTerm: str = Query(default=""),
    IncludeItemTypes: str = Query(default=None),
    parentId: str = Query(default=None)
):
    # Detect if request is filtered to Movie or Series only
    target_type = None
    types = (IncludeItemTypes or "").split(",")
    if "Movie" in types and "Series" not in types:
        target_type = "Movie"
    elif "Series" in types and "Movie" not in types:
        target_type = "Series"
    elif parentId in ("movies_view", "movies", "vod"):
        target_type = "Movie"
    elif parentId in ("series_view", "shows_view", "series", "shows"):
        target_type = "Series"

    all_g, _, _ = _build_genre_catalog(target_type=target_type)
    filtered = all_g
    if SearchTerm:
        st = SearchTerm.lower().strip()
        filtered = [g for g in filtered if st in g["Name"].lower()]
    
    total = len(filtered)
    paged = filtered[StartIndex:StartIndex + Limit] if Limit > 0 else filtered[StartIndex:]
    return {"Items": paged, "TotalRecordCount": total}

@app.get("/Genres/{name_or_id}")
@app.get("/Users/{user_id}/Genres/{name_or_id}")
async def get_single_genre(request: Request, name_or_id: str, user_id: str = ""):
    _, by_id, by_name = _build_genre_catalog()
    if name_or_id in by_id:
        return by_id[name_or_id]
    nl = name_or_id.lower()
    if nl in by_name:
        return by_name[nl]
    return {
        "Name": name_or_id,
        "ServerId": SERVER_ID,
        "Id": "genre_" + hashlib.md5(nl.encode()).hexdigest()[:10],
        "Type": "Genre",
        "IsFolder": True
    }
