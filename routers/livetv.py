"""
routers/livetv.py - Live TV Channels, EPG Programs, Channel Groups & Guide API
"""

import os
import time
import json
import re
import asyncio
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo
from fastapi import APIRouter, Request, Response, HTTPException, Query
import httpx
import admin_ui
import dvr
import siriusxm
import epg
import core

router = APIRouter(tags=["Live TV"])

_CHAN_LOCK = asyncio.Lock()
_CHAN_REFRESHING = set()

_ATTACH_USER_DATA_FN = None
_PREWARM_LOGOS_FN = None
_APP_REF = None


def init_livetv_hooks(app=None, attach_user_data_fn=None, prewarm_logos_fn=None):
    global _ATTACH_USER_DATA_FN, _PREWARM_LOGOS_FN, _APP_REF
    if app:
        _APP_REF = app
    if attach_user_data_fn:
        _ATTACH_USER_DATA_FN = attach_user_data_fn
    if prewarm_logos_fn:
        _PREWARM_LOGOS_FN = prewarm_logos_fn


def _attach_ud(uid: str, item: dict) -> dict:
    if _ATTACH_USER_DATA_FN:
        return _ATTACH_USER_DATA_FN(uid, item)
    ud = core.get_user_item_state(uid, item.get("Id", ""))
    it = dict(item)
    it["UserData"] = ud
    return it


def filter_allowed_channels(items: list):
    g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG)
    hidden_cats = set(str(x) for x in g.get("hiddenLiveCategories", []))
    hidden_chans = set(str(x) for x in g.get("hiddenLiveChannels", []))
    hide_sxm = False
    if not hidden_cats and not hidden_chans and not hide_sxm:
        return items
    return [c for c in items if c.get("_CategoryId") not in hidden_cats and c.get("Id") not in hidden_chans and not (hide_sxm and siriusxm.is_sxm_channel(c))]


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
    cached = core.CHANNEL_CACHE.get(uname)
    if cached and cached.get("items"):
        if (now_ts - cached.get("ts", 0)) > 1800:
            asyncio.create_task(_refresh_channels_bg(session))
        return cached["items"], cached.get("epg_map") or {}, cached.get("prog_by_id") or {}
    async with _CHAN_LOCK:
        cached = core.CHANNEL_CACHE.get(uname)
        if cached and cached.get("items"):
            return cached["items"], cached.get("epg_map") or {}, cached.get("prog_by_id") or {}
        return await _build_dispatcharr_channels(session)


async def _build_dispatcharr_channels(session: dict):
    uname = session["username"]
    now_ts = time.time()
    disp_url = core.get_dispatcharr_url()

    async with httpx.AsyncClient(timeout=30.0) as client:
        cat_r = await client.get(
            f"{disp_url}/player_api.php",
            params={"username": uname, "password": session["password"], "action": "get_live_categories"}
        )
        live_cats = cat_r.json() if cat_r.status_code == 200 and isinstance(cat_r.json(), list) else []
        live_cat_map = {str(c.get("category_id")): c.get("category_name", "General") for c in live_cats}

        resp = await client.get(
            f"{disp_url}/player_api.php",
            params={"username": uname, "password": session["password"], "action": "get_live_streams"}
        )
        streams = resp.json() if resp.status_code == 200 else []

        real_num_map = {}
        api_key = os.getenv("DISPATCHARR_API_KEY", "").strip()
        if api_key:
            try:
                nr = await client.get(f"{disp_url}/api/channels/channels/", headers={"X-API-Key": api_key})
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

    epg_data = await epg.fetch_xmltv_epg(session, disp_url)
    now_iso = datetime.now(timezone.utc).isoformat()
    fallback_start = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0).isoformat()
    fallback_end = (datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0) + timedelta(hours=3)).isoformat()

    items = []
    epg_map = {}
    prog_by_id = {}

    _local_tz = ZoneInfo(os.getenv("TZ") or "America/Chicago")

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
                "ServerId": core.SERVER_ID,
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
                "ServerId": core.SERVER_ID,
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
            "ServerId": core.SERVER_ID,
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

    core.CHANNEL_CACHE[uname] = {"ts": now_ts, "items": items, "epg_map": epg_map, "prog_by_id": prog_by_id, "has_epg": bool(epg_data)}
    if _APP_REF:
        _APP_REF.state.cg_resp_cache = {}
        _APP_REF.state.livetv_resp_cache = {}
        _APP_REF.state.chan_list_dict = None

    if _PREWARM_LOGOS_FN:
        asyncio.create_task(_PREWARM_LOGOS_FN(items))
    return items, epg_map, prog_by_id


# ---------------------------------------------------------
# LIVE TV ENDPOINTS
# ---------------------------------------------------------
@router.get("/LiveTv/Info")
async def get_livetv_info(request: Request):
    session = core.get_session(request)
    return {
        "Services": [{"Name": "Dispatcharr", "Status": "Ok"}],
        "IsEnabled": True,
        "EnabledUsers": [session["user_id"]]
    }


@router.get("/Moonfin/LiveTv/ChannelGroups")
async def get_moonfin_channel_groups(request: Request):
    session = core.get_session(request)
    uid = session["user_id"]
    cg_cache = getattr(request.app.state, "cg_resp_cache", None)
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
        ci = _attach_ud(uid, c)
        ch_out.append({
            "Id": ci["Id"],
            "Name": ci.get("Name", ""),
            "ChannelNumber": ci.get("ChannelNumber", ""),
            "ServerId": ci.get("ServerId", core.SERVER_ID),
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
            request.app.state.cg_resp_cache = cg_cache
        cg_cache[uid] = {"ts": time.time(), "bytes": payload}
    return Response(content=payload, media_type="application/json")


@router.get("/LiveTv/Channels")
@router.get("/LiveTv/Channels/Recommended")
async def get_livetv_channels(
    request: Request,
    StartIndex: int = Query(default=0),
    Limit: int = Query(default=0),
    IsFavorite: str = Query(default=""),
    Filters: str = Query(default="")
):
    session = core.get_session(request)
    uid = session["user_id"]
    fav_only = (IsFavorite.lower() == "true" or "IsFavorite" in Filters)
    ckey = f"{uid}:{StartIndex}:{Limit}:{fav_only}"
    rcache = getattr(request.app.state, "livetv_resp_cache", None)
    if isinstance(rcache, dict) and ckey in rcache:
        return Response(content=rcache.get(ckey), media_type="application/json")

    items, _, _ = await fetch_dispatcharr_channels(session)
    t_cache = getattr(request.app.state, "tmap_cache", None)
    if t_cache and (time.time() - t_cache[0]) < 15:
        tmap = t_cache[1]
    else:
        tmap = await dvr.get_active_timer_maps(session["user_id"])
        request.app.state.tmap_cache = (time.time(), tmap)
    cc = getattr(request.app.state, "chan_list_dict", None)
    if isinstance(cc, dict) and cc.get("uid") == uid and (time.time() - cc.get("ts", 0)) < 1800:
        allowed = list(cc.get("items") or [])
    else:
        allowed = []
        for c in filter_allowed_channels(items):
            ci = _attach_ud(uid, c)
            if ci.get("CurrentProgram"):
                ci["CurrentProgram"] = dvr.annotate_program_timer(ci["CurrentProgram"], tmap)
            allowed.append(ci)
        allowed.sort(key=lambda x: 0 if (x.get("UserData") or {}).get("IsFavorite") else 1)
        request.app.state.chan_list_dict = {"uid": uid, "ts": time.time(), "items": list(allowed)}

    if IsFavorite.lower() == "true" or "IsFavorite" in Filters:
        allowed = [c for c in allowed if c.get("UserData", {}).get("IsFavorite")]
    page = allowed[StartIndex:StartIndex + Limit] if Limit > 0 else allowed[StartIndex:]
    payload_bytes = json.dumps({"Items": page, "TotalRecordCount": len(allowed)}).encode("utf-8")
    rcache = getattr(request.app.state, "livetv_resp_cache", None)
    if not isinstance(rcache, dict):
        rcache = {}
        request.app.state.livetv_resp_cache = rcache
    rcache[ckey] = payload_bytes
    return Response(content=payload_bytes, media_type="application/json")


@router.get("/LiveTv/Programs/Recommended")
async def get_recommended_programs(request: Request, Limit: int = Query(default=15), IsAiring: str = Query(default="true")):
    session = core.get_session(request)
    uid = session["user_id"]
    items, _, _ = await fetch_dispatcharr_channels(session)
    tc = getattr(request.app.state, "tmap_dict", None)
    if isinstance(tc, dict) and (time.time() - tc.get("ts", 0)) < 15:
        tmap = tc.get("data")
    else:
        tmap = await dvr.get_active_timer_maps(session["user_id"])
        request.app.state.tmap_dict = {"ts": time.time(), "data": tmap}
    recs = []
    for c in filter_allowed_channels(items):
        ci = _attach_ud(uid, c)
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


@router.get("/LiveTv/Programs/{program_id}")
async def get_single_program(request: Request, program_id: str):
    session = core.get_session(request)
    _, _, prog_by_id = await fetch_dispatcharr_channels(session)
    if program_id in prog_by_id:
        tmap = await dvr.get_active_timer_maps(session["user_id"])
        return dvr.annotate_program_timer(prog_by_id[program_id], tmap)
    raise HTTPException(status_code=404, detail="Program not found")


@router.get("/LiveTv/Programs")
@router.post("/LiveTv/Programs")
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
    session = core.get_session(request)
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
        _u_pb_e = core.get_pb_mem().get(session["user_id"], {})
        _fav_cids = [k for k, v in _u_pb_e.items() if str(k).startswith("live_") and isinstance(v, dict) and v.get("IsFavorite") and k in epg_map]
        _rest_cids = [k for k in epg_map.keys() if k.startswith("live_") and k not in _fav_cids]
        target_ids = (_fav_cids + _rest_cids)[:150]
    tc = getattr(request.app.state, "tmap_dict", None)
    if isinstance(tc, dict) and (time.time() - tc.get("ts", 0)) < 15:
        tmap = tc.get("data")
    else:
        tmap = await dvr.get_active_timer_maps(session["user_id"])
        request.app.state.tmap_dict = {"ts": time.time(), "data": tmap}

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


@router.get("/LiveTv/Recordings")
@router.get("/LiveTv/Timers")
@router.get("/LiveTv/SeriesTimers")
async def get_livetv_empty(request: Request):
    core.get_session(request)
    return {"Items": [], "TotalRecordCount": 0}