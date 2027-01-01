"""
routers/playback.py - Favorites, Playback Sessions, Progress, Stopped & Played/Unplayed Endpoints
"""

import os
import time
import json
import uuid
import asyncio
from datetime import datetime, timezone
from fastapi import APIRouter, Request, Response, HTTPException
import admin_ui
import db
import core

router = APIRouter(tags=["Playback & Watch State"])

# Extensible hooks for Dispatcharr series/item lookups
_FIND_ITEM_FN = None
_FETCH_SERIES_DETAIL_FN = None
_DETECT_CREDITS_FN = None
_CREDITS_MEM = {}


def init_playback_hooks(find_item_fn=None, fetch_series_detail_fn=None, detect_credits_fn=None, credits_mem=None):
    global _FIND_ITEM_FN, _FETCH_SERIES_DETAIL_FN, _DETECT_CREDITS_FN, _CREDITS_MEM
    if find_item_fn:
        _FIND_ITEM_FN = find_item_fn
    if fetch_series_detail_fn:
        _FETCH_SERIES_DETAIL_FN = fetch_series_detail_fn
    if detect_credits_fn:
        _DETECT_CREDITS_FN = detect_credits_fn
    if credits_mem is not None:
        _CREDITS_MEM = credits_mem


def record_active_stream(request: Request, session: dict, item_id: str, ticks: int = 0, stopped: bool = False):
    streams = getattr(request.app.state, "active_streams", None)
    if not isinstance(streams, dict):
        streams = {}
        request.app.state.active_streams = streams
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
        for c in (core.CHANNEL_CACHE.get(uname) or {}).get("items") or []:
            if c.get("Id") == item_id:
                cp = (c.get("CurrentProgram") or {}).get("_RawTitle") or (c.get("CurrentProgram") or {}).get("Name") or ""
                title = f"{c.get('Name', item_id)}" + (f" ({cp})" if cp else "")
                break
    else:
        it = _FIND_ITEM_FN(uid, item_id) if _FIND_ITEM_FN else None
        if not it:
            for cached in core.SERIES_INFO_CACHE.values():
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


def _resolve_item_runtime_ticks(app_state, uid: str, item_id: str, item_obj: dict = None) -> int:
    exact_d = (getattr(app_state, "exact_dur_cache", None) or {}).get(item_id)
    if exact_d and int(exact_d) > 10:
        return int(exact_d) * 10_000_000
    rt = int((item_obj or {}).get("RunTimeTicks") or 0)
    if rt > 0:
        return rt
    for cached in core.SERIES_INFO_CACHE.values():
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


def _series_ws_entry(uid: str, series_id: str | None) -> dict | None:
    if not series_id or not series_id.startswith("series_"):
        return None
    try:
        from sync_worker import _get_series_counts
        tot, unp = _get_series_counts(uid, series_id)
        if tot <= 0:
            return None
        st = core.get_user_item_state(uid, series_id)
        return {
            "ItemId": series_id,
            "Key": series_id,
            "PlaybackPositionTicks": int(st.get("PlaybackPositionTicks") or 0),
            "PlayCount": int(st.get("PlayCount") or 0),
            "IsFavorite": bool(st.get("IsFavorite", False)),
            "Played": (unp == 0),
            "PlayedPercentage": round(((tot - unp) / tot) * 100.0, 1),
            "UnplayedItemCount": unp,
            "LastPlayedDate": st.get("LastPlayedDate")
        }
    except Exception:
        return None


def _ws_jf_id(val: str) -> str:
    if not isinstance(val, str) or not val:
        return val
    try:
        import sys
        _sm = sys.modules.get("shim")
        if _sm and hasattr(_sm, "_to_jf_uuid"):
            return _sm._to_jf_uuid(val)
    except Exception:
        pass
    if val.startswith(("ep_", "series_", "season_", "vod_", "live_", "rec_", "timer_")):
        return str(uuid.uuid5(uuid.NAMESPACE_DNS, f"jf:{val}"))
    return val


async def broadcast_ws_user_data(uid: str, item_id: str, ud_dict: dict, extra_ids: list = None, extra_entries: list = None, notify_library: bool = False):
    if not core.ACTIVE_WS:
        return
    all_ids = [item_id] + [x for x in (extra_ids or []) if x and x != item_id]
    ud_entries = [{
        "ItemId": _ws_jf_id(iid_w),
        "Key": _ws_jf_id(iid_w),
        "PlaybackPositionTicks": ud_dict.get("PlaybackPositionTicks", 0),
        "PlayCount": ud_dict.get("PlayCount", 0),
        "IsFavorite": bool(ud_dict.get("IsFavorite", False)),
        "Played": bool(ud_dict.get("Played", False)),
        "LastPlayedDate": ud_dict.get("LastPlayedDate")
    } for iid_w in all_ids]
    for e_ent in (extra_entries or []):
        if isinstance(e_ent, dict) and e_ent.get("ItemId"):
            jf_eid = _ws_jf_id(e_ent["ItemId"])
            e_cp = dict(e_ent)
            e_cp["ItemId"] = jf_eid
            e_cp["Key"] = jf_eid
            ud_entries = [x for x in ud_entries if x.get("ItemId") != jf_eid]
            ud_entries.append(e_cp)
    msgs = [json.dumps({
        "MessageType": "UserDataChanged",
        "MessageId": uuid.uuid4().hex,
        "ServerId": core.SERVER_ID,
        "Data": {
            "UserId": uid,
            "UserDataList": ud_entries
        }
    })]
    if notify_library:
        updated_ids = [x["ItemId"] for x in ud_entries if x.get("ItemId")]
        msgs.append(json.dumps({
            "MessageType": "LibraryChanged",
            "MessageId": uuid.uuid4().hex,
            "ServerId": core.SERVER_ID,
            "Data": {
                "FoldersAddedTo": [],
                "FoldersRemovedFrom": [],
                "ItemsAdded": [],
                "ItemsRemoved": [],
                "ItemsUpdated": updated_ids,
                "CollectionFolders": []
            }
        }))
    for ws in list(core.ACTIVE_WS):
        try:
            for msg in msgs:
                await ws.send_text(msg)
        except Exception:
            core.ACTIVE_WS.discard(ws)


async def _expand_season_or_series_eps(session: dict, item_id: str) -> list:
    if not _FETCH_SERIES_DETAIL_FN:
        return []
    if item_id.startswith("season_"):
        parts = item_id.split("_")
        if len(parts) >= 3:
            _, all_eps, _ = await _FETCH_SERIES_DETAIL_FN(session, parts[1])
            return [e for e in all_eps if e.get("SeasonId") == item_id]
    elif item_id.startswith("series_"):
        s_num = item_id.replace("series_", "")
        _, all_eps, _ = await _FETCH_SERIES_DETAIL_FN(session, s_num)
        return list(all_eps)
    return []


# ---------------------------------------------------------
# FAVORITES ENDPOINTS
# ---------------------------------------------------------
@router.post("/UserFavoriteItems/{item_id}")
@router.post("/Users/{user_id}/FavoriteItems/{item_id}")
async def mark_favorite(request: Request, item_id: str, user_id: str = ""):
    session = core.get_session(request)
    uid = session["user_id"]
    request.app.state.tmap_dict = None
    request.app.state.chan_list_dict = None
    request.app.state.livetv_resp_cache = {}
    request.app.state.cg_resp_cache = {}
    request.app.state.lib_pool_cache = {}
    extra_ids = []
    if item_id.startswith(("sxm_", "sxmalb_")):
        sid = item_id.split("~", 1)[0].split("_", 1)[1]
        core.update_user_item_state(uid, f"sxm_{sid}", {"IsFavorite": True})
        core.update_user_item_state(uid, f"sxmalb_{sid}", {"IsFavorite": True})
        extra_ids.extend([f"sxm_{sid}", f"sxmalb_{sid}"])
    entry = core.update_user_item_state(uid, item_id, {"IsFavorite": True})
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
    asyncio.create_task(broadcast_ws_user_data(uid, item_id, res_dto, extra_ids=extra_ids))
    return res_dto


@router.delete("/UserFavoriteItems/{item_id}")
@router.delete("/Users/{user_id}/FavoriteItems/{item_id}")
async def unmark_favorite(request: Request, item_id: str, user_id: str = ""):
    session = core.get_session(request)
    uid = session["user_id"]
    request.app.state.tmap_dict = None
    request.app.state.chan_list_dict = None
    request.app.state.livetv_resp_cache = {}
    request.app.state.cg_resp_cache = {}
    request.app.state.lib_pool_cache = {}
    extra_ids = []
    if item_id.startswith(("sxm_", "sxmalb_")):
        sid = item_id.split("~", 1)[0].split("_", 1)[1]
        core.update_user_item_state(uid, f"sxm_{sid}", {"IsFavorite": False})
        core.update_user_item_state(uid, f"sxmalb_{sid}", {"IsFavorite": False})
        extra_ids.extend([f"sxm_{sid}", f"sxmalb_{sid}"])
    entry = core.update_user_item_state(uid, item_id, {"IsFavorite": False})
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
    asyncio.create_task(broadcast_ws_user_data(uid, item_id, res_dto, extra_ids=extra_ids))
    return res_dto


# ---------------------------------------------------------
# SESSIONS PLAYING / PROGRESS / STOPPED
# ---------------------------------------------------------
@router.post("/Sessions/Playing")
async def session_playing_start(request: Request):
    session = core.get_session(request)
    body = await request.json()
    item_id = body.get("ItemId", "")
    ticks = int(body.get("PositionTicks") or 0)
    if item_id:
        record_active_stream(request, session, item_id, ticks=ticks)
        record_active_stream(request, session, item_id, stopped=True)
    if item_id.startswith(("sxm_", "sxmalb_")):
        sid = item_id.split("~", 1)[0].split("_", 1)[1]
        now_sxm = datetime.now(timezone.utc).isoformat()
        for k_sxm in (f"sxm_{sid}", f"sxmalb_{sid}"):
            cur_sxm = core.get_user_item_state(session["user_id"], k_sxm)
            core.update_user_item_state(session["user_id"], k_sxm, {"Played": True, "PlayCount": int(cur_sxm.get("PlayCount") or 0) + 1, "LastPlayedDate": now_sxm})
    elif item_id and not item_id.startswith("live_"):
        db.update_watch(session["user_id"], item_id, ticks=ticks)
        if item_id.startswith("ep_") and item_id not in _CREDITS_MEM and _DETECT_CREDITS_FN:
            asyncio.create_task(_DETECT_CREDITS_FN(session, item_id))
    return Response(status_code=204)


@router.post("/Sessions/Playing/Progress")
async def session_playing_progress(request: Request):
    session = core.get_session(request)
    uid = session["user_id"]
    body = await request.json()
    item_id = body.get("ItemId", "")
    ticks = int(body.get("PositionTicks") or 0)
    sub_dict = {}
    if item_id:
        record_active_stream(request, session, item_id, ticks=ticks)
    if item_id and not item_id.startswith(("live_", "sxm_", "sxmalb_")) and ticks > 0:
        it_p = db.get_item_by_id(uid, item_id)
        rt = _resolve_item_runtime_ticks(request.app.state, uid, item_id, it_p)
        is_done = (rt > 0 and ticks >= rt * _get_watched_threshold_ratio())
        now_iso_p = datetime.now(timezone.utc).isoformat()
        if is_done:
            core.UNPLAYED_MEM_CACHE["played_by_user"].pop(uid, None); core.UNPLAYED_MEM_CACHE["ts"] = 0
            db.update_watch(uid, item_id, ticks=0, played=True)
            core.update_user_item_state(uid, item_id, {"PlaybackPositionTicks": 0, "Played": True, "PlayCount": 1, "_LiveWatched": True, "HideFromResume": False, "LastPlayedDate": now_iso_p, **sub_dict})
            request.app.state.nextup_cache = {}
        else:
            db.update_watch(uid, item_id, ticks=ticks, played=False)
            core.update_user_item_state(uid, item_id, {"PlaybackPositionTicks": ticks, "_LiveWatched": True, "HideFromResume": False, "LastPlayedDate": now_iso_p, **sub_dict})
        if it_p and it_p.get("SeriesId"):
            core.update_user_item_state(uid, it_p["SeriesId"], {"_LiveWatched": True, "HideFromResume": False})
    return Response(status_code=204)


@router.post("/Sessions/Playing/Stopped")
@router.delete("/Sessions/Playing")
async def session_playing_stopped(request: Request):
    session = core.get_session(request)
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
        record_active_stream(request, session, item_id, stopped=True)
    if item_id and not item_id.startswith(("live_", "sxm_", "sxmalb_")):
        item = db.get_item_by_id(uid, item_id)
        rt = _resolve_item_runtime_ticks(request.app.state, uid, item_id, item)
        is_done = (rt > 0 and ticks >= rt * _get_watched_threshold_ratio())
        now_iso_s = datetime.now(timezone.utc).isoformat()
        core.UNPLAYED_MEM_CACHE["played_by_user"].pop(uid, None); core.UNPLAYED_MEM_CACHE["ts"] = 0
        db.update_watch(uid, item_id, ticks=(0 if is_done else ticks), played=is_done)
        if is_done:
            core.update_user_item_state(uid, item_id, {"PlaybackPositionTicks": 0, "Played": True, "PlayCount": 1, "LastPlayedDate": now_iso_s, **sub_dict})
            request.app.state.nextup_cache = {}
            s_ent = _series_ws_entry(uid, (item or {}).get("SeriesId"))
            asyncio.create_task(broadcast_ws_user_data(uid, item_id, {"Played": True, "PlaybackPositionTicks": 0, "PlayCount": 1, "LastPlayedDate": now_iso_s}, extra_entries=([s_ent] if s_ent else None), notify_library=True))
        elif ticks > 0:
            core.update_user_item_state(uid, item_id, {"PlaybackPositionTicks": ticks, "Played": False, "LastPlayedDate": now_iso_s, **sub_dict})
    return Response(status_code=204)


# ---------------------------------------------------------
# WATCHED / UNWATCHED / RESUME MANAGEMENT
# ---------------------------------------------------------
@router.post("/UserPlayedItems/{item_id}")
@router.post("/Users/{user_id}/PlayedItems/{item_id}")
async def mark_item_played(request: Request, item_id: str, user_id: str = ""):
    session = core.get_session(request)
    uid = session["user_id"]
    now_iso_mp = datetime.now(timezone.utc).isoformat()
    core.UNPLAYED_MEM_CACHE["played_by_user"].pop(uid, None); core.UNPLAYED_MEM_CACHE["ts"] = 0
    if item_id.startswith(("season_", "series_")):
        child_eps = await _expand_season_or_series_eps(session, item_id)
        def _bulk_play():
            all_state = core.get_pb_mem()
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
            core.save_json(core.PLAYBACK_FILE, all_state)
        await asyncio.to_thread(_bulk_play)
        core.UNPLAYED_MEM_CACHE["played_by_user"].pop(uid, None); core.UNPLAYED_MEM_CACHE["ts"] = 0
        request.app.state.nextup_cache = {}
        res_ud = {"Played": True, "PlaybackPositionTicks": 0, "PlayCount": 1, "LastPlayedDate": now_iso_mp}
        sid_bulk = f"series_{item_id.split('_')[1]}" if item_id.startswith("season_") else item_id
        s_ent = _series_ws_entry(uid, sid_bulk)
        asyncio.create_task(broadcast_ws_user_data(uid, item_id, res_ud, [e["Id"] for e in child_eps], extra_entries=([s_ent] if s_ent else None), notify_library=True))
        return res_ud

    it_mp = None
    for cached in core.SERIES_INFO_CACHE.values():
        if item_id in cached.get("by_id", {}):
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
        all_state = core.get_pb_mem()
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
        core.save_json(core.PLAYBACK_FILE, all_state)

    await asyncio.to_thread(_persist_played_sync)
    if it_mp and it_mp.get("SeriesId"):
        _eps_m = getattr(request.app.state, "eps_by_ser_mem", None)
        if isinstance(_eps_m, dict):
            _eps_m.setdefault(it_mp["SeriesId"], {})[item_id] = it_mp
    core.UNPLAYED_MEM_CACHE["played_by_user"].pop(uid, None); core.UNPLAYED_MEM_CACHE["ts"] = 0
    request.app.state.nextup_cache = {}
    res_ud = {"Played": True, "PlaybackPositionTicks": 0, "PlayCount": 1, "LastPlayedDate": now_iso_mp}
    s_ent = _series_ws_entry(uid, (it_mp or {}).get("SeriesId"))
    asyncio.create_task(broadcast_ws_user_data(uid, item_id, res_ud, extra_entries=([s_ent] if s_ent else None), notify_library=True))
    return res_ud


@router.delete("/UserPlayedItems/{item_id}")
@router.delete("/Users/{user_id}/PlayedItems/{item_id}")
async def mark_item_unplayed(request: Request, item_id: str, user_id: str = ""):
    session = core.get_session(request)
    uid = session["user_id"]
    core.UNPLAYED_MEM_CACHE["played_by_user"].pop(uid, None); core.UNPLAYED_MEM_CACHE["ts"] = 0
    if item_id.startswith(("season_", "series_")):
        child_eps = await _expand_season_or_series_eps(session, item_id)
        def _bulk_unplay():
            all_state = core.get_pb_mem()
            u_map = all_state.setdefault(uid, {})
            u_map.setdefault(item_id, {"PlaybackPositionTicks": 0, "PlayCount": 0, "IsFavorite": False, "Played": False}).update({"PlaybackPositionTicks": 0, "Played": False, "PlayCount": 0})
            for ep_o in child_eps:
                eid_b = ep_o["Id"]
                db.update_watch(uid, eid_b, ticks=0, played=False)
                u_map.setdefault(eid_b, {"PlaybackPositionTicks": 0, "PlayCount": 0, "IsFavorite": False, "Played": False}).update({"PlaybackPositionTicks": 0, "Played": False, "PlayCount": 0})
                for _alt_b in (ep_o.get("_AltSources") or []):
                    if _alt_b.get("id") and _alt_b["id"] != eid_b:
                        db.update_watch(uid, _alt_b["id"], ticks=0, played=False)
            core.save_json(core.PLAYBACK_FILE, all_state)
        await asyncio.to_thread(_bulk_unplay)
        core.UNPLAYED_MEM_CACHE["played_by_user"].pop(uid, None); core.UNPLAYED_MEM_CACHE["ts"] = 0
        request.app.state.nextup_cache = {}
        res_ud = {"Played": False, "PlaybackPositionTicks": 0, "PlayCount": 0}
        sid_bulk = f"series_{item_id.split('_')[1]}" if item_id.startswith("season_") else item_id
        s_ent = _series_ws_entry(uid, sid_bulk)
        asyncio.create_task(broadcast_ws_user_data(uid, item_id, res_ud, [e["Id"] for e in child_eps], extra_entries=([s_ent] if s_ent else None), notify_library=True))
        return res_ud

    it_unp = None
    for cached in core.SERIES_INFO_CACHE.values():
        if item_id in cached.get("by_id", {}):
            it_unp = cached["by_id"][item_id]
            break
    if not it_unp:
        it_unp = await asyncio.to_thread(db.get_item_by_id, uid, item_id)
    now_iso_u = datetime.now(timezone.utc).isoformat()

    def _persist_unplayed_sync():
        if it_unp:
            db.upsert_single_item(uid, it_unp)
        db.update_watch(uid, item_id, ticks=0, played=False)
        for _alt_u in ((it_unp or {}).get("_AltSources") or []):
            if _alt_u.get("id") and _alt_u["id"] != item_id:
                db.update_watch(uid, _alt_u["id"], ticks=0, played=False)
        all_state = core.get_pb_mem()
        u_map = all_state.setdefault(uid, {})
        u_map.setdefault(item_id, {"PlaybackPositionTicks": 0, "PlayCount": 0, "IsFavorite": False, "Played": False}).update(
            {"PlaybackPositionTicks": 0, "Played": False, "PlayCount": 0, "HideFromResume": False, "LastPlayedDate": now_iso_u}
        )
        sid_unp = (it_unp or {}).get("SeriesId")
        if sid_unp:
            u_map.setdefault(sid_unp, {"PlaybackPositionTicks": 0, "PlayCount": 0, "IsFavorite": False, "Played": False}).update(
                {"_LiveWatched": True, "HideFromResume": False}
            )
            if item_id.startswith("ep_"):
                nu_list = [x for x in (u_map.get("__emby_nu_ep_ids__") or []) if x and x != item_id]
                nu_list.insert(0, item_id)
                u_map["__emby_nu_ep_ids__"] = nu_list
        core.save_json(core.PLAYBACK_FILE, all_state)

    await asyncio.to_thread(_persist_unplayed_sync)
    if it_unp and it_unp.get("SeriesId"):
        _eps_m = getattr(request.app.state, "eps_by_ser_mem", None)
        if isinstance(_eps_m, dict):
            _eps_m.setdefault(it_unp["SeriesId"], {})[item_id] = it_unp
    core.UNPLAYED_MEM_CACHE["played_by_user"].pop(uid, None); core.UNPLAYED_MEM_CACHE["ts"] = 0
    request.app.state.nextup_cache = {}
    res_ud = {"Played": False, "PlaybackPositionTicks": 0, "PlayCount": 0}
    s_ent = _series_ws_entry(uid, (it_unp or {}).get("SeriesId"))
    asyncio.create_task(broadcast_ws_user_data(uid, item_id, res_ud, extra_entries=([s_ent] if s_ent else None), notify_library=True))
    return res_ud


@router.delete("/PlayingItems/{item_id}")
@router.delete("/Users/{user_id}/PlayingItems/{item_id}")
async def remove_from_continue_watching(request: Request, item_id: str, user_id: str = ""):
    session = core.get_session(request)
    uid = session["user_id"]
    db.update_watch(uid, item_id, ticks=0)
    core.update_user_item_state(uid, item_id, {"PlaybackPositionTicks": 0, "HideFromResume": True})
    it = db.get_item_by_id(uid, item_id)
    if it:
        sn_hide = core.norm_title_str(it.get("SeriesName") or (it.get("Name") if it.get("Type") == "Series" else "") or "")
        if sn_hide:
            _pb_h = core.get_pb_mem().setdefault(uid, {})
            _hn_list = set(_pb_h.get("__emby_hidden_norms__") or [])
            _hn_list.add(sn_hide)
            _pb_h["__emby_hidden_norms__"] = sorted(_hn_list)
            core.save_json(core.PLAYBACK_FILE, core.get_pb_mem())
        if it.get("SeriesId"):
            core.update_user_item_state(uid, it["SeriesId"], {"HideFromResume": True})
    _nuc = getattr(request.app.state, "nextup_cache", None)
    if isinstance(_nuc, dict) and uid in _nuc:
        _ser_hide = it.get("SeriesId") if it else None
        _nuc[uid]["items"] = [x for x in _nuc[uid].get("items", []) if x.get("Id") != item_id and (not _ser_hide or x.get("SeriesId") != _ser_hide)]
        _nuc[uid]["ts"] = time.time()
    res_ud = {"PlaybackPositionTicks": 0, "HideFromResume": True, "Played": False}
    asyncio.create_task(broadcast_ws_user_data(uid, item_id, res_ud))
    return res_ud