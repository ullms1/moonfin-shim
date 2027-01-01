"""
routers/items.py - Search Hints, Continue Watching (Resume) & Next Up Engine
"""

import os
import time
import json
import asyncio
from datetime import datetime, timezone, timedelta
from fastapi import APIRouter, Request, Query
import admin_ui
import db
import dvr
import core

router = APIRouter(tags=["Items & Discovery"])

_APP_REF = None
_SYNC_USER_FN = None
_FETCH_SERIES_DETAIL_FN = None
_FETCH_VOD_FN = None
_FETCH_SERIES_FN = None
_GET_SERIES_UNPLAYED_COUNT_FN = None
_APPLY_EPISODE_UNPLAYED_BADGES_FN = None


def init_items_hooks(
    app=None,
    sync_user_fn=None,
    fetch_series_detail_fn=None,
    fetch_vod_fn=None,
    fetch_series_fn=None,
    get_series_unplayed_count_fn=None,
    apply_episode_unplayed_badges_fn=None
):
    global _APP_REF, _SYNC_USER_FN, _FETCH_SERIES_DETAIL_FN, _FETCH_VOD_FN, _FETCH_SERIES_FN, _GET_SERIES_UNPLAYED_COUNT_FN, _APPLY_EPISODE_UNPLAYED_BADGES_FN
    if app:
        _APP_REF = app
    if sync_user_fn:
        _SYNC_USER_FN = sync_user_fn
    if fetch_series_detail_fn:
        _FETCH_SERIES_DETAIL_FN = fetch_series_detail_fn
    if fetch_vod_fn:
        _FETCH_VOD_FN = fetch_vod_fn
    if fetch_series_fn:
        _FETCH_SERIES_FN = fetch_series_fn
    if get_series_unplayed_count_fn:
        _GET_SERIES_UNPLAYED_COUNT_FN = get_series_unplayed_count_fn
    if apply_episode_unplayed_badges_fn:
        _APPLY_EPISODE_UNPLAYED_BADGES_FN = apply_episode_unplayed_badges_fn


def resolve_item_runtime_ticks(uid: str, item_id: str, item_obj: dict = None) -> int:
    app_state = getattr(_APP_REF, "state", None) if _APP_REF else None
    exact_d = (getattr(app_state, "exact_dur_cache", None) or {}).get(item_id) if app_state else None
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


def get_watched_threshold_ratio() -> float:
    try:
        g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG)
        pct = int(g.get("watchedThresholdPct") or 85)
        return max(0.50, min(0.99, pct / 100.0))
    except Exception:
        return 0.85


async def attach_home_backdrops(session: dict, items: list):
    if not items or not _FETCH_VOD_FN or not _FETCH_SERIES_FN:
        return items
    try:
        _, vod_by_id = await _FETCH_VOD_FN(session)
        _, ser_by_id = await _FETCH_SERIES_FN(session)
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
    except Exception:
        return items


def _get_unplayed_cnt(uid: str, sid: str) -> int:
    if _GET_SERIES_UNPLAYED_COUNT_FN:
        try:
            return _GET_SERIES_UNPLAYED_COUNT_FN(uid, sid)
        except Exception:
            pass
    return 0


def _apply_badges(uid: str, items: list) -> list:
    if _APPLY_EPISODE_UNPLAYED_BADGES_FN:
        try:
            return _APPLY_EPISODE_UNPLAYED_BADGES_FN(uid, items)
        except Exception:
            pass
    return items


# ---------------------------------------------------------
# SEARCH HINTS
# ---------------------------------------------------------
@router.get("/Search/Hints")
async def search_hints(request: Request, SearchTerm: str = Query(default=""), Limit: int = Query(default=30)):
    session = core.get_session(request)
    if _SYNC_USER_FN:
        asyncio.create_task(_SYNC_USER_FN(session))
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
# CONTINUE WATCHING (RESUME)
# ---------------------------------------------------------
@router.get("/UserItems/Resume")
@router.get("/Users/{user_id}/Items/Resume")
async def get_resume_items_sqlite(request: Request, Limit: int = Query(default=20)):
    session = core.get_session(request)
    uid = session["user_id"]
    u_pb = core.get_pb_mem().get(uid, {})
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
        x for x in await attach_home_backdrops(session, db.get_resume_items(uid, limit=eff_limit * 5))
        if x.get("Id") not in dvr_cw_ids and not str(x.get("Id", "")).startswith(("sxm_", "sxmalb_", "sxmart_", "live_")) and not u_pb.get(x.get("Id", ""), {}).get("HideFromResume")
        and not u_pb.get(x.get("SeriesId", ""), {}).get("HideFromResume")
        and not u_pb.get(x.get("Id", ""), {}).get("Played")
        and not db.get_watch_state(uid, x.get("Id", "")).get("played")
        and int((x.get("UserData") or {}).get("PlaybackPositionTicks") or u_pb.get(x.get("Id", ""), {}).get("PlaybackPositionTicks") or 0) > 0
        and str((x.get("UserData") or {}).get("LastPlayedDate") or u_pb.get(x.get("Id", ""), {}).get("LastPlayedDate") or "") > "1970-01-02"
        and (x.get("Type") != "Episode" or not x.get("SeriesId") or _get_unplayed_cnt(uid, x.get("SeriesId")) > 0)
    ]

    earliest_by_series = {}
    for it in raw_items:
        if it.get("Type") == "Episode":
            sk = core.series_identity_key(it.get("SeriesName") or "", it.get("ProductionYear"))
            pos = (int(it.get("ParentIndexNumber") or 999), int(it.get("IndexNumber") or 999))
            prev = earliest_by_series.get(sk)
            if not prev or pos < prev[0]:
                earliest_by_series[sk] = (pos, it)

    deduped, seen_keys = [], set()
    for it in raw_items:
        if it.get("Type") == "Episode":
            sk = core.series_identity_key(it.get("SeriesName") or "", it.get("ProductionYear"))
            dk = ("ep", sk)
            if dk in seen_keys:
                continue
            seen_keys.add(dk)
            deduped.append(earliest_by_series[sk][1])
        else:
            dk = ("mov", core.norm_title_str(it.get("Name", "")))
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
                unp = _get_unplayed_cnt(uid, sid_r)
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


# ---------------------------------------------------------
# NEXT UP (SINGLE-CARD-PER-SERIES & DEDUPLICATION)
# ---------------------------------------------------------
@router.get("/Shows/NextUp")
async def get_next_up_sqlite(request: Request, Limit: int = Query(default=15), SeriesId: str = Query(default="")):
    session = core.get_session(request)
    uid = session["user_id"]
    if isinstance(SeriesId, str) and SeriesId:
        sid_num = SeriesId.replace("series_", "")
        try:
            if not _FETCH_SERIES_DETAIL_FN:
                return {"Items": [], "TotalRecordCount": 0}
            _, all_eps, _ = await _FETCH_SERIES_DETAIL_FN(session, sid_num)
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
            series_nu = await attach_home_backdrops(session, series_nu)
            return {"Items": series_nu, "TotalRecordCount": len(series_nu)}
        except Exception:
            return {"Items": [], "TotalRecordCount": 0}

    app_state = getattr(_APP_REF, "state", None) if _APP_REF else getattr(request.app, "state", None)
    nu_cache = getattr(app_state, "nextup_cache", None) if app_state else None
    if nu_cache is None and app_state:
        nu_cache = {}
        app_state.nextup_cache = nu_cache

    c_ent = nu_cache.get(uid) if isinstance(nu_cache, dict) else None
    now_t = time.time()
    if c_ent and isinstance(c_ent.get("items"), list) and c_ent.get("items") and (now_t - c_ent.get("ts", 0)) < 120:
        _c_sub = _apply_badges(uid, [dict(x) for x in c_ent["items"][:max(Limit, 50)]])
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
            r_sk = core.series_identity_key(r_it.get("SeriesName") or "", r_it.get("ProductionYear"))
            if r_sk:
                resume_series_keys.add(r_sk)

    u_pb_nu = core.get_pb_mem().get(uid, {})
    hidden_norms = set(u_pb_nu.get("__emby_hidden_norms__") or [])
    for _hk, _hv in u_pb_nu.items():
        if str(_hk).startswith("series_") and isinstance(_hv, dict) and _hv.get("HideFromResume"):
            _hit_s = db.get_item_by_id(uid, _hk)
            if _hit_s and _hit_s.get("Name"):
                hidden_norms.add(core.series_identity_key(_hit_s.get("Name") or "", _hit_s.get("ProductionYear")))

    final_nu_list = []
    seen_series = set(resume_series_keys)
    seen_episodes = set(resume_ep_ids)

    # 2. Add explicit Emby Next Up items
    for _nid in (u_pb_nu.get("__emby_nu_ep_ids__") or []):
        if _nid in seen_episodes:
            continue
        _nit = db.get_item_by_id(uid, _nid)
        if not _nit:
            continue
        _st_n = db.get_watch_state(uid, _nid)
        if _st_n and _st_n.get("played"):
            continue
        _sn = core.series_identity_key(_nit.get("SeriesName") or "", _nit.get("ProductionYear"))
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
        s_norm = core.ep_series_identity_key(ep)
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
            eps_by_ser = getattr(app_state, "eps_by_ser_mem", None) if app_state else None
            if not eps_by_ser:
                ep_rows = conn.execute("SELECT data_json FROM items WHERE type='Episode'").fetchall()
                eps_by_ser = {}
                for r in ep_rows:
                    ej = json.loads(r[0])
                    esid = ej.get("SeriesId")
                    if esid and ej.get("Id"):
                        eps_by_ser.setdefault(esid, {})[ej["Id"]] = ej
                if app_state:
                    app_state.eps_by_ser_mem = eps_by_ser

        if cands_map and not core.UNPLAYED_MEM_CACHE.get("ep_ids_by_ser"):
            _get_unplayed_cnt(uid, next(iter(cands_map.values()))[1])
        for s_norm, (last_pos, sid_c, last_ep_c, max_lp) in cands_map.items():
            ser_ep_map = eps_by_ser.get(sid_c)
            if not ser_ep_map:
                continue
            cached_ep_ids = (core.UNPLAYED_MEM_CACHE.get("ep_ids_by_ser") or {}).get(sid_c)
            if cached_ep_ids and len(ser_ep_map) < len(cached_ep_ids):
                try:
                    with db.get_conn() as _cn_fix:
                        for _rf in _cn_fix.execute("SELECT data_json FROM items WHERE type='Episode' AND (data_json LIKE ? OR data_json LIKE ?)", (f'%"SeriesId": "{sid_c}"%', f'%"SeriesId":"{sid_c}"%')).fetchall():
                            _ej = json.loads(_rf[0])
                            if _ej.get("Id"):
                                ser_ep_map[_ej["Id"]] = _ej
                except Exception:
                    pass
            ser_eps = list(ser_ep_map.values())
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

    seen_series_keys = set(resume_series_keys)
    seen_series_ids = {r.get("SeriesId") for r in await asyncio.to_thread(db.get_resume_items, uid, 60) if r.get("SeriesId")}

    deduped_primary = []
    for _nit in final_nu_list:
        _nsn = core.series_identity_key(_nit.get("SeriesName") or "", _nit.get("ProductionYear"))
        _nsid = _nit.get("SeriesId")
        if _nsn not in seen_series_keys and _nsid not in seen_series_ids:
            seen_series_keys.add(_nsn)
            if _nsid: seen_series_ids.add(_nsid)
            deduped_primary.append(_nit)

    nu_hits.sort(key=lambda x: (int(x.get("ParentIndexNumber") or 0), int(x.get("IndexNumber") or 0)), reverse=True)

    for _h in nu_hits:
        _hsn = core.ep_series_identity_key(_h)
        _hsid = _h.get("SeriesId")
        if not _hsn or _hsn in seen_series_keys or _hsid in seen_series_ids:
            continue
        if _hsn in resume_series_keys or _hsid in seen_series_ids:
            seen_series_keys.add(_hsn)
            if _hsid: seen_series_ids.add(_hsid)
            continue
        seen_series_keys.add(_hsn)
        if _hsid: seen_series_ids.add(_hsid)
        deduped_primary.append(_h)

    deduped_primary.sort(key=lambda x: str((x.get("UserData") or {}).get("LastPlayedDate") or ""), reverse=True)
    next_up = deduped_primary
    next_up = _apply_badges(uid, await attach_home_backdrops(session, next_up))
    if isinstance(nu_cache, dict):
        nu_cache[uid] = {"ts": time.time(), "items": next_up}
    return {"Items": next_up[:max(Limit, 50)], "TotalRecordCount": len(next_up)}