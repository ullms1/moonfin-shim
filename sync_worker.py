"""
sync_worker.py - Background Library Synchronization, Dispatcharr Scrapers,
                 Credit Detection, Fast SSD Snapshot Hydration & Cron Loop
"""

import os
import re
import json
import time
import pickle
import hashlib
import asyncio
from datetime import datetime
from zoneinfo import ZoneInfo
from fastapi import APIRouter, Request, Response, HTTPException, Query
import httpx
import admin_ui
import db
import core
import epg
from routers import livetv, moonbase, items

router = APIRouter(tags=["Sync & Background Workers"])

# Shared Caches
CACHE_TTL = 3600
VOD_CACHE = {}
SERIES_CACHE = {}
_VOD_LOCK = asyncio.Lock()
_SER_LOCK = asyncio.Lock()
_SYNCING_USERS = set()

_CREDITS_CACHE_FILE = "/data/credits_cache.json"
_CREDITS_MEM = core.load_json(_CREDITS_CACHE_FILE)
_CREDITS_SCANNING = set()

_RAM_SNAP_FILE = "/data/ram_snapshot.pkl"
SYNC_STATUS_FILE = "/data/sync_status.json"

_APP_REF = None


def init_sync_worker(app):
    global _APP_REF
    _APP_REF = app


# ---------------------------------------------------------
# DISPATCHARR SCRAPERS & ITEM PARSERS
# ---------------------------------------------------------
async def fetch_dispatcharr_vod(session: dict):
    async with _VOD_LOCK:
        uname = session["username"]
        now_ts = time.time()
        cached = VOD_CACHE.get(uname)
        if cached and (now_ts - cached["ts"]) < CACHE_TTL:
            return cached["items"], cached["by_id"]

        with db.get_conn() as conn:
            rows = conn.execute("SELECT data_json FROM items WHERE user_id=? AND type='Movie'", (session["user_id"],)).fetchall()
        if rows and "_CategoryId" in rows[0]["data_json"]:
            items_list = [json.loads(r["data_json"]) for r in rows]
            by_id = {x["Id"]: x for x in items_list}
            cats_seen = {}
            for x in items_list:
                cid = x.get("_CategoryId", "")
                cname = x.get("_CategoryName", "Movies")
                if cid and cid not in cats_seen:
                    cats_seen[cid] = {"category_id": cid, "category_name": cname}
            cats = list(cats_seen.values())
            VOD_CACHE[uname] = {"ts": now_ts, "items": items_list, "by_id": by_id, "cats": cats}
            return items_list, by_id

        disp_url = core.get_dispatcharr_url()
        async with httpx.AsyncClient(timeout=60.0) as cl:
            r_cats, r_vods = await asyncio.gather(
                cl.get(f"{disp_url}/player_api.php", params={"username": session["username"], "password": session["password"], "action": "get_vod_categories"}),
                cl.get(f"{disp_url}/player_api.php", params={"username": session["username"], "password": session["password"], "action": "get_vod_streams"}),
            )
            cats = r_cats.json() if r_cats.status_code == 200 else []
            vods = r_vods.json() if r_vods.status_code == 200 else []

        cat_map = {str(c.get("category_id")): c.get("category_name", "Movies") for c in cats}
        items_list = []
        by_id = {}
        for v in vods:
            cid = str(v.get("category_id", ""))
            cname = cat_map.get(cid, "Movies")
            stream_id = str(v.get("stream_id", ""))
            ext = v.get("container_extension") or "mp4"
            item_id = f"vod_{stream_id}"
            rt_sec = int(v.get("duration_secs") or 0)
            rt_ticks = rt_sec * 10_000_000 if rt_sec > 0 else 7200 * 10_000_000
            logo_url = v.get("stream_icon") or ""
            it = {
                "Name": v.get("name", "Movie"),
                "ServerId": core.SERVER_ID,
                "Id": item_id,
                "Type": "Movie",
                "MediaType": "Video",
                "IsFolder": False,
                "RunTimeTicks": rt_ticks,
                "Container": ext,
                "CommunityRating": float(v.get("rating") or 0.0) if v.get("rating") else None,
                "ProductionYear": int(v.get("year")) if str(v.get("year", "")).isdigit() else None,
                "Genres": [cname] if cname else [],
                "GenreItems": [{"Name": cname, "Id": f"genre_{cid}"}] if cname else [],
                "_CategoryId": cid,
                "_CategoryName": cname,
                "_LogoUrl": logo_url,
                "_ContainerExt": ext,
                "ImageTags": {"Primary": f"vod_{stream_id}"} if logo_url else {}
            }
            items_list.append(it)
            by_id[item_id] = it

        VOD_CACHE[uname] = {"ts": now_ts, "items": items_list, "by_id": by_id, "cats": cats}
        return items_list, by_id


async def fetch_dispatcharr_series(session: dict):
    async with _SER_LOCK:
        uname = session["username"]
        now_ts = time.time()
        cached = SERIES_CACHE.get(uname)
        if cached and (now_ts - cached["ts"]) < CACHE_TTL:
            return cached["items"], cached["by_id"]

        with db.get_conn() as conn:
            rows = conn.execute("SELECT data_json FROM items WHERE user_id=? AND type='Series'", (session["user_id"],)).fetchall()
        if rows and "_CategoryId" in rows[0]["data_json"]:
            items_list = [json.loads(r["data_json"]) for r in rows]
            by_id = {x["Id"]: x for x in items_list}
            cats_seen = {}
            for x in items_list:
                cid = x.get("_CategoryId", "")
                cname = x.get("_CategoryName", "Shows")
                if cid and cid not in cats_seen:
                    cats_seen[cid] = {"category_id": cid, "category_name": cname}
            cats = list(cats_seen.values())
            SERIES_CACHE[uname] = {"ts": now_ts, "items": items_list, "by_id": by_id, "cats": cats}
            return items_list, by_id

        disp_url = core.get_dispatcharr_url()
        async with httpx.AsyncClient(timeout=60.0) as cl:
            r_cats, r_series = await asyncio.gather(
                cl.get(f"{disp_url}/player_api.php", params={"username": session["username"], "password": session["password"], "action": "get_series_categories"}),
                cl.get(f"{disp_url}/player_api.php", params={"username": session["username"], "password": session["password"], "action": "get_series"}),
            )
            cats = r_cats.json() if r_cats.status_code == 200 else []
            series = r_series.json() if r_series.status_code == 200 else []

        cat_map = {str(c.get("category_id")): c.get("category_name", "Shows") for c in cats}
        items_list = []
        by_id = {}
        for s in series:
            cid = str(s.get("category_id", ""))
            cname = cat_map.get(cid, "Shows")
            series_id = str(s.get("series_id", ""))
            item_id = f"series_{series_id}"
            logo_url = s.get("cover") or ""
            dt_s = s.get("last_modified") or ""
            date_created = f"{dt_s[:10]}T00:00:00Z" if len(dt_s) >= 10 else None
            it = {
                "Name": s.get("name", "Show"),
                "ServerId": core.SERVER_ID,
                "Id": item_id,
                "Type": "Series",
                "IsFolder": True,
                "DateCreated": date_created,
                "CommunityRating": float(s.get("rating") or 0.0) if s.get("rating") else None,
                "ProductionYear": int(s.get("year")) if str(s.get("year", "")).isdigit() else None,
                "Genres": [cname] if cname else [],
                "GenreItems": [{"Name": cname, "Id": f"genre_{cid}"}] if cname else [],
                "_CategoryId": cid,
                "_CategoryName": cname,
                "_LogoUrl": logo_url,
                "ImageTags": {"Primary": f"series_{series_id}"} if logo_url else {}
            }
            items_list.append(it)
            by_id[item_id] = it

        SERIES_CACHE[uname] = {"ts": now_ts, "items": items_list, "by_id": by_id, "cats": cats}
        return items_list, by_id


def _build_version_label(s_title: str, e_title: str, ext: str) -> str:
    comb = f"{s_title} {e_title}".upper()
    tags = []
    if "4K" in comb or "2160P" in comb or "UHD" in comb:
        tags.append("4K")
    elif "1080P" in comb or "FHD" in comb:
        tags.append("1080P")
    elif "720P" in comb or "HD" in comb:
        tags.append("720P")
    if "HEVC" in comb or "H.265" in comb or "H265" in comb:
        tags.append("HEVC")
    elif "H.264" in comb or "H264" in comb or "AVC" in comb:
        tags.append("H264")
    elif "AV1" in comb:
        tags.append("AV1")
    return " • ".join(tags) if tags else (ext.upper() if ext else "Default")


def _hydrate_series_sqlite_sync(series_id_num: str):
    sid = f"series_{series_id_num}"
    with db.get_conn() as conn:
        s_rows = conn.execute("SELECT data_json FROM items WHERE type='Season' AND (data_json LIKE ? OR data_json LIKE ?)", (f'%"SeriesId": "{sid}"%', f'%"SeriesId":"{sid}"%')).fetchall()
        e_rows = conn.execute("SELECT data_json FROM items WHERE type='Episode' AND (data_json LIKE ? OR data_json LIKE ?)", (f'%"SeriesId": "{sid}"%', f'%"SeriesId":"{sid}"%')).fetchall()
    if s_rows and e_rows:
        seasons = [json.loads(r[0]) for r in s_rows]
        episodes = [json.loads(r[0]) for r in e_rows]
        by_id = {x["Id"]: x for x in seasons + episodes}
        return seasons, episodes, by_id
    return None


async def fetch_series_detail(session: dict, series_id_num: str):
    cache_key = f"{session['username']}_{series_id_num}"
    cached = core.SERIES_INFO_CACHE.get(cache_key)
    if cached and (time.time() - cached["ts"]) < CACHE_TTL:
        return cached["seasons"], cached["episodes"], cached["by_id"]
    return await _fetch_series_detail_locked(session, series_id_num, cache_key)


async def _fetch_series_detail_locked(session: dict, series_id_num: str, cache_key: str):
    cached = core.SERIES_INFO_CACHE.get(cache_key)
    if cached and (time.time() - cached["ts"]) < CACHE_TTL:
        return cached["seasons"], cached["episodes"], cached["by_id"]

    hydrated = await asyncio.to_thread(_hydrate_series_sqlite_sync, series_id_num)
    if hydrated:
        seasons, episodes, by_id = hydrated
        core.SERIES_INFO_CACHE[cache_key] = {"ts": time.time(), "seasons": seasons, "episodes": episodes, "by_id": by_id}
        return seasons, episodes, by_id

    disp_url = core.get_dispatcharr_url()
    async with httpx.AsyncClient(timeout=30.0) as cl:
        r = await cl.get(
            f"{disp_url}/player_api.php",
            params={"username": session["username"], "password": session["password"], "action": "get_series_info", "series_id": series_id_num}
        )
        data = r.json() if r.status_code == 200 and isinstance(r.json(), dict) else {}

    # If Dispatcharr returned 404 or empty data, auto-resolve to live duplicate show by name & year
    if (r.status_code == 404 or not data.get("episodes")) and series_id_num:
        try:
            s_title = None
            s_yr = None
            with db.get_conn() as conn:
                r_st = conn.execute("SELECT name, json_extract(data_json, '$.ProductionYear') FROM items WHERE id=?", (f"series_{series_id_num}",)).fetchone()
                if r_st:
                    s_title, s_yr = r_st[0], r_st[1]
                if not s_title:
                    r_st2 = conn.execute("SELECT json_extract(data_json, '$.SeriesName'), json_extract(data_json, '$.ProductionYear') FROM items WHERE type='Episode' AND json_extract(data_json, '$.SeriesId')=? LIMIT 1", (f"series_{series_id_num}",)).fetchone()
                    if r_st2:
                        s_title, s_yr = r_st2[0], r_st2[1]
            if s_title:
                target_ident = core.series_identity_key(s_title, s_yr)
                _, smap = await fetch_dispatcharr_series(session)
                live_match = next((s for s in smap.values() if core.series_identity_key(s.get("Name", ""), s.get("ProductionYear")) == target_ident and s["Id"] != f"series_{series_id_num}"), None)
                if live_match:
                    live_num = live_match["Id"].replace("series_", "")
                    return await _fetch_series_detail_locked(session, live_num, cache_key)
        except Exception:
            pass

    info = data.get("info") or {}
    series_name = info.get("name") or f"Series {series_id_num}"
    series_cover = info.get("cover") or ""
    series_item_id = f"series_{series_id_num}"
    bd_url = info.get("backdrop_path") or []
    series_bd = bd_url[0] if (isinstance(bd_url, list) and bd_url) else (bd_url if isinstance(bd_url, str) else "")

    # Resolve TMDB ID for this series if available so missing episode metadata can be filled
    tmdb_tv_id = None
    dj_sr = None
    try:
        with db.get_conn() as conn:
            r_sr = conn.execute("SELECT data_json FROM items WHERE id=? LIMIT 1", (series_item_id,)).fetchone()
        if r_sr:
            dj_sr = json.loads(r_sr[0])
            tmdb_tv_id = (dj_sr.get("ProviderIds") or {}).get("Tmdb")
        if not tmdb_tv_id and moonbase._get_tmdb_key():
            yr_sn = dj_sr.get("ProductionYear") if dj_sr else (int(str(info.get("year", "")).strip()) if str(info.get("year", "")).strip().isdigit() else None)
            first_s = await moonbase.tmdb_best_match("tv", series_name, yr_sn)
            if first_s:
                tmdb_tv_id = str(first_s.get("id") or "")
                s_bp = first_s.get("backdrop_path") or ""
                if s_bp and dj_sr:
                    if not dj_sr.get("_TmdbBackdropUrl"):
                        dj_sr["_TmdbBackdropUrl"] = "https://" + "image." + "tmdb.org" + f"/t/p/w1280{s_bp}"
                        dj_sr["BackdropImageTags"] = ["tmdb"]
                        dj_sr.setdefault("ProviderIds", {})["Tmdb"] = tmdb_tv_id
                        with db.get_conn() as conn:
                            conn.execute("UPDATE items SET data_json=? WHERE id=?", (json.dumps(dj_sr), series_item_id))
    except Exception:
        pass

    episodes_raw = data.get("episodes") or {}
    seasons_meta = data.get("seasons") or []

    sorted_seasons = []
    for sk, elist in sorted(episodes_raw.items(), key=lambda x: int(x[0]) if str(x[0]).isdigit() else 999):
        if isinstance(elist, list):
            try:
                sorted_seasons.append((int(sk), elist))
            except ValueError:
                sorted_seasons.append((1, elist))

    tmdb_season_map = {}
    if tmdb_tv_id and moonbase._get_tmdb_key() and sorted_seasons:
        s_nums = [sn for sn, _ in sorted_seasons]
        try:
            s_res_list = await asyncio.gather(*[moonbase.tmdb_get(f"tv/{tmdb_tv_id}/season/{sn}") for sn in s_nums], return_exceptions=True)
            for sn, sd in zip(s_nums, s_res_list):
                if isinstance(sd, dict):
                    tmdb_season_map[sn] = {int(te["episode_number"]): te for te in (sd.get("episodes") or []) if te.get("episode_number") is not None}
        except Exception:
            pass

    seasons = []
    episodes = []
    by_id = {}
    img_base = "https://" + "image." + "tmdb.org" + "/t/p/w780"

    for s_num, ep_list in sorted_seasons:
        season_id = f"season_{series_id_num}_{s_num}"
        s_name = f"Season {s_num}"
        for sm in seasons_meta:
            if sm.get("season_number") == s_num and sm.get("name"):
                s_name = sm["name"]
                break
        s_obj = {
            "Name": s_name,
            "ServerId": core.SERVER_ID,
            "Id": season_id,
            "Type": "Season",
            "IndexNumber": s_num,
            "SeriesId": series_item_id,
            "SeriesName": series_name,
            "ProductionYear": int(str(info.get("year", "")).strip()) if str(info.get("year", "")).strip().isdigit() else None,
            "IsFolder": True
        }
        if series_cover:
            s_obj["ImageTags"] = {"Primary": "poster"}
            s_obj["SeriesPrimaryImageTag"] = "poster"
            s_obj["_LogoUrl"] = series_cover
        s_obj["ParentBackdropItemId"] = series_item_id
        s_obj["ParentBackdropImageTags"] = ["tmdb"]
        seasons.append(s_obj)
        by_id[season_id] = s_obj

        tmdb_eps = tmdb_season_map.get(s_num) or {}
        dedup_eps = {}

        for ep in ep_list:
            e_num = int(ep.get("episode_num") or 0)
            eid = str(ep.get("id", ""))
            ext = ep.get("container_extension") or "mp4"
            ep_info = ep.get("info") or {}
            te = tmdb_eps.get(e_num) or {}

            raw_title = (ep.get("title") or ep_info.get("name") or "").strip()
            cleaned_raw = re.sub(r"^.*?S\d{1,2}E\d{1,3}\s*[-:|]?\s*", "", raw_title, flags=re.I).strip()
            if te.get("name"):
                ep_title = te["name"].strip()
            else:
                ep_title = cleaned_raw or raw_title or f"Episode {e_num}"

            overview = (ep_info.get("plot") or ep_info.get("overview") or ep.get("plot") or te.get("overview") or "").strip()
            air_date = (te.get("air_date") or ep_info.get("releasedate") or ep_info.get("air_date") or ep.get("releasedate") or "").strip()

            disp_thumb = ep_info.get("movie_image") or ep_info.get("cover") or ep.get("cover") or ""
            tmdb_still = f"{img_base}{te['still_path']}" if te.get("still_path") else ""
            thumb = tmdb_still or disp_thumb or series_cover

            rt_sec = int(ep.get("duration_secs") or ep_info.get("duration_secs") or (int(te["runtime"]) * 60 if te.get("runtime") else 0))
            rt_ticks = rt_sec * 10_000_000 if rt_sec > 0 else 3600 * 10_000_000
            rating = ep_info.get("rating") or te.get("vote_average")

            src_lbl = _build_version_label(series_name, raw_title or ep_title, ext)
            alt_entry = {"id": f"ep_{eid}", "eid": eid, "ext": ext, "label": src_lbl}

            if e_num in dedup_eps:
                dedup_eps[e_num].setdefault("_AltSources", []).append(alt_entry)
            else:
                ep_obj = {
                    "Name": ep_title,
                    "ServerId": core.SERVER_ID,
                    "Id": f"ep_{eid}",
                    "Type": "Episode",
                    "MediaType": "Video",
                    "IndexNumber": e_num,
                    "ParentIndexNumber": s_num,
                    "SeriesId": series_item_id,
                    "SeriesName": series_name,
                    "SeasonId": season_id,
                    "SeasonName": s_name,
                    "IsFolder": False,
                    "Overview": overview,
                    "RunTimeTicks": rt_ticks,
                    "Container": ext,
                    "_ContainerExt": ext,
                    "_AltSources": [alt_entry]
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
                    ep_obj["ImageTags"] = {"Primary": f"ep_{eid}"}
                    ep_obj["_LogoUrl"] = thumb
                if series_cover:
                    ep_obj["SeriesPrimaryImageTag"] = "poster"
                if series_bd:
                    ep_obj["_TmdbBackdropUrl"] = series_bd
                ep_obj["ParentBackdropItemId"] = series_item_id
                ep_obj["ParentBackdropImageTags"] = ["tmdb"]

                dedup_eps[e_num] = ep_obj

        for ep_obj in dedup_eps.values():
            episodes.append(ep_obj)
            by_id[ep_obj["Id"]] = ep_obj

    core.SERIES_INFO_CACHE[cache_key] = {"ts": time.time(), "seasons": seasons, "episodes": episodes, "by_id": by_id}
    return seasons, episodes, by_id

    disp_url = core.get_dispatcharr_url()
    async with httpx.AsyncClient(timeout=30.0) as cl:
        r = await cl.get(
            f"{disp_url}/player_api.php",
            params={"username": session["username"], "password": session["password"], "action": "get_series_info", "series_id": series_id_num}
        )
        data = r.json() if r.status_code == 200 else {}

    episodes_raw = data.get("episodes") or {}
    seasons_meta = data.get("seasons") or []
    series_name = (data.get("info") or {}).get("name") or "Series"
    series_id = f"series_{series_id_num}"
    bd_url = (data.get("info") or {}).get("backdrop_path") or []
    series_bd = bd_url[0] if (isinstance(bd_url, list) and bd_url) else (bd_url if isinstance(bd_url, str) else "")

    seasons = []
    episodes = []
    by_id = {}

    for s_num_str, ep_list in episodes_raw.items():
        try:
            s_num = int(s_num_str)
        except ValueError:
            s_num = 1
        season_id = f"season_{series_id_num}_{s_num}"
        s_name = f"Season {s_num}"
        for sm in seasons_meta:
            if sm.get("season_number") == s_num and sm.get("name"):
                s_name = sm["name"]
                break
        s_obj = {
            "Name": s_name,
            "ServerId": core.SERVER_ID,
            "Id": season_id,
            "Type": "Season",
            "IndexNumber": s_num,
            "SeriesId": series_id,
            "SeriesName": series_name,
                    "ProductionYear": int(str((data.get("info") or {}).get("year", "")).strip()) if str((data.get("info") or {}).get("year", "")).strip().isdigit() else None,
            "IsFolder": True
        }
        seasons.append(s_obj)
        by_id[season_id] = s_obj

        dedup_eps = {}
        for ep in ep_list:
            e_num = int(ep.get("episode_num") or 0)
            eid = str(ep.get("id", ""))
            ext = ep.get("container_extension") or "mp4"
            e_title = ep.get("title") or f"Episode {e_num}"
            rt_sec = int(ep.get("duration_secs") or (ep.get("info") or {}).get("duration_secs") or 0)
            rt_ticks = rt_sec * 10_000_000 if rt_sec > 0 else 3600 * 10_000_000
            ep_logo = (ep.get("info") or {}).get("movie_image") or ""
            src_lbl = _build_version_label(series_name, e_title, ext)
            alt_entry = {"id": f"ep_{eid}", "eid": eid, "ext": ext, "label": src_lbl}

            if e_num in dedup_eps:
                dedup_eps[e_num].setdefault("_AltSources", []).append(alt_entry)
            else:
                ep_obj = {
                    "Name": e_title,
                    "ServerId": core.SERVER_ID,
                    "Id": f"ep_{eid}",
                    "Type": "Episode",
                    "MediaType": "Video",
                    "IndexNumber": e_num,
                    "ParentIndexNumber": s_num,
                    "SeriesId": series_id,
                    "SeriesName": series_name,
                    "SeasonId": season_id,
                    "SeasonName": s_name,
                    "IsFolder": False,
                    "RunTimeTicks": rt_ticks,
                    "Container": ext,
                    "_ContainerExt": ext,
                    "_LogoUrl": ep_logo,
                    "_AltSources": [alt_entry],
                    "ImageTags": {"Primary": f"ep_{eid}"} if ep_logo else {}
                }
                if series_bd:
                    ep_obj["_TmdbBackdropUrl"] = series_bd
                    ep_obj["ParentBackdropItemId"] = series_id
                    ep_obj["ParentBackdropImageTags"] = [f"bd_{series_id}"]
                dedup_eps[e_num] = ep_obj

        for ep_obj in dedup_eps.values():
            episodes.append(ep_obj)
            by_id[ep_obj["Id"]] = ep_obj

    core.SERIES_INFO_CACHE[cache_key] = {"ts": time.time(), "seasons": seasons, "episodes": episodes, "by_id": by_id}
    return seasons, episodes, by_id


def _apply_episode_unplayed_badges(user_id: str, ep_list: list) -> list:
    for it in ep_list:
        if it.get("Type") == "Episode" and it.get("SeriesId"):
            try:
                unp = _get_series_unplayed_count(user_id, it["SeriesId"])
                if unp > 0:
                    it.setdefault("UserData", {})["UnplayedItemCount"] = unp
                    it["SeriesUnplayedItemCount"] = unp
                    if it.get("SeriesPrimaryImageTag"):
                        it["SeriesPrimaryImageTag"] = f"unp_{unp}"
                    if isinstance(it.get("ImageTags"), dict) and "Primary" in it["ImageTags"]:
                        it["ImageTags"] = dict(it["ImageTags"])
                        it["ImageTags"]["Primary"] = f"unp_{unp}"
            except Exception:
                pass
    return ep_list


def _get_series_counts(user_id: str, series_id: str) -> tuple[int, int]:
    if not user_id or not series_id:
        return (0, 0)
    try:
        now_t = time.time()
        u_cache = core.UNPLAYED_MEM_CACHE
        if now_t - u_cache.get("ts", 0) > 120 or not u_cache.get("ep_ids_by_ser"):
            ep_map = {}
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
                played_rows = conn.execute("SELECT user_id, item_id FROM watch_state WHERE played=1").fetchall()
            played_by_u = {}
            for r in played_rows:
                played_by_u.setdefault(r[0], set()).add(r[1])
            u_cache.update({"ts": now_t, "ep_ids_by_ser": ep_map, "played_by_user": played_by_u})

        all_ep_ids = u_cache["ep_ids_by_ser"].get(series_id, set())
        total = len(all_ep_ids)
        if total == 0:
            return 0, 0
        u_played = u_cache["played_by_user"].get(user_id, set())
        p_cnt = len(all_ep_ids.intersection(u_played))
        return total, max(0, total - p_cnt)
    except Exception:
        return (0, 0)
    u_cache = core.UNPLAYED_MEM_CACHE
    now = time.time()
    if (now - u_cache.get("ts", 0)) > 60:
        with db.get_conn() as conn:
            all_eps = conn.execute("SELECT id, data_json FROM items WHERE type='Episode'").fetchall()
            played_rows = conn.execute("SELECT user_id, item_id FROM watch_state WHERE played=1").fetchall()
        ep_by_ser, ser_by_ep = {}, {}
        for row in all_eps:
            try:
                dj = json.loads(row[1])
                sid = dj.get("SeriesId")
                if sid:
                    ep_by_ser.setdefault(sid, set()).add(row[0])
                    ser_by_ep[row[0]] = sid
            except Exception:
                pass
        played_by_u = {}
        for r in played_rows:
            played_by_u.setdefault(r[0], set()).add(r[1])
        u_cache.update({"ts": now, "ep_ids_by_ser": ep_by_ser, "ser_by_ep": ser_by_ep, "played_by_user": played_by_u})

    all_ep_ids = u_cache["ep_ids_by_ser"].get(series_id, set())
    total = len(all_ep_ids)
    if total == 0:
        return 0, 0
    u_played = u_cache["played_by_user"].get(user_id, set())
    p_cnt = len(all_ep_ids.intersection(u_played))
    return total, max(0, total - p_cnt)


def _get_series_unplayed_count(user_id: str, series_id: str) -> int:
    return _get_series_counts(user_id, series_id)[1]


def attach_user_data(user_id: str, item: dict) -> dict:
    if not isinstance(item, dict):
        return item
    res = dict(item)
    iid = res.get("Id", "")
    st = core.get_user_item_state(user_id, iid)
    res["UserData"] = dict(st)
    itype = res.get("Type")
    if itype == "Series":
        tot, unp = _get_series_counts(user_id, iid)
        if tot > 0:
            res["ChildCount"] = tot
            res["UserData"]["UnplayedItemCount"] = unp
            res["UserData"]["PlayedPercentage"] = round(((tot - unp) / tot) * 100.0, 1)
            res["UserData"]["Played"] = (unp == 0)
    elif itype == "Episode":
        if res.get("SeriesId"):
            res["ParentBackdropItemId"] = res["SeriesId"]
            if not res.get("ParentBackdropImageTags"):
                res["ParentBackdropImageTags"] = [f"bd_{res['SeriesId']}"]
    return res


async def prewarm_channel_logos(items_list: list):
    img_dir = os.getenv("IMG_CACHE_DIR", "/data/img_cache")
    os.makedirs(img_dir, exist_ok=True)
    async with httpx.AsyncClient(timeout=4.0, follow_redirects=True) as client:
        async def fetch_one(x):
            logo_url = x.get("_LogoUrl")
            if not logo_url or not logo_url.startswith("http"):
                return
            safe_name = re.sub(r"[^a-zA-Z0-9_.-]", "_", x["Id"])
            cfile = os.path.join(img_dir, f"{safe_name}.bin")
            mfile = os.path.join(img_dir, f"{safe_name}.ct")
            if os.path.exists(cfile) and os.path.getsize(cfile) > 0:
                return
            try:
                r = await client.get(logo_url)
                if r.status_code == 200 and r.content:
                    def _write_sync():
                        with open(cfile, "wb") as f1, open(mfile, "w") as f2:
                            f1.write(r.content)
                            f2.write(r.headers.get("content-type", "image/png"))
                    await asyncio.to_thread(_write_sync)
            except Exception:
                pass
        await asyncio.gather(*(fetch_one(x) for x in items_list))


# ---------------------------------------------------------
# CREDITS & MEDIA SEGMENTS ENGINE
# ---------------------------------------------------------
async def _resolve_vod_or_ep_url(session: dict, eff_id: str) -> tuple[str, int]:
    disp_url = core.get_dispatcharr_url()
    if eff_id.startswith("vod_"):
        vid = eff_id.replace("vod_", "")
        _, vod_by_id = await fetch_dispatcharr_vod(session)
        it = vod_by_id.get(eff_id) or {}
        ext = it.get("_ContainerExt") or it.get("Container") or "mp4"
        dur_s = int((it.get("RunTimeTicks") or 7200 * 10_000_000) / 10_000_000)
        return f"{disp_url}/movie/{session['username']}/{session['password']}/{vid}.{ext}", max(dur_s, 600)

    eid = eff_id.replace("ep_", "")
    ext = ""
    dur_s = 3600
    for cached in core.SERIES_INFO_CACHE.values():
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


async def _bg_detect_episode_credits(session: dict, item_id: str):
    if not item_id.startswith("ep_") or item_id in _CREDITS_MEM or item_id in _CREDITS_SCANNING:
        return
    _CREDITS_SCANNING.add(item_id)
    try:
        target_url, dur_s = await _resolve_vod_or_ep_url(session, item_id)
        pr = await asyncio.create_subprocess_exec(
            "ffprobe", "-v", "error", "-user_agent", "VLC/3.0.18 LibVLC/3.0.18",
            "-show_entries", "format=duration:chapter=start_time,tags",
            "-of", "json", target_url,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL
        )
        p_out, _ = await asyncio.wait_for(pr.communicate(), timeout=12.0)
        pdata = json.loads((p_out or b"{}").decode("utf-8", "ignore"))
        real_dur = float((pdata.get("format") or {}).get("duration") or dur_s or 0)
        if real_dur > 60:
            ch_list = pdata.get("chapters") or []
            found_ch_start = None
            for ch in ch_list:
                c_title = (ch.get("tags") or {}).get("title", "").lower()
                c_start = float(ch.get("start_time") or 0)
                if any(k in c_title for k in ("credit", "outro", "end", "closing")) and c_start > (real_dur * 0.6):
                    found_ch_start = c_start
                    break
                if found_ch_start is None and c_start > (real_dur * 0.88):
                    found_ch_start = c_start
            if found_ch_start is not None:
                _CREDITS_MEM[item_id] = {"start_s": round(found_ch_start, 2), "dur_s": round(real_dur, 2), "method": "chapter"}
                core.save_json(_CREDITS_CACHE_FILE, _CREDITS_MEM)
                print(f"[CREDITS DETECT] {item_id}: Chapter marker hit at {found_ch_start:.1f}s / {real_dur:.1f}s")
                return

            # Stage 2: Probe tail silence
            tail_probe_s = min(240, int(real_dur * 0.15))
            tail_probe_s = max(45, tail_probe_s)
            ss_point = max(0, int(real_dur - tail_probe_s))
            pr_sil = await asyncio.create_subprocess_exec(
                "ffmpeg", "-ss", str(ss_point), "-i", target_url,
                "-t", str(tail_probe_s), "-af", "silencedetect=n=-38dB:d=0.8",
                "-f", "null", "-",
                stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE
            )
            _, sil_err = await asyncio.wait_for(pr_sil.communicate(), timeout=16.0)
            lines = (sil_err or b"").decode("utf-8", "ignore").splitlines()
            s_starts = []
            for ln in lines:
                m_st = re.search(r"silence_start:\s*([\d\.]+)", ln)
                if m_st:
                    s_starts.append(float(m_st.group(1)))
            cand = [ss_point + x for x in s_starts if (ss_point + x) >= (real_dur - 180)]
            if cand:
                det_time = cand[-1]
                _CREDITS_MEM[item_id] = {"start_s": round(det_time, 2), "dur_s": round(real_dur, 2), "method": "audio"}
                core.save_json(_CREDITS_CACHE_FILE, _CREDITS_MEM)
                print(f"[CREDITS DETECT] {item_id}: Silence marker hit at {det_time:.1f}s / {real_dur:.1f}s")
                return
    except Exception as ex:
        print(f"[CREDITS DETECT WARN] {item_id}: {ex}")
    finally:
        _CREDITS_SCANNING.discard(item_id)


@router.get("/MediaSegments/{item_id}")
async def get_media_segments(request: Request, item_id: str):
    session = core.get_session(request)
    if item_id.startswith("ep_"):
        if item_id not in _CREDITS_MEM and item_id not in _CREDITS_SCANNING:
            asyncio.create_task(_bg_detect_episode_credits(session, item_id))
        try:
            target_url, dur_s = await _resolve_vod_or_ep_url(session, item_id)
            c_ent = _CREDITS_MEM.get(item_id)
            rt_s = float(c_ent["dur_s"]) if (isinstance(c_ent, dict) and c_ent.get("dur_s")) else float(dur_s)
            start_s = float(c_ent["start_s"]) if (isinstance(c_ent, dict) and c_ent.get("start_s")) else 0.0
            if not start_s:
                g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG)
                outro_cfg = int(g.get("nextUpOutroSeconds") if g.get("nextUpOutroSeconds") is not None else 45)
                if outro_cfg > 0 and rt_s > 60:
                    start_s = max(0.0, rt_s - outro_cfg)
            if start_s > 0 and rt_s > start_s:
                return {
                    "Items": [{
                        "Id": f"seg_{item_id}_outro",
                        "ItemId": item_id,
                        "Type": "Outro",
                        "StartTicks": int(start_s * 10_000_000),
                        "EndTicks": int(rt_s * 10_000_000)
                    }],
                    "TotalRecordCount": 1
                }
        except Exception:
            pass
    return {"Items": [], "TotalRecordCount": 0}


# ---------------------------------------------------------
# DATABASE SYNC, CRON SCHEDULER & FAST SSD SNAPSHOT
# ---------------------------------------------------------
async def sync_user_to_sqlite(session: dict):
    uid = session["user_id"]
    if uid in _SYNCING_USERS:
        return
    def _chk_sync_meta():
        with db.get_conn() as c:
            r = c.execute("SELECT last_sync FROM sync_meta WHERE user_id=?", (uid,)).fetchone()
            return r["last_sync"] if r else 0
    last_s = await asyncio.to_thread(_chk_sync_meta)
    row = {"last_sync": last_s} if last_s else None
    if row and (time.time() - row["last_sync"] < 14400):
        return
    _SYNCING_USERS.add(uid)
    try:
        chans, _, _ = await livetv.fetch_dispatcharr_channels(session)
        movies, _ = await fetch_dispatcharr_vod(session)
        series, _ = await fetch_dispatcharr_series(session)
        all_recs = chans + movies + series
        await asyncio.to_thread(db.upsert_catalog, uid, all_recs)
        moonbase._NORM_LIB_INDEX.pop(uid, None)
        print(f"[SQLITE] Indexed {len(all_recs)} items into FTS5 for user {session['username']}")
    finally:
        _SYNCING_USERS.discard(uid)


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
    try:
        return (
            _cron_match_field(parts[0], dt.minute, 0, 59)
            and _cron_match_field(parts[1], dt.hour, 0, 23)
            and _cron_match_field(parts[2], dt.day, 1, 31)
            and _cron_match_field(parts[3], dt.month, 1, 12)
            and _cron_match_field(parts[4], dt.weekday(), 0, 6)
        )
    except Exception:
        return False


async def force_full_dispatcharr_sync():
    sessions = core.load_json(core.SESSIONS_FILE)
    sess = next(iter(sessions.values()), None) if isinstance(sessions, dict) else None
    if not sess:
        g_cfg = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG)
        u = (g_cfg.get("dispatcharrUser") or os.getenv("DISPATCHARR_USER") or "").strip()
        p = (g_cfg.get("dispatcharrPass") or os.getenv("DISPATCHARR_PASS") or "").strip()
        if u and p:
            sess = {"user_id": "563a127d-87fe-5d90-bc5e-a719a2965f50", "username": u, "password": p}
            core.save_json(core.SESSIONS_FILE, {"admin_bootstrap_session": sess})
    if not sess:
        return {"ok": False, "detail": "No active session. Please enter Dispatcharr Username & Password in Admin UI."}
    uname, uid = sess["username"], sess["user_id"]
    meta_by_key, mov_ws_snap, ep_ws_snap = {}, [], []
    with db.get_conn() as conn:
        for r in conn.execute("SELECT type, name, year, data_json FROM items WHERE type IN ('Movie', 'Series') AND data_json LIKE ?", ('%"Tmdb"%',)).fetchall():
            dj = json.loads(r[3])
            nn = core.norm_title_str(r[1] or "")
            if nn:
                meta_by_key[(r[0], nn, r[2] or 0)] = (dj.get("ProviderIds"), dj.get("_TmdbBackdropUrl"), dj.get("BackdropImageTags"), dj.get("Genres"), dj.get("GenreItems"))
        for r in conn.execute("SELECT w.user_id, w.item_id, w.ticks, w.played, w.last_played, i.type, i.name, i.year, i.data_json FROM watch_state w JOIN items i ON w.user_id=i.user_id AND w.item_id=i.id").fetchall():
            dj = json.loads(r[8])
            if r[5] == "Movie":
                mov_ws_snap.append((r[0], r[1], core.norm_title_str(r[6] or ""), r[7] or 0, r[2], r[3], r[4]))
            elif r[5] == "Episode":
                s_ident = core.series_identity_key(dj.get("SeriesName") or "", dj.get("ProductionYear"))
                ep_ws_snap.append((r[0], r[1], s_ident, int(dj.get("ParentIndexNumber") or 1), int(dj.get("IndexNumber") or 0), r[2], r[3], r[4]))
        old_ser_dc = dict(conn.execute("SELECT id, date_created FROM items WHERE user_id=? AND type='Series'", (uid,)).fetchall())
        old_ser_names = {r[0]: core.series_identity_key(r[1] or "", r[2]) for r in conn.execute("SELECT id, name, year FROM items WHERE type='Series'").fetchall()}
        conn.execute("DELETE FROM items WHERE user_id=? AND type IN ('Movie', 'Series')", (uid,))
        conn.commit()

    core.CHANNEL_CACHE.pop(uname, None)
    VOD_CACHE.pop(uname, None)
    SERIES_CACHE.pop(uname, None)
    core.SERIES_INFO_CACHE.clear()
    moonbase._NORM_LIB_INDEX.clear()
    if _APP_REF:
        _APP_REF.state.cg_resp_cache = {}
        _APP_REF.state.livetv_resp_cache = {}
        _APP_REF.state.chan_list_dict = None

    chans, _, _ = await livetv.fetch_dispatcharr_channels(sess)
    vods, _ = await fetch_dispatcharr_vod(sess)
    sers, _ = await fetch_dispatcharr_series(sess)

    new_mov_map, new_ser_map = {}, {}
    for it in (vods + sers):
        nn = core.norm_title_str(it.get("Name") or "")
        yr = it.get("ProductionYear") or 0
        pm = meta_by_key.get((it.get("Type"), nn, yr)) or meta_by_key.get((it.get("Type"), nn, 0))
        if pm:
            if pm[0]:
                it.setdefault("ProviderIds", {}).update(pm[0])
            if pm[1]:
                it["_TmdbBackdropUrl"] = pm[1]
            if pm[2]:
                it["BackdropImageTags"] = pm[2]
            if len(pm) > 3 and pm[3]:
                it["Genres"] = pm[3]
            if len(pm) > 4 and pm[4]:
                it["GenreItems"] = pm[4]
        if it.get("Type") == "Movie" and nn:
            new_mov_map.setdefault((nn, yr), it["Id"])
            new_mov_map.setdefault((nn, 0), it["Id"])
        elif it.get("Type") == "Series" and nn:
            s_ident = core.series_identity_key(it.get("Name") or "", it.get("ProductionYear"))
            new_ser_map.setdefault(s_ident, []).append(it["Id"])

    all_catalog = chans + vods + sers
    await asyncio.to_thread(db.upsert_catalog, uid, all_catalog)

    migrated_ws = []
    for u_id, old_id, m_nn, m_yr, tcks, plyd, lp in mov_ws_snap:
        nid = new_mov_map.get((m_nn, m_yr)) or new_mov_map.get((m_nn, 0))
        if nid:
            migrated_ws.append((u_id, nid, tcks, plyd, lp))
    with db.get_conn() as conn:
        for u_id, nid, tcks, plyd, lp in migrated_ws:
            conn.execute("INSERT OR REPLACE INTO watch_state (user_id, item_id, ticks, played, last_played) VALUES (?, ?, ?, ?, ?)", (u_id, nid, tcks, plyd, lp))
        conn.commit()

    pb_all = core.get_pb_mem()
    for u_id, nid, tcks, plyd, lp in migrated_ws:
        u_p = pb_all.setdefault(u_id, {})
        u_p[nid] = {"PlaybackPositionTicks": tcks, "Played": bool(plyd), "LastPlayedDate": lp, "IsFavorite": u_p.get(nid, {}).get("IsFavorite", False)}
    core.save_user_playback_state(pb_all)

    try:
        sem = asyncio.Semaphore(15)
        changed_watched = []
        for old_sid, s_ident in old_ser_names.items():
            new_sids = new_ser_map.get(s_ident, [])
            if not new_sids:
                continue
            matching_ep_ws = [x for x in ep_ws_snap if x[2] == s_ident]
            if not matching_ep_ws:
                continue
            new_primary_sid = new_sids[0]
            changed_watched.append((new_primary_sid, matching_ep_ws))

        async def _upd_cw(entry):
            n_sid, eps_ws = entry
            async with sem:
                try:
                    s_num_p = n_sid.replace("series_", "")
                    _, new_eps, _ = await fetch_series_detail(sess, s_num_p)
                    ep_lookup = {}
                    for ne in new_eps:
                        s_idx = int(ne.get("ParentIndexNumber") or 1)
                        e_idx = int(ne.get("IndexNumber") or 0)
                        ep_lookup[(s_idx, e_idx)] = ne["Id"]
                    ep_ws_batch = []
                    for u_id, old_eid, _, s_idx, e_idx, tcks, plyd, lp in eps_ws:
                        nid = ep_lookup.get((s_idx, e_idx))
                        if nid:
                            ep_ws_batch.append((u_id, nid, tcks, plyd, lp))
                    if ep_ws_batch:
                        with db.get_conn() as conn_ep:
                            for u_id, nid, tcks, plyd, lp in ep_ws_batch:
                                conn_ep.execute("INSERT OR REPLACE INTO watch_state (user_id, item_id, ticks, played, last_played) VALUES (?, ?, ?, ?, ?)", (u_id, nid, tcks, plyd, lp))
                            conn_ep.commit()
                        for u_id, nid, tcks, plyd, lp in ep_ws_batch:
                            u_p = pb_all.setdefault(u_id, {})
                            u_p[nid] = {"PlaybackPositionTicks": tcks, "Played": bool(plyd), "LastPlayedDate": lp, "IsFavorite": u_p.get(nid, {}).get("IsFavorite", False)}
                        core.save_user_playback_state(pb_all)
                except Exception:
                    pass
        if changed_watched:
            await asyncio.gather(*(_upd_cw(x) for x in changed_watched[:40]))
    except Exception:
        pass

    if _APP_REF:
        _APP_REF.state.nextup_cache = {}
    moonbase._NORM_LIB_INDEX.clear()
    res = {
        "ok": True,
        "channels": len(chans),
        "movies": len(vods),
        "series": len(sers),
        "migratedWatchItems": len(migrated_ws),
        "lastSync": datetime.now(ZoneInfo(os.getenv("TZ") or "America/Chicago")).strftime("%Y-%m-%d %I:%M %p")
    }
    core.save_json(SYNC_STATUS_FILE, res)
    asyncio.create_task(asyncio.to_thread(_save_ram_snapshot_sync))
    return res


@router.get("/admin/api/sync-status")
async def get_sync_status():
    return core.load_json(SYNC_STATUS_FILE)


@router.post("/Moonfin/SyncLibrary")
@router.post("/admin/api/sync-library")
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


async def _start_periodic_sync():
    try:
        with db.get_conn() as conn:
            moonbase._ensure_tmdb_index(conn)
            for ck, iid in list(moonbase._TMDB_MATCH_CACHE.items()):
                if iid and ":" in ck:
                    parts = ck.split(":")
                    if len(parts) == 3:
                        conn.execute("INSERT OR REPLACE INTO tmdb_index (user_id, tmdb_id, item_id) VALUES (?, ?, ?)", (parts[0], parts[2], iid))
    except Exception:
        pass
    asyncio.create_task(_periodic_dispatcharr_sync_loop())

    async def _warm_guide_loop():
        await asyncio.sleep(45)
        while True:
            s_all_w = core.load_json(core.SESSIONS_FILE)
            if isinstance(s_all_w, dict):
                for sv_w in s_all_w.values():
                    if isinstance(sv_w, dict) and sv_w.get("user_id") and sv_w.get("username"):
                        try:
                            uid_w, un_w = sv_w["user_id"], sv_w["username"]
                            items_w = (core.CHANNEL_CACHE.get(un_w) or {}).get("items") or []
                            if items_w:
                                cg_out_w, pcats_w = [], set()
                                for c in livetv.filter_allowed_channels(items_w):
                                    ci = attach_user_data(uid_w, c)
                                    cname = c.get("_CategoryName") or "General"
                                    cg_out_w.append({
                                        "Id": ci["Id"], "Name": ci.get("Name", ""),
                                        "ChannelNumber": ci.get("ChannelNumber", ""),
                                        "ServerId": ci.get("ServerId", core.SERVER_ID),
                                        "Type": "TvChannel", "MediaType": "Video",
                                        "ImageTags": ci.get("ImageTags") or {},
                                        "UserData": ci.get("UserData") or {}, "groups": [cname]
                                    })
                                    for g in ((ci.get("CurrentProgram") or {}).get("Genres") or []):
                                        if g:
                                            pcats_w.add(str(g))
                                if _APP_REF:
                                    if not hasattr(_APP_REF.state, "cg_resp_cache") or _APP_REF.state.cg_resp_cache is None:
                                        _APP_REF.state.cg_resp_cache = {}
                                    _APP_REF.state.cg_resp_cache[uid_w] = {
                                        "ts": time.time(),
                                        "bytes": json.dumps({"supported": True, "partial": False, "channels": cg_out_w, "programmeCategories": sorted(pcats_w)}).encode("utf-8")
                                    }
                        except Exception:
                            pass
            await asyncio.sleep(1500)
    asyncio.create_task(_warm_guide_loop())


async def _prewarm_tmdb_rows(wipe_index: bool = False):
    try:
        with db.get_conn() as conn:
            moonbase._ensure_tmdb_index(conn)
            if wipe_index:
                conn.execute("DELETE FROM tmdb_index")
                moonbase._TMDB_MATCH_CACHE.clear()
                moonbase._NORM_LIB_INDEX.clear()
        s_all = core.load_json(core.SESSIONS_FILE)
        if isinstance(s_all, dict):
            for _sv in s_all.values():
                if isinstance(_sv, dict) and _sv.get("username") and _sv.get("password"):
                    try:
                        await fetch_dispatcharr_vod(_sv)
                        await fetch_dispatcharr_series(_sv)
                        await livetv.fetch_dispatcharr_channels(_sv)
                    except Exception:
                        pass
        uids = list({v.get("user_id") for v in (s_all.values() if isinstance(s_all, dict) else []) if isinstance(v, dict) and v.get("user_id")})
        if not uids:
            with db.get_conn() as conn:
                uids = [r[0] for r in conn.execute("SELECT DISTINCT user_id FROM items").fetchall()]
        charts = [
            "movie/top_rated", "tv/top_rated", "trending/movie/week", "trending/tv/week",
            "movie/popular", "tv/popular", "movie/now_playing", "movie/upcoming",
            "tv/airing_today", "tv/on_the_air", "trending/movie/day", "trending/tv/day", "trending/all/week"
        ]
        for ch in charts:
            data = await moonbase.tmdb_get(ch, {"page": 1})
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
                await asyncio.to_thread(moonbase._match_tmdb_batch_sync, u, to_chk)
        print("[TMDB] Rebuilt tmdb_index with fresh post-sync item IDs!")
        if wipe_index and hasattr(admin_ui, "_run_tmdb_enrich_task"):
            asyncio.create_task(admin_ui._run_tmdb_enrich_task(active_only=True))
    except Exception as e:
        print("[TMDB] Prewarm error:", e)


def _save_ram_snapshot_sync():
    try:
        s_all = core.load_json(core.SESSIONS_FILE)
        ltv_r = dict(getattr(_APP_REF.state, "livetv_resp_cache", None) or {}) if _APP_REF else {}
        cg_r = dict(getattr(_APP_REF.state, "cg_resp_cache", None) or {}) if _APP_REF else {}
        ch_d = getattr(_APP_REF.state, "chan_list_dict", None) if _APP_REF else None
        if isinstance(s_all, dict) and core.CHANNEL_CACHE:
            seen_u = set()
            for sv in s_all.values():
                if not isinstance(sv, dict) or not sv.get("user_id") or not sv.get("username"):
                    continue
                uid_s, un_s = sv["user_id"], sv["username"]
                if uid_s in seen_u:
                    continue
                seen_u.add(uid_s)
                items_s = (core.CHANNEL_CACHE.get(un_s) or {}).get("items") or []
                if items_s:
                    ch_list_s, cg_out_s, pcats_s = [], [], set()
                    for c in livetv.filter_allowed_channels(items_s):
                        ci = attach_user_data(uid_s, c)
                        ch_list_s.append(ci)
                        cname = c.get("_CategoryName") or "General"
                        cg_out_s.append({
                            "Id": ci["Id"], "Name": ci.get("Name", ""), "ChannelNumber": ci.get("ChannelNumber", ""),
                            "ServerId": ci.get("ServerId", core.SERVER_ID), "Type": "TvChannel",
                            "MediaType": "Video", "ImageTags": ci.get("ImageTags") or {},
                            "UserData": ci.get("UserData") or {}, "groups": [cname]
                        })
                        for g in ((ci.get("CurrentProgram") or {}).get("Genres") or []):
                            if g:
                                pcats_s.add(str(g))
                    ch_d = {"uid": uid_s, "ts": time.time(), "items": list(ch_list_s)}
                    ltv_r[f"{uid_s}:0:0:False"] = json.dumps({"Items": ch_list_s, "TotalRecordCount": len(ch_list_s)}).encode("utf-8")
                    if cg_out_s:
                        cg_r[uid_s] = {"ts": time.time(), "bytes": json.dumps({"supported": True, "partial": False, "channels": cg_out_s, "programmeCategories": sorted(pcats_s)}).encode("utf-8")}
            if _APP_REF:
                _APP_REF.state.chan_list_dict = ch_d
                _APP_REF.state.livetv_resp_cache = ltv_r
                _APP_REF.state.cg_resp_cache = cg_r
        eps_mem = getattr(_APP_REF.state, "eps_by_ser_mem", None) if _APP_REF else None
        if not eps_mem:
            with db.get_conn() as _cne:
                _erows = _cne.execute("SELECT data_json FROM items WHERE type='Episode'").fetchall()
            eps_mem = {}
            for _er in _erows:
                _ej = json.loads(_er[0])
                _esid = _ej.get("SeriesId")
                if _esid and _ej.get("Id"):
                    eps_mem.setdefault(_esid, {})[_ej["Id"]] = _ej
            if _APP_REF:
                _APP_REF.state.eps_by_ser_mem = eps_mem
        snap = {
            "ts": time.time(),
            "vod": VOD_CACHE,
            "series": SERIES_CACHE,
            "channels": core.CHANNEL_CACHE,
            "epg": epg.EPG_CACHE,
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
                    core.CHANNEL_CACHE[k] = v
                if isinstance(snap.get("epg"), dict) and snap["epg"].get("by_epg_id"):
                    epg.EPG_CACHE.update(snap["epg"])
                    epg.EPG_CACHE["ts"] = now_ts
                if _APP_REF:
                    if snap.get("ltv_resp"):
                        _APP_REF.state.livetv_resp_cache = snap["ltv_resp"]
                    if snap.get("cg_resp"):
                        for _cg_v in snap["cg_resp"].values():
                            if isinstance(_cg_v, dict):
                                _cg_v["ts"] = now_ts
                        _APP_REF.state.cg_resp_cache = snap["cg_resp"]
                    if snap.get("chan_dict"):
                        if isinstance(snap["chan_dict"], dict):
                            snap["chan_dict"]["ts"] = now_ts
                        _APP_REF.state.chan_list_dict = snap["chan_dict"]
                    if snap.get("eps_mem"):
                        _APP_REF.state.eps_by_ser_mem = snap["eps_mem"]
                print(f"[FAST BOOT] Restored full RAM state from SSD snapshot in {time.time() - t0:.2f}s!")
                return True
    except Exception as ex:
        print("[FAST BOOT SNAPSHOT WARN]", ex)

    now_ts = time.time()
    epg.load_epg_from_disk(now_ts)
    try:
        with db.get_conn() as conn:
            u_rows = conn.execute("SELECT DISTINCT user_id FROM items").fetchall()
            s_all = core.load_json(core.SESSIONS_FILE)
            uid_to_uname = {}
            if isinstance(s_all, dict):
                for _sv in s_all.values():
                    if isinstance(_sv, dict) and _sv.get("user_id") and _sv.get("username"):
                        uid_to_uname[_sv["user_id"]] = _sv["username"]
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
        _save_ram_snapshot_sync()
    except Exception as ex:
        print("[STARTUP HYDRATE WARN]", ex)
    return False


async def on_startup_prewarm(app):
    init_sync_worker(app)
    app.state.server_ready = False
    fast_ok = await asyncio.to_thread(_hydrate_caches_from_sqlite_sync)
    s_all = core.load_json(core.SESSIONS_FILE)
    if not fast_ok:
        if isinstance(s_all, dict):
            for _sv in s_all.values():
                if isinstance(_sv, dict) and _sv.get("username") and _sv.get("password"):
                    await livetv._refresh_channels_bg(_sv)
                    break
        if isinstance(s_all, dict):
            for _sv in s_all.values():
                if isinstance(_sv, dict) and _sv.get("user_id") and _sv.get("username"):
                    try:
                        from starlette.requests import Request as _Req
                        _fake_req = _Req({"type": "http", "headers": [], "query_string": b""})
                        await items.get_next_up_sqlite(_fake_req, Limit=50)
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
                        await livetv._refresh_channels_bg(_sv)
                        break
            await asyncio.to_thread(_save_ram_snapshot_sync)
        asyncio.create_task(_deferred_bg_refresh())