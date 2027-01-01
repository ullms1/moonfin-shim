"""
routers/library.py - VOD Catalog, Latest Items, Full TMDB Enrichment,
                      Media Source Resolution & Stream Subtitles
"""

import os
import re
import time
import uuid
import random
import asyncio
from fastapi import APIRouter, Request, Response, HTTPException, Query
import httpx
import admin_ui
import db
import dvr
import siriusxm
import core
from routers import moonbase

router = APIRouter(tags=["Library & VOD"])

OFFICIAL_TMDB_GENRES = [
    "Action", "Adventure", "Animation", "Comedy", "Crime", "Documentary",
    "Drama", "Family", "Fantasy", "History", "Horror", "Music", "Mystery",
    "Romance", "Science Fiction", "TV Movie", "Thriller", "War", "Western"
]
OFFICIAL_TMDB_GENRES_LOWER = {g.lower() for g in OFFICIAL_TMDB_GENRES}

_CURATED_400_FILE = "/data/curated_tmdb_top.json"
_CURATED_400_MEM = core.load_json(_CURATED_400_FILE)
_CURATED_400_RUNNING = set()

# Reference hooks injected from shim.py
_APP_REF = None
_FETCH_VOD_FN = None
_FETCH_SERIES_FN = None
_FETCH_CHANNELS_FN = None
_FETCH_SERIES_DETAIL_FN = None
_ATTACH_USER_DATA_FN = None
_FIND_ITEM_ANY_CACHE_FN = None
_BUILD_GENRE_CATALOG_FN = None
_GET_GENRES_FN = None
_DETECT_CREDITS_FN = None
_RESOLVE_RUNTIME_TICKS_FN = None
_FROM_JF_UUID_FN = None
_DISPATCHARR_URL = ""
_VOD_CACHE = {}
_SERIES_CACHE = {}
_SERIES_INFO_CACHE = {}
_CHANNEL_CACHE = {}
_CREDITS_MEM = {}
_CREDITS_SCANNING = set()


def init_library_hooks(
    app=None,
    fetch_vod_fn=None,
    fetch_series_fn=None,
    fetch_channels_fn=None,
    fetch_series_detail_fn=None,
    attach_user_data_fn=None,
    find_item_any_cache_fn=None,
    build_genre_catalog_fn=None,
    get_genres_fn=None,
    detect_credits_fn=None,
    resolve_runtime_ticks_fn=None,
    from_jf_uuid_fn=None,
    dispatcharr_url="",
    vod_cache=None,
    series_cache=None,
    series_info_cache=None,
    channel_cache=None,
    credits_mem=None,
    credits_scanning=None
):
    global _APP_REF, _FETCH_VOD_FN, _FETCH_SERIES_FN, _FETCH_CHANNELS_FN, _FETCH_SERIES_DETAIL_FN
    global _ATTACH_USER_DATA_FN, _FIND_ITEM_ANY_CACHE_FN, _BUILD_GENRE_CATALOG_FN, _GET_GENRES_FN
    global _DETECT_CREDITS_FN, _RESOLVE_RUNTIME_TICKS_FN, _FROM_JF_UUID_FN, _DISPATCHARR_URL
    global _VOD_CACHE, _SERIES_CACHE, _SERIES_INFO_CACHE, _CHANNEL_CACHE, _CREDITS_MEM, _CREDITS_SCANNING

    if app:
        _APP_REF = app
    if fetch_vod_fn:
        _FETCH_VOD_FN = fetch_vod_fn
    if fetch_series_fn:
        _FETCH_SERIES_FN = fetch_series_fn
    if fetch_channels_fn:
        _FETCH_CHANNELS_FN = fetch_channels_fn
    if fetch_series_detail_fn:
        _FETCH_SERIES_DETAIL_FN = fetch_series_detail_fn
    if attach_user_data_fn:
        _ATTACH_USER_DATA_FN = attach_user_data_fn
    if find_item_any_cache_fn:
        _FIND_ITEM_ANY_CACHE_FN = find_item_any_cache_fn
    if build_genre_catalog_fn:
        _BUILD_GENRE_CATALOG_FN = build_genre_catalog_fn
    if get_genres_fn:
        _GET_GENRES_FN = get_genres_fn
    if detect_credits_fn:
        _DETECT_CREDITS_FN = detect_credits_fn
    if resolve_runtime_ticks_fn:
        _RESOLVE_RUNTIME_TICKS_FN = resolve_runtime_ticks_fn
    if from_jf_uuid_fn:
        _FROM_JF_UUID_FN = from_jf_uuid_fn
    if dispatcharr_url:
        _DISPATCHARR_URL = dispatcharr_url.strip().rstrip("/")
    if vod_cache is not None:
        _VOD_CACHE = vod_cache
    if series_cache is not None:
        _SERIES_CACHE = series_cache
    if series_info_cache is not None:
        _SERIES_INFO_CACHE = series_info_cache
    if channel_cache is not None:
        _CHANNEL_CACHE = channel_cache
    if credits_mem is not None:
        _CREDITS_MEM = credits_mem
    if credits_scanning is not None:
        _CREDITS_SCANNING = credits_scanning


def _attach_user_data(uid: str, it: dict) -> dict:
    if _ATTACH_USER_DATA_FN:
        return _ATTACH_USER_DATA_FN(uid, it)
    return it


def _from_jf_uuid(val: str) -> str:
    if _FROM_JF_UUID_FN:
        return _FROM_JF_UUID_FN(val)
    return val


def _find_item_any_cache(uid: str, item_id: str):
    if _FIND_ITEM_ANY_CACHE_FN:
        return _FIND_ITEM_ANY_CACHE_FN(uid, item_id)
    return None


def _get_tmdb_top_settings() -> tuple[int, int]:
    g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, admin_ui.DEFAULT_GLOBAL_CONFIG)
    return max(10, int(g.get("tmdbMinVotes") or 400)), max(50, int(g.get("tmdbTopLimit") or 1000))


async def _refresh_top1000_type(uid: str, mtype: str):
    key_t = f"{uid}:{mtype}"
    if key_t in _CURATED_400_RUNNING or not moonbase.get_tmdb_key():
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
                data = await moonbase.tmdb_get(ep, {"vote_count.gte": min_v, "sort_by": sort_mode, "page": pg})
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
                await asyncio.to_thread(moonbase._match_tmdb_batch_sync, uid, to_chk)
                for tid_s in tids_pg:
                    lid = moonbase._TMDB_MATCH_CACHE.get(f"{uid}:{mtype}:{tid_s}")
                    if lid and lid not in seen_ids:
                        seen_ids.add(lid)
                        matched_ids.append(lid)
                        if len(matched_ids) >= lim_v:
                            break
                await asyncio.sleep(0.15)
        if matched_ids:
            _CURATED_400_MEM[key_t] = {"ts": time.time(), "min_votes": min_v, "limit": lim_v, "ids": matched_ids}
            core.save_json(_CURATED_400_FILE, _CURATED_400_MEM)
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
    _, pool_by_id = await (_FETCH_VOD_FN(session) if mtype == "Movie" else _FETCH_SERIES_FN(session))
    return [pool_by_id[iid] for iid in (ent.get("ids") or [])[:_get_tmdb_top_settings()[1]] if iid in pool_by_id]


async def _enrich_item_full_tmdb(uid: str, raw_it: dict, media_type: str):
    if raw_it.get("_TmdbFull") or not moonbase.get_tmdb_key():
        return
    tid = str((raw_it.get("ProviderIds") or {}).get("Tmdb") or "")
    if not tid:
        hit = await moonbase.tmdb_best_match(media_type, raw_it.get("Name") or "", raw_it.get("ProductionYear"))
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
    det = await moonbase.tmdb_get(f"{media_type}/{tid}", {"append_to_response": "credits,release_dates,content_ratings"})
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
    if eid not in _CREDITS_MEM and eid not in _CREDITS_SCANNING and _DETECT_CREDITS_FN:
        asyncio.create_task(_DETECT_CREDITS_FN(session, eid))
    rt = _RESOLVE_RUNTIME_TICKS_FN(uid, eid, ep_item) if _RESOLVE_RUNTIME_TICKS_FN else 0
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


# ---------------------------------------------------------
# LATEST ITEMS
# ---------------------------------------------------------
@router.get("/Users/{user_id}/Items/Latest")
@router.get("/Items/Latest")
async def get_latest_items(
    request: Request,
    user_id: str = "",
    IncludeItemTypes: str = Query(default=""),
    ParentId: str = Query(default=""),
    Limit: int = Query(default=20)
):
    session = core.get_session(request)
    uid = session["user_id"]

    if "Genre" in (IncludeItemTypes or "").split(",") and _GET_GENRES_FN:
        return await _GET_GENRES_FN(request, user_id=uid, StartIndex=0, Limit=Limit, SearchTerm="")

    if "Movie" in IncludeItemTypes or ParentId == core.MOVIES_VIEW_ID:
        movies, _ = await _FETCH_VOD_FN(session)
        sample = movies[-Limit:] if len(movies) > Limit else movies
        return [_attach_user_data(uid, m) for m in reversed(sample)]

    if "Series" in IncludeItemTypes or "Episode" in IncludeItemTypes or ParentId == core.SERIES_VIEW_ID:
        series, _ = await _FETCH_SERIES_FN(session)
        sample = series[-Limit:] if len(series) > Limit else series
        return [_attach_user_data(uid, s) for s in reversed(sample)]

    if "TvChannel" in IncludeItemTypes or ParentId == core.LIVETV_VIEW_ID:
        items, _, _ = await _FETCH_CHANNELS_FN(session)
        return items[:Limit]

    if "Audio" in IncludeItemTypes or "MusicAlbum" in IncludeItemTypes or ParentId == siriusxm.MUSIC_VIEW_ID:
        chans, _, _ = await _FETCH_CHANNELS_FN(session)
        sxm_chans = [c for c in chans if siriusxm.is_sxm_channel(c)][:Limit]
        np_map = await siriusxm.warm_now_playing(sxm_chans)
        if "MusicAlbum" in IncludeItemTypes and "Audio" not in IncludeItemTypes:
            return [_attach_user_data(uid, siriusxm.channel_to_album(c, core.SERVER_ID, np_map.get(c["Id"]))) for c in sxm_chans]
        return [_attach_user_data(uid, siriusxm.channel_to_audio(c, core.SERVER_ID, np_map.get(c["Id"]))) for c in sxm_chans]

    return []


# ---------------------------------------------------------
# CATALOG ITEMS
# ---------------------------------------------------------
@router.get("/Users/{user_id}/Items")
@router.get("/Items")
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
    session = core.get_session(request)
    uid = session["user_id"]
    qp_gi = request.query_params
    NameStartsWith = NameStartsWith or qp_gi.get("nameStartsWith") or ""
    NameStartsWithOrGreater = NameStartsWithOrGreater or qp_gi.get("nameStartsWithOrGreater") or ""
    SortBy = SortBy or qp_gi.get("sortBy") or ""
    SortOrder = qp_gi.get("sortOrder") or SortOrder
    SearchTerm = SearchTerm or qp_gi.get("searchTerm") or ""
    Filters = Filters or qp_gi.get("filters") or ""

    if Limit == 1 and not SearchTerm and not Filters and ParentId in (core.LIVETV_VIEW_ID, core.MOVIES_VIEW_ID, core.SERIES_VIEW_ID):
        if ParentId == core.LIVETV_VIEW_ID:
            cached_ch = _CHANNEL_CACHE.get(session["username"])
            if cached_ch and cached_ch.get("items"):
                return {"Items": cached_ch["items"][:1], "TotalRecordCount": len(cached_ch["items"])}
            return {"Items": [{"Name": "Live TV", "ServerId": core.SERVER_ID, "Id": "live_1", "Type": "TvChannel"}], "TotalRecordCount": 1}
        elif ParentId == core.MOVIES_VIEW_ID:
            return {"Items": [{"Name": "Movies", "ServerId": core.SERVER_ID, "Id": "vod_1", "Type": "Movie"}], "TotalRecordCount": 1}
        elif ParentId == core.SERIES_VIEW_ID:
            return {"Items": [{"Name": "Shows", "ServerId": core.SERVER_ID, "Id": "series_1", "Type": "Series"}], "TotalRecordCount": 1}

    if "ProviderIds" in request.query_params.get("Fields", "") and not SearchTerm and not ParentId and not Ids:
        with db.get_conn() as conn:
            moonbase._ensure_tmdb_index(conn)
            rows = conn.execute(
                "SELECT i.data_json, t.tmdb_id FROM items i JOIN tmdb_index t ON i.id=t.item_id GROUP BY i.id",
            ).fetchall()
        matched_all = []
        for r in rows:
            dj = core.json.loads(r[0])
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
                moonbase._ensure_tmdb_index(conn)
                tmap = dict(conn.execute(f"SELECT item_id, tmdb_id FROM tmdb_index WHERE item_id IN ({ph})", [x["Id"] for x in found]).fetchall())
            for it in found:
                tid_m = tmap.get(it["Id"])
                if tid_m:
                    if not isinstance(it.get("ProviderIds"), dict):
                        it["ProviderIds"] = {}
                    it["ProviderIds"]["Tmdb"] = str(tid_m)
        attached = [_attach_user_data(uid, it) for it in found]
        return {"Items": attached, "TotalRecordCount": len(attached)}

    any_prov = request.query_params.get("AnyProviderIdEquals", "")
    if any_prov:
        wanted_tmdb = [p.split(".", 1)[1] for p in any_prov.split(",") if p.lower().startswith("tmdb.")]
        if wanted_tmdb:
            placeholders = ",".join("?" for _ in wanted_tmdb)
            with db.get_conn() as conn:
                moonbase._ensure_tmdb_index(conn)
                rows = conn.execute(
                    f"SELECT i.data_json FROM items i JOIN tmdb_index t ON i.id=t.item_id WHERE t.user_id=? AND t.tmdb_id IN ({placeholders}) GROUP BY i.id",
                    [uid, *wanted_tmdb]
                ).fetchall()
            matched_items = [core.json.loads(r[0]) for r in rows]
            return {"Items": matched_items, "TotalRecordCount": len(matched_items)}

    if ParentId == core.MOVIES_VIEW_ID and Recursive.lower() != "true" and not Filters and "PremiereDate" not in SortBy and (not IncludeItemTypes or "Folder" in IncludeItemTypes or "Movie" not in IncludeItemTypes):
        await _FETCH_VOD_FN(session)
        cats = _VOD_CACHE.get(session["username"], {}).get("cats", [])
        folders = [{
            "Name": c.get("category_name", "Category"),
            "ServerId": core.SERVER_ID,
            "Id": f"vodcat_{c.get('category_id')}",
            "Type": "Folder",
            "IsFolder": True,
            "ChildCount": 1
        } for c in cats]
        if SortBy:
            folders.sort(key=lambda x: x["Name"].lower(), reverse=(SortOrder == "Descending"))
        return {"Items": folders, "TotalRecordCount": len(folders)}

    if ParentId == core.SERIES_VIEW_ID and Recursive.lower() != "true" and not Filters and "PremiereDate" not in SortBy and (not IncludeItemTypes or "Folder" in IncludeItemTypes or "Series" not in IncludeItemTypes):
        await _FETCH_SERIES_FN(session)
        cats = _SERIES_CACHE.get(session["username"], {}).get("cats", [])
        folders = [{
            "Name": c.get("category_name", "Category"),
            "ServerId": core.SERVER_ID,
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
        req_genres = (request.query_params.get("Genres") or request.query_params.get("genres") or "").strip()
        req_gids = (request.query_params.get("GenreIds") or request.query_params.get("genreIds") or "").strip()
        wanted_genres = set()
        if req_genres:
            for g in req_genres.split(","):
                if g.strip(): wanted_genres.add(g.strip().lower())
        if (req_gids or ParentId.startswith("genre_")) and _BUILD_GENRE_CATALOG_FN:
            _, by_id, by_name = _BUILD_GENRE_CATALOG_FN()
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
            u_pb = core.get_pb_mem().get(uid, {})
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
                nn_d = core.norm_title_str(it_d.get("Name", ""))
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
            u_pb = core.get_pb_mem().get(uid, {})
            res_p.sort(key=lambda x: (str(u_pb.get(x.get("Id", ""), {}).get("LastPlayedDate") or ""), x.get("Id", "")), reverse=rev)
        return res_p

    if ParentId.startswith("vodcat_"):
        target_cid = ParentId.replace("vodcat_", "")
        movies, _ = await _FETCH_VOD_FN(session)
        cat_movies = _apply_filters_and_sort([m for m in movies if m.get("_CategoryId") == target_cid], apply_dedupe=False)
        page = cat_movies[StartIndex:StartIndex + Limit]
        return {"Items": [_attach_user_data(uid, x) for x in page], "TotalRecordCount": len(cat_movies)}

    if ParentId.startswith("sercat_"):
        target_cid = ParentId.replace("sercat_", "")
        series, _ = await _FETCH_SERIES_FN(session)
        cat_series = _apply_filters_and_sort([s for s in series if s.get("_CategoryId") == target_cid], apply_dedupe=True)
        page = cat_series[StartIndex:StartIndex + Limit]
        return {"Items": [_attach_user_data(uid, x) for x in page], "TotalRecordCount": len(cat_series)}

    if ParentId.startswith("series_"):
        sid_num = ParentId.replace("series_", "")
        seasons, _, _ = await _FETCH_SERIES_DETAIL_FN(session, sid_num)
        return {"Items": [_attach_user_data(uid, s) for s in seasons], "TotalRecordCount": len(seasons)}

    if ParentId.startswith("season_"):
        parts = ParentId.split("_")
        if len(parts) >= 3:
            _, episodes, _ = await _FETCH_SERIES_DETAIL_FN(session, parts[1])
            season_eps = [_attach_user_data(uid, ep) for ep in episodes if ep["SeasonId"] == ParentId]
            return {"Items": season_eps, "TotalRecordCount": len(season_eps)}

    raw_pool = []
    if SearchTerm and SearchTerm.strip():
        q_clean = SearchTerm.strip()
        if len(q_clean) < 2:
            return {"Items": [], "TotalRecordCount": 0}
        ftype = ""
        if "Movie" in IncludeItemTypes or ParentId == core.MOVIES_VIEW_ID:
            ftype = "Movie"
        elif "Series" in IncludeItemTypes or ParentId == core.SERIES_VIEW_ID:
            ftype = "Series"
        elif "TvChannel" in IncludeItemTypes or ParentId == core.LIVETV_VIEW_ID:
            ftype = "TvChannel"
        hits = await asyncio.to_thread(db.search_fts, uid, q_clean, ftype, min(Limit * 3, 250))
        if not ftype and "Episode" not in IncludeItemTypes:
            hits = [h for h in hits if h.get("Type") in ("Series", "Movie", "TvChannel")] + [h for h in hits if h.get("Type") == "Episode"]
        hits = _apply_filters_and_sort(hits, apply_dedupe=True)[:Limit]
        return {"Items": [_attach_user_data(uid, x) for x in hits], "TotalRecordCount": len(hits)}

    elif (
        ParentId == siriusxm.MUSIC_VIEW_ID
        or ParentId.startswith(("sxmalb_", "sxmart_"))
        or (request.query_params.get("AlbumIds") or request.query_params.get("albumIds") or "").startswith("sxmalb_")
        or (request.query_params.get("ArtistIds") or request.query_params.get("artistIds") or "").startswith("sxmart_")
        or any(t in IncludeItemTypes for t in ("Audio", "MusicAlbum", "MusicArtist"))
    ):
        chans, _, _ = await _FETCH_CHANNELS_FN(session)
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
            built = [siriusxm.channel_to_album(c, core.SERVER_ID, np_map.get(c["Id"])) for c in sxm_chans]
        elif inc_set == {"MusicArtist"} and not alb_filter and not art_filter:
            built = siriusxm.channels_to_artists(sxm_chans, core.SERVER_ID, np_map)
        else:
            built = [siriusxm.channel_to_audio(c, core.SERVER_ID, np_map.get(c["Id"])) for c in sxm_chans]
            if art_filter.startswith("sxmart_"):
                built = [x for x in built if any(a.get("Id") == art_filter for a in (x.get("ArtistItems") or []))]
        sxm_items = _apply_filters_and_sort(built)
        page = sxm_items[StartIndex:StartIndex + Limit]
        return {"Items": [_attach_user_data(uid, x) for x in page], "TotalRecordCount": len(sxm_items)}

    elif "BoxSet" in IncludeItemTypes and not ParentId:
        if moonbase.get_tmdb_key():
            asyncio.create_task(_ensure_top1000_type_cache(uid, "Movie"))
            asyncio.create_task(_ensure_top1000_type_cache(uid, "Series"))
            m_ids = ((_CURATED_400_MEM.get(f"{uid}:Movie") or {}).get("ids") or [])
            s_ids = ((_CURATED_400_MEM.get(f"{uid}:Series") or {}).get("ids") or [])
            cols = [
                {
                    "Name": "Top TMDB Movies",
                    "ServerId": core.SERVER_ID,
                    "Id": "col_tmdb_top1000_movies",
                    "Type": "BoxSet",
                    "IsFolder": True,
                    "Overview": "Top 1,000 movies on TMDB with 400+ reviews matched to your library.",
                    "ChildCount": len(m_ids) or 1000,
                    **({"ImageTags": {"Primary": "poster"}, "_FirstItemId": m_ids[0]} if m_ids else {})
                },
                {
                    "Name": "Top TMDB Shows",
                    "ServerId": core.SERVER_ID,
                    "Id": "col_tmdb_top1000_shows",
                    "Type": "BoxSet",
                    "IsFolder": True,
                    "Overview": "Top 1,000 TV shows on TMDB with 400+ reviews matched to your library.",
                    "ChildCount": len(s_ids) or 1000,
                    **({"ImageTags": {"Primary": "poster"}, "_FirstItemId": s_ids[0]} if s_ids else {})
                }
            ]
            return {"Items": [_attach_user_data(uid, c) for c in cols], "TotalRecordCount": len(cols)}
        return {"Items": [], "TotalRecordCount": 0}

    elif ParentId in ("col_tmdb_top1000_movies", "col_tmdb_top1000_shows", core.TOP_MOVIES_VIEW_ID, core.TOP_SERIES_VIEW_ID):
        mtype_c = "Movie" if ParentId in ("col_tmdb_top1000_movies", core.TOP_MOVIES_VIEW_ID) else "Series"
        top_items = await _get_top1000_type_items(session, uid, mtype_c)
        top_items = _apply_filters_and_sort(top_items, apply_dedupe=False)
        page = top_items[StartIndex:StartIndex + Limit]
        return {"Items": [_attach_user_data(uid, x) for x in page], "TotalRecordCount": len(top_items)}

    elif any(t in (IncludeItemTypes or "").split(",") for t in ("Movie", "Series")) or ParentId in (core.MOVIES_VIEW_ID, core.SERIES_VIEW_ID):
        inc_types = {t.strip() for t in (IncludeItemTypes or "").split(",") if t.strip()}
        if ParentId == core.MOVIES_VIEW_ID:
            want_movies = True
            want_series = False
        elif ParentId == core.SERIES_VIEW_ID:
            want_movies = False
            want_series = True
        else:
            want_movies = not inc_types or "Movie" in inc_types
            want_series = not inc_types or "Series" in inc_types
        raw_pool = []
        if want_movies:
            m_items, _ = await _FETCH_VOD_FN(session)
            raw_pool.extend(m_items)
        if want_series:
            s_items, _ = await _FETCH_SERIES_FN(session)
            raw_pool.extend(s_items)

    elif "TvChannel" in IncludeItemTypes or ParentId == core.LIVETV_VIEW_ID:
        items, _, _ = await _FETCH_CHANNELS_FN(session)
        if SearchTerm:
            q = SearchTerm.strip().lower()
            items = [c for c in items if q in c.get("Name", "").lower()]
        return {"Items": items[StartIndex:StartIndex + Limit], "TotalRecordCount": len(items)}

    elif "Episode" in IncludeItemTypes and "IsPlayed" in Filters:
        p_eps = db.get_played_episodes(uid, limit=max(Limit, 100))
        return {"Items": p_eps[:Limit], "TotalRecordCount": len(p_eps)}

    elif "IsFavorite" in (Filters or "") or IsFavorite.lower() == "true":
        u_pb = core.get_pb_mem().get(uid, {})
        fav_ids = [iid for iid, st_f in u_pb.items() if isinstance(st_f, dict) and st_f.get("IsFavorite")]
        raw_pool = []
        for iid in fav_ids:
            it_f = db.get_item_by_id(uid, iid)
            if not it_f:
                it_f = _find_item_any_cache(uid, iid)
            if not it_f and iid.startswith(("sxm_", "sxmalb_")):
                try:
                    sid = iid.split("~", 1)[0].split("_", 1)[1]
                    chans, _, _ = await _FETCH_CHANNELS_FN(session)
                    ch = next((c for c in chans if c.get("Id") == f"live_{sid}"), None)
                    if ch:
                        np = await siriusxm.get_now_playing(ch.get("Name") or "", ch.get("ChannelNumber") or "")
                        it_f = siriusxm.channel_to_album(ch, core.SERVER_ID, np) if iid.startswith("sxmalb_") else siriusxm.channel_to_audio(ch, core.SERVER_ID, np)
                        it_f["Id"] = iid
                        it_f = _attach_user_data(uid, it_f)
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
    p_cache = getattr(_APP_REF.state, "lib_pool_cache", None) if _APP_REF else None
    if _APP_REF and not isinstance(p_cache, dict):
        p_cache = {}
        _APP_REF.state.lib_pool_cache = p_cache

    c_hit = p_cache.get(p_key) if p_cache is not None else None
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
        if p_cache is not None:
            p_cache[p_key] = {"ts": time.time(), "pool": raw_pool}

    total = len(raw_pool)
    page = raw_pool[StartIndex:StartIndex + Limit]
    req_fields = request.query_params.get("Fields") or ""
    slim_items = []
    for x in page:
        it_u = _attach_user_data(uid, x)
        if "Overview" not in req_fields:
            it_u.pop("Overview", None)
        if "People" not in req_fields:
            it_u.pop("People", None)
        slim_items.append(it_u)

    return {"Items": slim_items, "TotalRecordCount": total}


# ---------------------------------------------------------
# SINGLE ITEM DETAIL
# ---------------------------------------------------------
@router.get("/Users/{user_id}/Items/{item_id}")
@router.get("/Items/{item_id}")
async def get_single_item(request: Request, item_id: str, user_id: str = ""):
    session = core.get_session(request)
    uid = session["user_id"]

    if item_id.startswith("tmdb_") or (item_id.isdigit() and len(item_id) >= 4):
        clean_tid = re.sub(r"^tmdb_(?:movie_|tv_)?", "", item_id)
        local_match, _ = await moonbase.match_tmdb_to_library(uid, clean_tid, "movie")
        if not local_match:
            local_match, _ = await moonbase.match_tmdb_to_library(uid, clean_tid, "tv")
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

    if item_id == core.LIVETV_VIEW_ID:
        return {"Name": "Live TV", "ServerId": core.SERVER_ID, "Id": core.LIVETV_VIEW_ID, "Type": "CollectionFolder", "CollectionType": "livetv", "IsFolder": True}
    if item_id == core.MOVIES_VIEW_ID:
        return {"Name": "Movies", "ServerId": core.SERVER_ID, "Id": core.MOVIES_VIEW_ID, "Type": "CollectionFolder", "CollectionType": "movies", "IsFolder": True}
    if item_id == core.SERIES_VIEW_ID:
        return {"Name": "Shows", "ServerId": core.SERVER_ID, "Id": core.SERIES_VIEW_ID, "Type": "CollectionFolder", "CollectionType": "tvshows", "IsFolder": True}
    if item_id in ("col_tmdb_top1000_movies", "col_tmdb_top1000_shows", core.TOP_MOVIES_VIEW_ID, core.TOP_SERIES_VIEW_ID):
        is_m = item_id in ("col_tmdb_top1000_movies", core.TOP_MOVIES_VIEW_ID)
        is_view = item_id in (core.TOP_MOVIES_VIEW_ID, core.TOP_SERIES_VIEW_ID)
        return {
            "Name": "Top TMDB Movies" if is_m else "Top TMDB Shows",
            "ServerId": core.SERVER_ID,
            "Id": item_id,
            "Type": "CollectionFolder" if is_view else "BoxSet",
            **({"CollectionType": "movies" if is_m else "tvshows"} if is_view else {}),
            "IsFolder": True,
            "Overview": f"Top 1,000 {'movies' if is_m else 'TV shows'} on TMDB with 400+ reviews matched to your library."
        }
    if item_id == siriusxm.MUSIC_VIEW_ID:
        return {"Name": "SiriusXM", "ServerId": core.SERVER_ID, "Id": siriusxm.MUSIC_VIEW_ID, "Type": "CollectionFolder", "CollectionType": "music", "IsFolder": True}
    if item_id.startswith(("sxm_", "sxmalb_")):
        base_id = item_id.split("~", 1)[0]
        sid = base_id.split("_", 1)[1]
        chans, _, _ = await _FETCH_CHANNELS_FN(session)
        ch = next((c for c in chans if c.get("Id") == f"live_{sid}"), None)
        if ch:
            np = await siriusxm.get_now_playing(ch.get("Name") or "", ch.get("ChannelNumber") or "")
            obj = siriusxm.channel_to_album(ch, core.SERVER_ID, np) if item_id.startswith("sxmalb_") else siriusxm.channel_to_audio(ch, core.SERVER_ID, np)
            obj["Id"] = item_id
            res_obj = _attach_user_data(uid, obj)
            if "~" in item_id:
                res_obj["UserData"] = core.get_user_item_state(uid, base_id)
            return res_obj

    if item_id.startswith("vodcat_"):
        cid = item_id.replace("vodcat_", "")
        await _FETCH_VOD_FN(session)
        cats = _VOD_CACHE.get(session["username"], {}).get("cats", [])
        cname = next((c.get("category_name") for c in cats if str(c.get("category_id")) == cid), "Movies")
        return {"Name": cname, "ServerId": core.SERVER_ID, "Id": item_id, "Type": "Folder", "IsFolder": True}

    if item_id.startswith("sercat_"):
        cid = item_id.replace("sercat_", "")
        await _FETCH_SERIES_FN(session)
        cats = _SERIES_CACHE.get(session["username"], {}).get("cats", [])
        cname = next((c.get("category_name") for c in cats if str(c.get("category_id")) == cid), "Shows")
        return {"Name": cname, "ServerId": core.SERVER_ID, "Id": item_id, "Type": "Folder", "IsFolder": True}

    if item_id.startswith("vod_"):
        _, vod_by_id = await _FETCH_VOD_FN(session)
        if item_id in vod_by_id:
            raw_v = vod_by_id[item_id]
            await _enrich_item_full_tmdb(uid, raw_v, "movie")
            it = _attach_user_data(uid, raw_v)
            ms = await build_media_sources(request, session, item_id)
            it["MediaSources"] = ms
            it["MediaStreams"] = ms[0].get("MediaStreams", [])
            it["HasSubtitles"] = True
            return it

    if item_id.startswith("series_"):
        _, series_by_id = await _FETCH_SERIES_FN(session)
        if item_id in series_by_id:
            raw_s = series_by_id[item_id]
            await _enrich_item_full_tmdb(uid, raw_s, "tv")
            return _attach_user_data(uid, raw_s)

    if item_id.startswith("season_") or item_id.startswith("ep_"):
        for cached in _SERIES_INFO_CACHE.values():
            if item_id in cached["by_id"]:
                it = _attach_user_data(uid, cached["by_id"][item_id])
                if item_id.startswith("ep_"):
                    ms = await build_media_sources(request, session, item_id)
                    it["MediaSources"] = ms
                    it["MediaStreams"] = ms[0].get("MediaStreams", [])
                    it["HasSubtitles"] = True
                    _attach_episode_chapters(session, uid, it)
                return it
        if item_id.startswith("season_"):
            parts = item_id.split("_")
            if len(parts) >= 2 and parts[1]:
                try:
                    _, _, by_id_s = await _FETCH_SERIES_DETAIL_FN(session, parts[1])
                    if item_id in by_id_s:
                        return _attach_user_data(uid, by_id_s[item_id])
                except Exception:
                    pass
        with db.get_conn() as conn:
            row = conn.execute("SELECT data_json FROM items WHERE user_id=? AND id=?", (uid, item_id)).fetchone()
        if row:
            saved_it = core.json.loads(row["data_json"])
            sid = saved_it.get("SeriesId", "")
            if sid.startswith("series_"):
                try:
                    await _FETCH_SERIES_DETAIL_FN(session, sid.replace("series_", ""))
                    for cached in _SERIES_INFO_CACHE.values():
                        if item_id in cached["by_id"]:
                            it_c = _attach_user_data(uid, cached["by_id"][item_id])
                            return _attach_episode_chapters(session, uid, it_c) if item_id.startswith("ep_") else it_c
                except Exception:
                    pass
            it = _attach_user_data(uid, saved_it)
            if item_id.startswith("ep_"):
                ms = await build_media_sources(request, session, item_id)
                it["MediaSources"] = ms
                if ms:
                    it["MediaStreams"] = next(iter(ms)).get("MediaStreams", [])
                it["HasSubtitles"] = True
                _attach_episode_chapters(session, uid, it)
                if it.get("SeriesId"):
                    it["ParentBackdropItemId"] = it["SeriesId"]
                    if not it.get("ParentBackdropImageTags"):
                        it["ParentBackdropImageTags"] = [f"bd_{it['SeriesId']}"]
            return it

    channels, _, prog_by_id = await _FETCH_CHANNELS_FN(session)
    if item_id in prog_by_id:
        tmap = await dvr.get_active_timer_maps(session["user_id"])
        return dvr.annotate_program_timer(prog_by_id[item_id], tmap)
    for c in channels:
        if c["Id"] == item_id:
            return c

    return {
        "Name": "Item",
        "ServerId": core.SERVER_ID,
        "Id": item_id,
        "Type": "Video",
        "MediaType": "Video"
    }


# ---------------------------------------------------------
# MEDIA SOURCES & PLAYBACK STREAM RESOLUTION
# ---------------------------------------------------------
async def build_media_sources(request: Request, session: dict, item_id: str):
    token_q = core.extract_token(request) or ""
    dispatcharr_url = _DISPATCHARR_URL or core.get_dispatcharr_url()

    async def _probe_embedded_subs(url_val: str, item_id_val: str):
        cache = getattr(_APP_REF.state, "embed_sub_cache", None) if _APP_REF else None
        if _APP_REF and cache is None:
            cache = {}
            _APP_REF.state.embed_sub_cache = cache
        if cache is not None and item_id_val in cache:
            return cache.get(item_id_val)
        found = []
        hdr = b""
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
            vcache = getattr(_APP_REF.state, "vid_meta_cache", None) if _APP_REF else None
            if _APP_REF and vcache is None:
                vcache = {}
                _APP_REF.state.vid_meta_cache = vcache
            ac_name = "aac"
            for sig_a, a_lbl in [(b"A_EAC3", "eac3"), (b"ec-3", "eac3"), (b"A_AC3", "ac3"), (b"ac-3", "ac3"), (b"A_DTS", "dts"), (b"A_TRUEHD", "truehd")]:
                if sig_a in hdr:
                    ac_name = a_lbl
                    break
            if vcache is not None:
                vcache[item_id_val] = v_tags
            acache = getattr(_APP_REF.state, "aud_meta_cache", None) if _APP_REF else None
            if _APP_REF and acache is None:
                acache = {}
                _APP_REF.state.aud_meta_cache = acache
            if acache is not None:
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
        if hdr and cache is not None:
            cache[item_id_val] = found
        return found

    async def _streams_with_subs(item_id_val: str, url_val: str = "", saved_sub_idx: int = -1):
        det_ac = getattr(_APP_REF.state, "aud_meta_cache", {}).get(item_id_val, "aac") if _APP_REF else "aac"
        base = [
            {"Type": "Video", "Codec": "h264", "Index": 0},
            {"Type": "Audio", "Codec": det_ac, "Index": 1}
        ]
        if url_val and "/playbackinfo" in request.url.path.lower():
            base.extend(await _probe_embedded_subs(url_val, item_id_val))
        ext_subs_dict = getattr(_APP_REF.state, "ext_subs", {}) if _APP_REF else {}
        for es in ext_subs_dict.get(item_id_val, []):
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
        v_list_chk = getattr(_APP_REF.state, "vid_meta_cache", {}).get(item_id, []) if _APP_REF else []
        has_legacy_vid = any(x in ("MPEG2", "VC1", "MPEG4") for x in v_list_chk)
        return is_mob_or_web and has_legacy_vid

    if item_id.startswith("vod_"):
        vid = item_id.replace("vod_", "")
        _, vod_by_id = await _FETCH_VOD_FN(session)
        ext = vod_by_id.get(item_id, {}).get("_ContainerExt", "mp4")
        direct_url = f"{dispatcharr_url}/movie/{session['username']}/{session['password']}/{vid}.{ext}"
        proxy_path = f"/proxy/vod/{vid}.{ext}?api_key={token_q}"
        u_st_vod = core.get_user_item_state(session.get("user_id", ""), item_id)
        is_res_vod = (int(u_st_vod.get("PlaybackPositionTicks") or 0) > 0 and not u_st_vod.get("Played"))
        target_sub_vod = int(u_st_vod.get("SubtitleStreamIndex", -1)) if is_res_vod else -1
        m_streams, def_sub = await _streams_with_subs(item_id, direct_url, target_sub_vod)
        ac_det = getattr(_APP_REF.state, "aud_meta_cache", {}).get(item_id, "aac") if _APP_REF else "aac"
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
        for cached in _SERIES_INFO_CACHE.values():
            if item_id in cached["by_id"]:
                ep_meta = cached["by_id"][item_id]
                break
        alts = ep_meta.get("_AltSources") or [{"id": item_id, "eid": item_id.replace("ep_", ""), "ext": ep_meta.get("_ContainerExt", "mp4"), "label": "Default"}]
        sources = []
        for idx_a, alt in enumerate(alts):
            a_id = alt["id"]
            a_eid = alt["eid"]
            a_ext = alt.get("ext") or "mp4"
            direct_url = f"{dispatcharr_url}/series/{session['username']}/{session['password']}/{a_eid}.{a_ext}"
            proxy_path = f"/proxy/series/{a_eid}.{a_ext}?api_key={token_q}"
            if idx_a == 0:
                print(f"[PLAYBACK EPISODE] item={a_id} -> Direct={direct_url}")
            u_st_ep = core.get_user_item_state(session.get("user_id", ""), a_id)
            is_res_ep = (int(u_st_ep.get("PlaybackPositionTicks") or 0) > 0 and not u_st_ep.get("Played"))
            target_sub_ep = int(u_st_ep.get("SubtitleStreamIndex", -1)) if is_res_ep else -1
            subs_info = await _streams_with_subs(a_id, direct_url, target_sub_ep)
            v_tags = getattr(_APP_REF.state, "vid_meta_cache", {}).get(a_id) or [] if _APP_REF else []
            src_name = alt.get("label") or f"Version {idx_a + 1}"
            if v_tags:
                extra_t = [t for t in v_tags if t not in src_name.upper()]
                if extra_t:
                    if src_name.endswith("]"):
                        src_name = src_name[:-1] + " • " + " • ".join(extra_t) + "]"
                    else:
                        src_name = f"{src_name} [{' • '.join(extra_t)}]"
            ac_det_ep = getattr(_APP_REF.state, "aud_meta_cache", {}).get(a_id, "aac") if _APP_REF else "aac"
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
    is_sxm_live = any(c.get("Id") == item_id and siriusxm.is_sxm_channel(c) for c in (_CHANNEL_CACHE.get(session.get("username", "")) or {}).get("items", []))
    direct_ts_url = f"{dispatcharr_url}/live/{session['username']}/{session['password']}/{stream_id}.ts"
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


# ---------------------------------------------------------
# PLAYBACK INFO
# ---------------------------------------------------------
@router.post("/Items/{item_id}/PlaybackInfo")
@router.get("/Items/{item_id}/PlaybackInfo")
async def get_playback_info(request: Request, item_id: str):
    session = core.get_session(request)
    if item_id.startswith("ep_") and item_id not in _CREDITS_MEM and item_id not in _CREDITS_SCANNING and _DETECT_CREDITS_FN:
        asyncio.create_task(_DETECT_CREDITS_FN(session, item_id))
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
    pub_base = core.get_public_base(request) if is_ext else ""
    for idx, src in enumerate(sources):
        src.setdefault("Name", f"Source {idx + 1}")
        src.setdefault("Id", item_id)
        src.setdefault("Protocol", "Http")
        src.setdefault("Type", "Default")
        src.setdefault("SupportsDirectPlay", True)
        src.setdefault("SupportsDirectStream", True)
        src.setdefault("SupportsTranscoding", False)
        if (is_ext or item_id.startswith(("vod_", "ep_"))) and src.get("DirectStreamUrl"):
            dsu = src["DirectStreamUrl"]
            base_use = pub_base if is_ext else core.get_public_base(request)
            full_dsu = f"{base_use}{dsu}" if dsu.startswith("/") else dsu
            src["Path"] = full_dsu
            src["DirectStreamUrl"] = full_dsu
    return {
        "MediaSources": sources,
        "PlaySessionId": uuid.uuid4().hex
    }


# ---------------------------------------------------------
# SUBTITLE STREAM EXTRACTION
# ---------------------------------------------------------
@router.get("/Videos/{item_id}/{media_source_id}/Subtitles/{sub_index}/{start_ticks}/Stream.{fmt}")
@router.get("/Videos/{item_id}/{media_source_id}/Subtitles/{sub_index}/Stream.{fmt}")
async def stream_subtitle(request: Request, item_id: str, media_source_id: str, sub_index: int, fmt: str = "vtt", start_ticks: int = 0):
    session = core.get_session(request)
    os.makedirs("/tmp/moonfin_subs", exist_ok=True)
    out_fmt = "webvtt" if fmt.lower() in ("vtt", "webvtt") else "srt"
    mime = "text/vtt; charset=utf-8" if out_fmt == "webvtt" else "application/x-subrip; charset=utf-8"

    ext_file = f"/tmp/moonfin_subs/{item_id}_ext_{sub_index}.{fmt.lower()}"
    if os.path.exists(ext_file):
        return Response(content=open(ext_file, "rb").read(), media_type=mime)

    cache_file = f"/tmp/moonfin_subs/{item_id}_{sub_index}.{fmt.lower()}"
    dispatcharr_url = _DISPATCHARR_URL or core.get_dispatcharr_url()
    if not os.path.exists(cache_file) or os.path.getsize(cache_file) == 0:
        if item_id.startswith("vod_"):
            vid = item_id.replace("vod_", "")
            _, vod_by_id = await _FETCH_VOD_FN(session)
            ext = vod_by_id.get(item_id, {}).get("_ContainerExt", "mp4")
            src_url = f"{dispatcharr_url}/movie/{session['username']}/{session['password']}/{vid}.{ext}"
        elif item_id.startswith("ep_"):
            eid = item_id.replace("ep_", "")
            ext = "mp4"
            for cached in _SERIES_INFO_CACHE.values():
                if item_id in cached["by_id"]:
                    ext = cached["by_id"][item_id].get("_ContainerExt", "mp4")
                    break
            src_url = f"{dispatcharr_url}/series/{session['username']}/{session['password']}/{eid}.{ext}"
        else:
            raise HTTPException(status_code=404, detail="Subtitle source not found")

        try:
            proc = await asyncio.create_subprocess_exec(
                "ffmpeg", "-y", "-v", "quiet", "-i", src_url,
                "-map", f"0:{sub_index}", "-f", out_fmt, cache_file,
                stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL
            )
            await asyncio.wait_for(proc.communicate(), timeout=25.0)
        except Exception:
            pass

    if os.path.exists(cache_file):
        return Response(content=open(cache_file, "rb").read(), media_type=mime)
    return Response(content="WEBVTT\n\n", media_type="text/vtt; charset=utf-8")

# ---------------------------------------------------------
# SHOWS SEASONS & EPISODES
# ---------------------------------------------------------
@router.get("/Shows/{series_id}/Seasons")
async def get_series_seasons(request: Request, series_id: str):
    session = core.get_session(request)
    sid_num = series_id.replace("series_", "")
    seasons, _, _ = await _FETCH_SERIES_DETAIL_FN(session, sid_num)
    uid = session["user_id"]
    return {"Items": [_attach_user_data(uid, s) for s in seasons], "TotalRecordCount": len(seasons)}


@router.get("/Shows/{series_id}/Episodes")
async def get_series_episodes(
    request: Request,
    series_id: str,
    SeasonId: str = Query(default=""),
    Season: int = Query(default=None)
):
    session = core.get_session(request)
    sid_num = _from_jf_uuid(series_id).replace("series_", "")
    _, episodes, _ = await _FETCH_SERIES_DETAIL_FN(session, sid_num)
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
        filtered.append(_attach_user_data(uid, ep))
    return {"Items": filtered, "TotalRecordCount": len(filtered)}


# ---------------------------------------------------------
# GENRES CATALOG
# ---------------------------------------------------------
_GENRE_CACHE = {}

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
            d = core.json.loads(raw)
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
            gnf = "Genre Not Found"
            counts[gnf] = counts.get(gnf, 0) + 1
            if gnf not in sample_art and primary_tag and item_id:
                sample_art[gnf] = (item_id, primary_tag)

    genres_list = []
    by_id = {}
    by_name = {}

    sorted_names = sorted([g for g in counts.keys() if g != "Genre Not Found"])
    if "Genre Not Found" in counts:
        sorted_names.append("Genre Not Found")

    import hashlib
    for g_name in sorted_names:
        gid = "genre_" + hashlib.md5(g_name.lower().encode()).hexdigest()[:10]
        dto = {
            "Name": g_name,
            "ServerId": core.SERVER_ID,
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


@router.get("/Genres")
@router.get("/Users/{user_id}/Genres")
async def get_genres(
    request: Request,
    user_id: str = "",
    StartIndex: int = Query(default=0),
    Limit: int = Query(default=100),
    SearchTerm: str = Query(default=""),
    IncludeItemTypes: str = Query(default=None),
    parentId: str = Query(default=None)
):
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


@router.get("/Genres/{name_or_id}")
@router.get("/Users/{user_id}/Genres/{name_or_id}")
async def get_single_genre(request: Request, name_or_id: str, user_id: str = ""):
    _, by_id, by_name = _build_genre_catalog()
    if name_or_id in by_id:
        return by_id[name_or_id]
    nl = name_or_id.lower()
    if nl in by_name:
        return by_name[nl]
    import hashlib
    return {
        "Name": name_or_id,
        "ServerId": core.SERVER_ID,
        "Id": "genre_" + hashlib.md5(nl.encode()).hexdigest()[:10],
        "Type": "Genre",
        "IsFolder": True
    }
