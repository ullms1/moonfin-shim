"""
routers/subtitles.py - Subtitle Search/Download Agents, TMDB Remote Identification,
                       Metadata Editor & Remote Images
"""

import os
import re
import json
import uuid
import gzip
import hashlib
import urllib.parse
from fastapi import APIRouter, Request, Response, HTTPException, Query
import httpx
import admin_ui
import db
import dvr
import core
from routers import moonbase

router = APIRouter(tags=["Subtitles & Media Metadata"])

# Extensible hooks from shim.py
_APP_REF = None
_FETCH_VOD_FN = None
_FETCH_SERIES_FN = None
_FETCH_SERIES_DETAIL_LOCKED_FN = None
_ENRICH_ITEM_FULL_TMDB_FN = None
_VOD_CACHE = {}
_SERIES_CACHE = {}
_SERIES_INFO_CACHE = {}
_IMG_CACHE_DIR = "/data/img_cache"


def init_subtitles_hooks(
    app=None,
    fetch_vod_fn=None,
    fetch_series_fn=None,
    fetch_series_detail_locked_fn=None,
    enrich_item_full_tmdb_fn=None,
    vod_cache=None,
    series_cache=None,
    series_info_cache=None,
    img_cache_dir="/data/img_cache"
):
    global _APP_REF, _FETCH_VOD_FN, _FETCH_SERIES_FN, _FETCH_SERIES_DETAIL_LOCKED_FN
    global _ENRICH_ITEM_FULL_TMDB_FN, _VOD_CACHE, _SERIES_CACHE, _SERIES_INFO_CACHE, _IMG_CACHE_DIR

    if app:
        _APP_REF = app
    if fetch_vod_fn:
        _FETCH_VOD_FN = fetch_vod_fn
    if fetch_series_fn:
        _FETCH_SERIES_FN = fetch_series_fn
    if fetch_series_detail_locked_fn:
        _FETCH_SERIES_DETAIL_LOCKED_FN = fetch_series_detail_locked_fn
    if enrich_item_full_tmdb_fn:
        _ENRICH_ITEM_FULL_TMDB_FN = enrich_item_full_tmdb_fn
    if vod_cache is not None:
        _VOD_CACHE = vod_cache
    if series_cache is not None:
        _SERIES_CACHE = series_cache
    if series_info_cache is not None:
        _SERIES_INFO_CACHE = series_info_cache
    if img_cache_dir:
        _IMG_CACHE_DIR = img_cache_dir


def _find_item_any_cache(uid: str, item_id: str):
    for cache_dict in (_VOD_CACHE, _SERIES_CACHE):
        for u_entry in cache_dict.values():
            if item_id in (u_entry.get("by_id") or {}):
                return u_entry["by_id"][item_id]
    return db.get_item_by_id(uid, item_id)


def _save_item_everywhere(uid: str, item_obj: dict):
    iid = item_obj.get("Id", "")
    for cache_dict in (_VOD_CACHE, _SERIES_CACHE):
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
            moonbase._ensure_tmdb_index(conn)
            conn.execute("INSERT OR REPLACE INTO tmdb_index (user_id, tmdb_id, item_id) VALUES (?, ?, ?)", (uid, tid, iid))
            conn.commit()
    safe_name = re.sub(r"[^a-zA-Z0-9_.-]", "_", iid)
    for ext_f in (".bin", ".ct"):
        fp = os.path.join(_IMG_CACHE_DIR, safe_name + ext_f)
        if os.path.exists(fp):
            try:
                os.remove(fp)
            except Exception:
                pass


# ---------------------------------------------------------
# SUBTITLE SEARCH & DOWNLOAD
# ---------------------------------------------------------
@router.get("/Items/{item_id}/RemoteSearch/Subtitles/{language}")
async def remote_search_subtitles(request: Request, item_id: str, language: str = "eng"):
    session = core.get_session(request)
    tmdb_id, imdb_id, season_num, ep_num, is_tv = "", "", None, None, False
    if item_id.startswith("vod_"):
        _, vod_by_id = await _FETCH_VOD_FN(session)
        pids = (vod_by_id.get(item_id) or {}).get("ProviderIds") or {}
        tmdb_id, imdb_id = str(pids.get("Tmdb") or ""), str(pids.get("Imdb") or "")
    elif item_id.startswith("ep_"):
        is_tv = True
        ep_it = None
        for cached in _SERIES_INFO_CACHE.values():
            if item_id in cached["by_id"]:
                ep_it = cached["by_id"][item_id]
                break
        if not ep_it:
            ep_it = db.get_item_by_id(session["user_id"], item_id)
        if ep_it:
            season_num, ep_num = ep_it.get("ParentIndexNumber"), ep_it.get("IndexNumber")
            _, ser_by_id = await _FETCH_SERIES_FN(session)
            pids = (ser_by_id.get(ep_it.get("SeriesId", "")) or {}).get("ProviderIds") or {}
            tmdb_id, imdb_id = str(pids.get("Tmdb") or ""), str(pids.get("Imdb") or "")
    if not tmdb_id and not imdb_id:
        return []
    iso2 = {"eng": "en", "spa": "es", "fre": "fr", "fra": "fr", "ger": "de", "deu": "de", "ita": "it", "por": "pt", "jpn": "ja", "kor": "ko"}.get(language.lower(), language.lower()[:2])
    hdrs = {"User-Agent": "Mozilla/5.0 MoonfinShim/1.0", "Accept": "application/json"}
    sub_store = getattr(_APP_REF.state, "remote_sub_urls", None) if _APP_REF else None
    if _APP_REF and sub_store is None:
        sub_store = {}
        _APP_REF.state.remote_sub_urls = sub_store
    results = []

    async with httpx.AsyncClient(timeout=10.0, headers=hdrs, follow_redirects=True) as client:
        show_title = ""
        if tmdb_id:
            try:
                kind = "tv" if is_tv else "movie"
                ej = await moonbase.tmdb_get(f"{kind}/{tmdb_id}", {"append_to_response": "external_ids"})
                if isinstance(ej, dict):
                    show_title = ej.get("name") or ej.get("title") or ""
                    if not imdb_id:
                        imdb_id = str((ej.get("external_ids") or {}).get("imdb_id") or ej.get("imdb_id") or "")
            except Exception as ex:
                print(f"[TMDB EXT WARN] {ex}")

        h_os_v1 = "https://" + "://opensubtitles.com" + "/api/v1/subtitles"
        h_strem = "https://" + "opensubtitles-v3.strem.io" + "/subtitles/"
        h_leg = "https://" + "rest.opensubtitles.org" + "/search/"

        # Agent 1: Official OpenSubtitles.com REST API v1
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
                        if sub_store is not None:
                            sub_store[tok] = {"os_file_id": fid, "os_key": os_key, "lang": language, "name": rel}
                        results.append({"Id": tok, "Name": f"[OpenSubtitles] {rel}", "Format": "srt", "Author": (attr.get("uploader") or {}).get("name") or "OpenSubtitles", "DownloadCount": int(attr.get("download_count") or 100), "CommunityRating": float(attr.get("ratings") or 5.0), "ProviderName": "OpenSubtitles", "ThreeLetterISOLanguageName": language})
            except Exception as ex:
                print(f"[OS API WARN] {ex}")

        # Agent 2: Stremio OpenSubtitles v3 Free Agent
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
                        if sub_store is not None:
                            sub_store[tok] = {"url": dl_url, "lang": language, "name": disp}
                        results.append({"Id": tok, "Name": f"[OS-Free] {disp}", "Format": "srt", "Author": "OpenSubtitles", "DownloadCount": 100, "CommunityRating": 5.0, "ProviderName": "OpenSubtitles", "ThreeLetterISOLanguageName": language})
            except Exception as ex:
                print(f"[STREMIO SUB WARN] {ex}")

        # Agent 3: OpenSubtitles Legacy Public REST Search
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
                        if sub_store is not None:
                            sub_store[tok] = {"url": dl_url, "lang": language, "name": rel, "gz": dl_url.endswith(".gz")}
                        results.append({"Id": tok, "Name": f"[OS-Public] {rel}", "Format": "srt", "Author": sub.get("UserNickName") or "OpenSubtitles", "DownloadCount": int(sub.get("SubDownloadsCnt") or 100), "CommunityRating": 5.0, "ProviderName": "OpenSubtitles", "ThreeLetterISOLanguageName": language})
            except Exception as ex:
                print(f"[OS LEGACY WARN] {ex}")

    print(f"[SUB SEARCH] item={item_id} lang={language} tmdb={tmdb_id} imdb={imdb_id} -> {len(results)} results")
    return results


@router.post("/Items/{item_id}/RemoteSearch/Subtitles/{subtitle_id}")
async def remote_download_subtitle(request: Request, item_id: str, subtitle_id: str):
    core.get_session(request)
    token_q = core.extract_token(request) or ""
    info = getattr(_APP_REF.state, "remote_sub_urls", {}).get(subtitle_id) if _APP_REF else None
    if not info:
        raise HTTPException(status_code=404, detail="Subtitle ID expired")
    os.makedirs("/tmp/moonfin_subs", exist_ok=True)
    ext_map = getattr(_APP_REF.state, "ext_subs", None) if _APP_REF else None
    if _APP_REF and ext_map is None:
        ext_map = {}
        _APP_REF.state.ext_subs = ext_map
    cur_list = ext_map.setdefault(item_id, []) if ext_map is not None else []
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
        raw_bytes = r.content
        if info.get("gz") or raw_bytes[:2] == b"\x1f\x8b":
            raw_bytes = gzip.decompress(raw_bytes)
        with open(raw_srt, "wb") as f_out:
            f_out.write(raw_bytes)
    with open(raw_srt, "rb") as f_in:
        srt_txt = f_in.read().decode("utf-8", "ignore").replace("\r\n", "\n").strip()
    if srt_txt.startswith("WEBVTT"):
        vtt_txt = srt_txt
    else:
        vtt_txt = "WEBVTT\n\n" + re.sub(r"(\d{2}:\d{2}:\d{2}),(\d{3})", r"\1.\2", srt_txt)
    with open(out_vtt, "w", encoding="utf-8") as f_vtt:
        f_vtt.write(vtt_txt)
    cur_list.append({
        "Type": "Subtitle",
        "Codec": "vtt",
        "Index": new_idx,
        "Language": info["lang"],
        "DisplayTitle": info["name"],
        "IsDefault": False,
        "IsForced": False,
        "IsExternal": True,
        "DeliveryMethod": "External",
        "DeliveryUrl": f"/Videos/{item_id}/{item_id}/Subtitles/{new_idx}/0/Stream.vtt?api_key={token_q}"
    })
    return Response(status_code=204)


# ---------------------------------------------------------
# TMDB REMOTE SEARCH IDENTIFICATION
# ---------------------------------------------------------
@router.post("/Items/RemoteSearch/{search_type}")
async def remote_search_identify(request: Request, search_type: str):
    core.get_session(request)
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
        det = await moonbase.tmdb_get(f"{mt}/{tmdb_direct}")
        if isinstance(det, dict) and det.get("id"):
            rel = str(det.get("first_air_date" if is_tv else "release_date") or "")
            yr = int(rel[:4]) if len(rel) >= 4 and rel[:4].isdigit() else None
            return [{
                "Name": det.get("name" if is_tv else "title") or name_q,
                "ProductionYear": yr,
                "PremiereDate": f"{rel}T00:00:00Z" if len(rel) == 10 else None,
                "Overview": det.get("overview") or "",
                "ImageUrl": f"{img_base}{det['poster_path']}" if det.get("poster_path") else None,
                "SearchProviderName": "TheMovieDb",
                "ProviderIds": {"Tmdb": str(det["id"])}
            }]
    clean_q = moonbase.clean_search_query(name_q) or name_q
    if not clean_q:
        return []
    qp = {"query": clean_q}
    if year_q:
        qp["first_air_date_year" if is_tv else "year"] = str(year_q)
    res = await moonbase.tmdb_get(f"search/{mt}", qp)
    hits = (res or {}).get("results") or []
    if not hits and year_q:
        res = await moonbase.tmdb_get(f"search/{mt}", {"query": clean_q})
        hits = (res or {}).get("results") or []
    for h in hits[:15]:
        rel = str(h.get("first_air_date" if is_tv else "release_date") or "")
        yr = int(rel[:4]) if len(rel) >= 4 and rel[:4].isdigit() else None
        results.append({
            "Name": h.get("name" if is_tv else "title") or clean_q,
            "ProductionYear": yr,
            "PremiereDate": f"{rel}T00:00:00Z" if len(rel) == 10 else None,
            "Overview": h.get("overview") or "",
            "ImageUrl": f"{img_base}{h['poster_path']}" if h.get("poster_path") else None,
            "SearchProviderName": "TheMovieDb",
            "ProviderIds": {"Tmdb": str(h.get("id") or "")}
        })
    return results


@router.post("/Items/RemoteSearch/Apply/{item_id}")
async def remote_search_apply(request: Request, item_id: str, ReplaceAllImages: bool = Query(default=True)):
    session = core.get_session(request)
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
        hit_fb = await moonbase.tmdb_best_match(mt, body.get("Name") or it.get("Name") or "", body.get("ProductionYear") or it.get("ProductionYear"))
        if hit_fb:
            new_tid = str(hit_fb.get("id") or "")
    if new_tid:
        it.setdefault("ProviderIds", {})["Tmdb"] = new_tid
    for k in ("Name", "Overview"):
        if body.get(k):
            it[k] = body[k]
    if body.get("ProductionYear"):
        it["ProductionYear"] = int(body["ProductionYear"])
    if ReplaceAllImages and body.get("ImageUrl"):
        it["_LogoUrl"] = body["ImageUrl"]
    it.pop("_TmdbFull", None)
    it.pop("_TmdbBackdropUrl", None)
    it.pop("Taglines", None)
    if _ENRICH_ITEM_FULL_TMDB_FN:
        await _ENRICH_ITEM_FULL_TMDB_FN(uid, it, mt)
    if new_tid:
        det = await moonbase.tmdb_get(f"{mt}/{new_tid}")
        if isinstance(det, dict):
            if det.get("poster_path"):
                it["_LogoUrl"] = "https://" + "image." + "tmdb.org" + f"/t/p/w500{det['poster_path']}"
                it["ImageTags"] = {"Primary": "poster_" + hashlib.md5(it["_LogoUrl"].encode()).hexdigest()[:8]}
            if det.get("backdrop_path"):
                it["_TmdbBackdropUrl"] = "https://" + "image." + "tmdb.org" + f"/t/p/w1280{det['backdrop_path']}"
                it["BackdropImageTags"] = ["tmdb_" + hashlib.md5(it["_TmdbBackdropUrl"].encode()).hexdigest()[:8]]
    _save_item_everywhere(uid, it)
    if item_id.startswith("series_"):
        s_num = item_id.replace("series_", "")
        ck = f"{session['username']}_{s_num}"
        _SERIES_INFO_CACHE.pop(ck, None)
        with db.get_conn() as conn:
            conn.execute("DELETE FROM items WHERE type='Episode' AND (data_json LIKE ? OR data_json LIKE ?)", (f'%"SeriesId": "{item_id}"%', f'%"SeriesId":"{item_id}"%'))
            conn.commit()
        if _FETCH_SERIES_DETAIL_LOCKED_FN:
            await _FETCH_SERIES_DETAIL_LOCKED_FN(session, s_num, ck)
        if _APP_REF:
            _APP_REF.state.nextup_cache = {}
            _APP_REF.state.lib_pool_cache = {}
    return Response(status_code=204)


# ---------------------------------------------------------
# METADATA EDITOR & ITEM UPDATE/DELETION
# ---------------------------------------------------------
@router.get("/Items/{item_id}/MetadataEditor")
async def get_metadata_editor_info(request: Request, item_id: str):
    session = core.get_session(request)
    it = _find_item_any_cache(session["user_id"], item_id) or {}
    return {
        "ParentalRatingOptions": [{"Name": r, "Value": r} for r in ("G", "PG", "PG-13", "R", "NC-17", "TV-Y", "TV-Y7", "TV-G", "TV-PG", "TV-14", "TV-MA")],
        "Countries": [], "Cultures": [], "ContentTypeOptions": [],
        "ExternalIdInfos": [{"Name": "TheMovieDb", "Key": "Tmdb", "Type": it.get("Type", "Movie")}]
    }


@router.delete("/Items/{item_id}")
@router.delete("/Users/{user_id}/Items/{item_id}")
async def delete_library_item(request: Request, item_id: str, user_id: str = ""):
    if item_id.startswith("rec_"):
        return await dvr.delete_recording(request, item_id)
    raise HTTPException(status_code=403, detail="Item deletion is only enabled for DVR recordings")


@router.post("/Items/{item_id}")
async def update_item_metadata(request: Request, item_id: str):
    session = core.get_session(request)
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
            try:
                it[nk] = cast_fn(body[nk])
            except Exception:
                pass
    for lk in ("Genres", "Taglines"):
        if isinstance(body.get(lk), list):
            it[lk] = [str(x) for x in body[lk] if x]
    if isinstance(body.get("ProviderIds"), dict):
        it.setdefault("ProviderIds", {}).update({k: str(v) for k, v in body["ProviderIds"].items() if v is not None})
    _save_item_everywhere(uid, it)
    return Response(status_code=204)


# ---------------------------------------------------------
# REMOTE IMAGES
# ---------------------------------------------------------
@router.get("/Items/{item_id}/RemoteImages/Providers")
async def get_remote_image_providers(request: Request, item_id: str):
    core.get_session(request)
    return [{"Name": "TheMovieDb", "SupportedImages": ["Primary", "Backdrop", "Thumb"]}]


@router.get("/Items/{item_id}/RemoteImages")
async def get_remote_images(request: Request, item_id: str, Type: str = Query(default="Primary"), StartIndex: int = Query(default=0), Limit: int = Query(default=30)):
    session = core.get_session(request)
    it = _find_item_any_cache(session["user_id"], item_id) or {}
    tid = str((it.get("ProviderIds") or {}).get("Tmdb") or "").strip()
    is_tv = item_id.startswith("series_") or it.get("Type") == "Series"
    mt = "tv" if is_tv else "movie"
    if not tid:
        hit = await moonbase.tmdb_best_match(mt, it.get("Name") or "", it.get("ProductionYear"))
        if hit:
            tid = str(hit.get("id") or "")
    if not tid:
        return {"Images": [], "TotalRecordCount": 0, "Providers": ["TheMovieDb"]}
    imgs_data = await moonbase.tmdb_get(f"{mt}/{tid}/images", {"include_image_language": "en,null"})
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


@router.post("/Items/{item_id}/RemoteImages/Download")
async def download_remote_image(request: Request, item_id: str, Type: str = Query(default="Primary"), ImageUrl: str = Query(default="")):
    session = core.get_session(request)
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


@router.delete("/Items/{item_id}/Images/{image_type}")
@router.delete("/Items/{item_id}/Images/{image_type}/{image_index}")
async def delete_item_image(request: Request, item_id: str, image_type: str, image_index: int = 0):
    session = core.get_session(request)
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