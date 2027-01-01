import os
import re
import json
import time
import io
import html as _html
import httpx
from fastapi import APIRouter, Request, Response, HTTPException
from fastapi.responses import RedirectResponse
import db
import core
import dvr
import siriusxm
from routers import moonbase, library, livetv
import sync_worker

router = APIRouter()

IMG_CACHE_DIR = os.getenv("IMG_CACHE_DIR", "/data/img_cache")
os.makedirs(IMG_CACHE_DIR, exist_ok=True)
_IMG_CLIENT = httpx.AsyncClient(timeout=15.0, follow_redirects=True)

# Reference hook storage with safe defaults
_FETCH_VOD_FN = None
_FETCH_SERIES_FN = None
_FETCH_CHANNELS_FN = None
_VOD_CACHE = None
_SERIES_CACHE = None
_SERIES_INFO_CACHE = None
_GET_SERIES_UNPLAYED_COUNT_FN = None
_CURATED_400_MEM = None
_TMDB_CACHE = None
_BUILD_GENRE_CATALOG_FN = None
_TMDB_GET_FN = None
_TMDB_BEST_MATCH_FN = None

def init_images_hooks(
    img_cache_dir: str = None,
    fetch_vod_fn=None,
    fetch_series_fn=None,
    fetch_channels_fn=None,
    vod_cache=None,
    series_cache=None,
    series_info_cache=None,
    get_series_unplayed_count_fn=None,
    curated_400_mem=None,
    tmdb_cache=None,
    build_genre_catalog_fn=None,
    tmdb_get_fn=None,
    tmdb_best_match_fn=None,
):
    global IMG_CACHE_DIR, _FETCH_VOD_FN, _FETCH_SERIES_FN, _FETCH_CHANNELS_FN
    global _VOD_CACHE, _SERIES_CACHE, _SERIES_INFO_CACHE, _GET_SERIES_UNPLAYED_COUNT_FN
    global _CURATED_400_MEM, _TMDB_CACHE, _BUILD_GENRE_CATALOG_FN, _TMDB_GET_FN, _TMDB_BEST_MATCH_FN

    if img_cache_dir:
        IMG_CACHE_DIR = img_cache_dir
        os.makedirs(IMG_CACHE_DIR, exist_ok=True)
    if fetch_vod_fn:
        _FETCH_VOD_FN = fetch_vod_fn
    if fetch_series_fn:
        _FETCH_SERIES_FN = fetch_series_fn
    if fetch_channels_fn:
        _FETCH_CHANNELS_FN = fetch_channels_fn
    if vod_cache is not None:
        _VOD_CACHE = vod_cache
    if series_cache is not None:
        _SERIES_CACHE = series_cache
    if series_info_cache is not None:
        _SERIES_INFO_CACHE = series_info_cache
    if get_series_unplayed_count_fn:
        _GET_SERIES_UNPLAYED_COUNT_FN = get_series_unplayed_count_fn
    if curated_400_mem is not None:
        _CURATED_400_MEM = curated_400_mem
    if tmdb_cache is not None:
        _TMDB_CACHE = tmdb_cache
    if build_genre_catalog_fn:
        _BUILD_GENRE_CATALOG_FN = build_genre_catalog_fn
    if tmdb_get_fn:
        _TMDB_GET_FN = tmdb_get_fn
    if tmdb_best_match_fn:
        _TMDB_BEST_MATCH_FN = tmdb_best_match_fn

async def _do_fetch_vod(session):
    fn = _FETCH_VOD_FN or sync_worker.fetch_dispatcharr_vod
    return await fn(session)

async def _do_fetch_series(session):
    fn = _FETCH_SERIES_FN or sync_worker.fetch_dispatcharr_series
    return await fn(session)

async def _do_fetch_channels(session):
    fn = _FETCH_CHANNELS_FN or livetv.fetch_dispatcharr_channels
    return await fn(session)

def _get_vod_cache():
    return _VOD_CACHE if _VOD_CACHE is not None else sync_worker.VOD_CACHE

def _get_series_cache():
    return _SERIES_CACHE if _SERIES_CACHE is not None else sync_worker.SERIES_CACHE

def _get_series_info_cache():
    return _SERIES_INFO_CACHE if _SERIES_INFO_CACHE is not None else core.SERIES_INFO_CACHE

def _get_unplayed_count(uid: str, sid: str) -> int:
    fn = _GET_SERIES_UNPLAYED_COUNT_FN or sync_worker._get_series_unplayed_count
    return fn(uid, sid)

def _get_curated_mem():
    return _CURATED_400_MEM if _CURATED_400_MEM is not None else library._CURATED_400_MEM

def _get_tmdb_cache():
    return _TMDB_CACHE if _TMDB_CACHE is not None else moonbase._TMDB_CACHE

async def _do_tmdb_get(path: str):
    fn = _TMDB_GET_FN or moonbase.tmdb_get
    return await fn(path)

async def _do_tmdb_best_match(mt: str, name: str, year=None):
    fn = _TMDB_BEST_MATCH_FN or moonbase.tmdb_best_match
    return await fn(mt, name, year)

def _do_build_genre_catalog():
    fn = _BUILD_GENRE_CATALOG_FN or library._build_genre_catalog
    return fn()


@router.get("/Items/{item_id}/Images/Primary")
@router.get("/Items/{item_id}/Images/Backdrop")
@router.get("/Items/{item_id}/Images/Backdrop/{image_index}")
@router.get("/Items/{item_id}/Images/Thumb")
@router.get("/Items/{item_id}/Images/Thumb/{image_index}")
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
                first_hit = await _do_tmdb_best_match(mt, raw_n, dj_bd.get("ProductionYear"))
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
        tmdb_cache = _get_tmdb_cache()
        for entry in tmdb_cache.values():
            for row in (entry.get("data") or []):
                if item_id.endswith(f"_{row.get('id')}"):
                    path = row.get("backdrop_path") if is_bd else row.get("poster_path")
                    if path:
                        sz = "w1280" if is_bd else "w500"
                        img_base = "https://" + "image." + "tmdb.org" + "/t/p/"
                        return RedirectResponse(url=f"{img_base}{sz}{path}", status_code=302)
        return Response(status_code=404)

    safe_name = re.sub(r"[^a-zA-Z0-9_.-]", "_", item_id)

    is_primary_req = "/images/primary" in request.url.path.lower()
    is_live_art = item_id.startswith(("rec_", "sxm_", "sxmalb_", "sxmart_"))
    skip_raw_cache = is_live_art or (is_primary_req and item_id.startswith("series_"))
    cache_file = os.path.join(IMG_CACHE_DIR, safe_name + ".bin")
    meta_file = os.path.join(IMG_CACHE_DIR, safe_name + ".ct")
    if not skip_raw_cache and os.path.exists(cache_file) and (time.time() - os.path.getmtime(cache_file) < 604800):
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

    session = None
    if item_id.startswith("vodcat_") or item_id.startswith("sercat_"):
        try:
            session = core.get_session(request)
        except Exception:
            session = next(iter(core.SESSIONS.values()), None)
        cname = item_id
        if session:
            if item_id.startswith("vodcat_"):
                cid = item_id.replace("vodcat_", "")
                await _do_fetch_vod(session)
                cats = _get_vod_cache().get(session["username"], {}).get("cats", [])
                cname = next((c.get("category_name") for c in cats if str(c.get("category_id")) == cid), "Movies")
            else:
                cid = item_id.replace("sercat_", "")
                await _do_fetch_series(session)
                cats = _get_series_cache().get(session["username"], {}).get("cats", [])
                cname = next((c.get("category_name") for c in cats if str(c.get("category_id")) == cid), "Shows")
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

    try:
        session = core.get_session(request)
    except Exception:
        session = next(iter(core.SESSIONS.values()), None)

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
                p_det = await _do_tmdb_get(f"person/{pid_num}")
                if isinstance(p_det, dict) and p_det.get("profile_path"):
                    target_url = "https://" + "image." + "tmdb.org" + f"/t/p/w300{p_det['profile_path']}"
    elif item_id.startswith("genre_"):
        _, by_id, _ = _do_build_genre_catalog()
        g_dto = by_id.get(item_id)
        if g_dto and g_dto.get("_SampleItemId"):
            return await get_item_image(request, g_dto["_SampleItemId"], image_index)
        raise HTTPException(status_code=404, detail="Genre image not found")

    elif item_id.startswith(("sxm_", "sxmalb_")):
        sid = item_id.split("~", 1)[0].split("_", 1)[1]
        chans, _, _ = await _do_fetch_channels(session)
        ch = next((c for c in chans if c.get("Id") == f"live_{sid}"), None)
        if ch:
            np = await siriusxm.get_now_playing(ch.get("Name") or "", ch.get("ChannelNumber") or "")
            target_url = np.get("cover") or ch.get("_LogoUrl")
    elif item_id.startswith("sxmart_"):
        target_url = siriusxm.get_artist_cover(item_id)
    elif item_id in ("col_tmdb_top1000_movies", "col_tmdb_top1000_shows"):
        mtype_img = "Movie" if item_id == "col_tmdb_top1000_movies" else "Series"
        curated_mem = _get_curated_mem()
        ids_img = ((curated_mem.get(f"{session['user_id']}:{mtype_img}") or {}).get("ids") or [])
        if ids_img:
            first_id = ids_img[0]
            if first_id.startswith("vod_"):
                _, vmap = await _do_fetch_vod(session)
                target_url = vmap.get(first_id, {}).get("_LogoUrl")
            elif first_id.startswith("series_"):
                _, smap = await _do_fetch_series(session)
                target_url = smap.get(first_id, {}).get("_LogoUrl")
    elif item_id.startswith("vod_"):
        _, vod_by_id = await _do_fetch_vod(session)
        target_url = vod_by_id.get(item_id, {}).get("_LogoUrl")
    elif item_id.startswith("series_"):
        _, series_by_id = await _do_fetch_series(session)
        target_url = series_by_id.get(item_id, {}).get("_LogoUrl")
    elif item_id.startswith("season_"):
        parts = item_id.split("_")
        if len(parts) >= 2:
            _, series_by_id = await _do_fetch_series(session)
            target_url = series_by_id.get(f"series_{parts[1]}", {}).get("_LogoUrl")
    elif item_id.startswith("ep_"):
        sinfo_cache = _get_series_info_cache()
        for cached in sinfo_cache.values():
            if item_id in cached["by_id"]:
                target_url = cached["by_id"][item_id].get("_LogoUrl")
                break
        if not target_url:
            try:
                with db.get_conn() as conn:
                    r_ep = conn.execute("SELECT json_extract(data_json, '$._LogoUrl'), json_extract(data_json, '$.SeriesId') FROM items WHERE id=? LIMIT 1", (item_id,)).fetchone()
                    if r_ep:
                        target_url = r_ep[0]
                        if not target_url and r_ep[1]:
                            r_ser = conn.execute("SELECT json_extract(data_json, '$._LogoUrl'), json_extract(data_json, '$._TmdbBackdropUrl') FROM items WHERE id=? LIMIT 1", (r_ep[1],)).fetchone()
                            if r_ser:
                                target_url = r_ser[0] or r_ser[1]
            except Exception:
                pass
    else:
        items, _, prog_by_id = await _do_fetch_channels(session)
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
                unplayed_badge_n = _get_unplayed_count(session["user_id"], item_id)
            except Exception:
                pass
        if unplayed_badge_n > 0:
            safe_u = re.sub(r"[^a-zA-Z0-9_.-]", "_", item_id)
            u_cache_f = os.path.join(IMG_CACHE_DIR, f"unp_{safe_u}_{unplayed_badge_n}.jpg")
            req_tag = (request.query_params.get("tag") or request.query_params.get("Tag") or "").strip()
            badge_cc = "public, max-age=86400" if req_tag == f"unp_{unplayed_badge_n}" else "no-cache"
            if os.path.exists(u_cache_f) and (time.time() - os.path.getmtime(u_cache_f) < 86400):
                try:
                    return Response(content=open(u_cache_f, "rb").read(), media_type="image/jpeg", headers={"Cache-Control": badge_cc})
                except Exception:
                    pass
            try:
                r_ub = await _IMG_CLIENT.get(target_url)
                if r_ub.status_code == 200 and r_ub.content:
                    from PIL import Image, ImageDraw, ImageFont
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
                    return Response(content=b_bytes, media_type="image/jpeg", headers={"Cache-Control": badge_cc})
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
