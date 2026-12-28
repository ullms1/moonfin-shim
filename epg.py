"""
epg.py - XMLTV Program Guide Fetching, Parsing & Gzip Caching Engine
"""

import os
import time
import json
import gzip
import asyncio
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
import httpx

# In-memory EPG cache state
EPG_CACHE = {
    "ts": 0,
    "by_epg_id": {},
    "raw_error": None,
    "sample_stream": None,
    "sample_xml_channels": []
}

_EPG_FETCH_TASK = None
GZ_FILE = "/data/epg_cache.json.gz"
GZ_TMP = "/data/epg_cache.json.gz.tmp"
LEGACY_JSON = "/data/epg_cache.json"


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


def save_epg_disk_gz(by_epg: dict, ts: float):
    try:
        with gzip.open(GZ_TMP, "wt", encoding="utf-8") as f:
            json.dump({"ts": ts, "by_epg_id": by_epg}, f)
        os.replace(GZ_TMP, GZ_FILE)
        if os.path.exists(LEGACY_JSON):
            try:
                os.remove(LEGACY_JSON)
            except Exception:
                pass
    except Exception as e:
        print("[EPG GZ SAVE ERR]", e)


def load_epg_from_disk(now_ts: float = None) -> bool:
    """Loads EPG from .gz or legacy .json into memory during startup hydration."""
    if now_ts is None:
        now_ts = time.time()
    try:
        epg_disk = None
        if os.path.exists(GZ_FILE):
            try:
                with gzip.open(GZ_FILE, "rt", encoding="utf-8") as _gzf:
                    epg_disk = json.load(_gzf)
            except Exception:
                pass
        if not epg_disk and os.path.exists(LEGACY_JSON):
            try:
                with open(LEGACY_JSON, "r", encoding="utf-8") as _jf:
                    epg_disk = json.load(_jf)
            except Exception:
                pass
        if isinstance(epg_disk, dict) and epg_disk.get("by_epg_id"):
            EPG_CACHE["ts"] = float(epg_disk.get("ts") or now_ts)
            EPG_CACHE["by_epg_id"] = epg_disk["by_epg_id"]
            print(f"[STARTUP HYDRATE] Loaded EPG for {len(EPG_CACHE['by_epg_id'])} channels from disk (GZ/JSON)")
            return True
    except Exception as _ex:
        print("[STARTUP HYDRATE WARN]", _ex)
    return False


async def _bg_epg_refresh(session: dict, dispatcharr_url: str):
    global _EPG_FETCH_TASK
    try:
        await _do_fetch_xmltv_epg(session, dispatcharr_url)
    finally:
        _EPG_FETCH_TASK = None


async def fetch_xmltv_epg(session: dict, dispatcharr_url: str = ""):
    global _EPG_FETCH_TASK
    now_ts = time.time()

    # 1. Fresh in RAM (< 4 hours)
    if EPG_CACHE["by_epg_id"] and (now_ts - EPG_CACHE["ts"]) < 14400:
        return EPG_CACHE["by_epg_id"]

    # 2. Stale in RAM (>= 4 hours) -> return immediately, refresh background
    if EPG_CACHE["by_epg_id"]:
        if _EPG_FETCH_TASK is None or _EPG_FETCH_TASK.done():
            _EPG_FETCH_TASK = asyncio.create_task(_bg_epg_refresh(session, dispatcharr_url))
        return EPG_CACHE["by_epg_id"]

    # 3. Cold RAM -> check disk
    if os.path.exists(GZ_FILE):
        try:
            with gzip.open(GZ_FILE, "rt", encoding="utf-8") as f:
                d = json.load(f)
                if isinstance(d, dict) and d.get("by_epg_id"):
                    EPG_CACHE["ts"] = float(d.get("ts") or now_ts)
                    EPG_CACHE["by_epg_id"] = d["by_epg_id"]
                    if (now_ts - EPG_CACHE["ts"]) >= 14400:
                        _EPG_FETCH_TASK = asyncio.create_task(_bg_epg_refresh(session, dispatcharr_url))
                    return EPG_CACHE["by_epg_id"]
        except Exception:
            pass

    return await _do_fetch_xmltv_epg(session, dispatcharr_url)


async def _do_fetch_xmltv_epg(session: dict, dispatcharr_url: str):
    now_ts = time.time()
    by_epg = {}
    url = (dispatcharr_url or "").rstrip("/")

    try:
        async with httpx.AsyncClient(timeout=90.0, follow_redirects=True) as client:
            print(f"[EPG] Fetching {url}/xmltv.php ...")
            resp = await client.get(
                f"{url}/xmltv.php",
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
        save_epg_disk_gz(by_epg, now_ts)

    return by_epg