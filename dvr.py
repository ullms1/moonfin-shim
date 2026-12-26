from fastapi import APIRouter, Request, HTTPException, Query
from fastapi.responses import Response, StreamingResponse
import httpx, os, time, json, re
from datetime import datetime, timezone, timedelta

router = APIRouter()
SERVER_ID = "d15p4tch-m00n-f1n0-5h1m-000000000001"
SERIES_OWNERS_FILE = "/data/dvr_series_owners.json"
REC_OWNERS_FILE = "/data/dvr_owners.json"

def _dvr_base_url() -> str:
    try:
        import shim
        u = (getattr(shim, "DISPATCHARR_URL", "") or "").strip().rstrip("/")
        if u:
            return u
    except Exception:
        pass
    return os.getenv("DISPATCHARR_URL", "http://192.168.0.211:9191").strip().rstrip("/")

def get_dispatcharr_headers() -> dict:
    api_key = os.getenv("DISPATCHARR_API_KEY", "").strip()
    if not api_key:
        try:
            import admin_ui
            api_key = (admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, {}).get("dispatcharrApiKey") or "").strip()
            if api_key:
                os.environ["DISPATCHARR_API_KEY"] = api_key
        except Exception:
            pass
    if not api_key:
        raise HTTPException(status_code=500, detail="DISPATCHARR_API_KEY is not configured in /admin or Docker")
    return {"X-API-Key": api_key}

_USER_ACL_CACHE = {"ts": 0, "by_name": {}}


def user_has_dvr_access_sync(session: dict) -> bool:
    if not isinstance(session, dict):
        return False
    uid = str(session.get("user_id") or "")
    uname = str(session.get("username") or "").strip().lower()
    try:
        import admin_ui
        g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, {})
        dvr_map = g.get("dvrUsers") or {}
        if uid in dvr_map:
            return bool(dvr_map[uid])
    except Exception:
        pass
    now = time.time()
    if now - _USER_ACL_CACHE["ts"] >= 60:
        try:
            hdrs = get_dispatcharr_headers()
            r = httpx.get(f"{_dvr_base_url()}/api/accounts/users/", headers=hdrs, timeout=8.0)
            ulist = r.json() if r.status_code == 200 else []
            if isinstance(ulist, dict):
                ulist = ulist.get("results", [])
            by_n = {}
            for u in (ulist if isinstance(ulist, list) else []):
                un = str(u.get("username") or "").strip().lower()
                if not un:
                    continue
                cp = u.get("custom_properties") or {}
                dvr_acc = str(cp.get("dvr_access") or "").strip().lower()
                lvl = int(u.get("user_level") if u.get("user_level") is not None else 10)
                if dvr_acc in ("none", "off", "false", "disabled"):
                    by_n[un] = False
                elif dvr_acc in ("manage", "record", "read", "all", "true"):
                    by_n[un] = True
                else:
                    by_n[un] = lvl > 1
            _USER_ACL_CACHE.update({"ts": now, "by_name": by_n})
        except Exception:
            pass
    if uname in _USER_ACL_CACHE["by_name"]:
        return _USER_ACL_CACHE["by_name"][uname]
    return True

async def user_has_dvr_access(session: dict) -> bool:
    if not isinstance(session, dict):
        return False
    uid = str(session.get("user_id") or "")
    uname = str(session.get("username") or "").strip().lower()
    try:
        import admin_ui
        g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, {})
        dvr_map = g.get("dvrUsers") or {}
        if uid in dvr_map:
            return bool(dvr_map[uid])
    except Exception:
        pass
    now = time.time()
    if now - _USER_ACL_CACHE["ts"] >= 60:
        try:
            hdrs = get_dispatcharr_headers()
            async with httpx.AsyncClient(timeout=8.0) as client:
                r = await client.get(f"{_dvr_base_url()}/api/accounts/users/", headers=hdrs)
                ulist = r.json() if r.status_code == 200 else []
                if isinstance(ulist, dict):
                    ulist = ulist.get("results", [])
                by_n = {}
                for u in (ulist if isinstance(ulist, list) else []):
                    un = str(u.get("username") or "").strip().lower()
                    if not un:
                        continue
                    cp = u.get("custom_properties") or {}
                    dvr_acc = str(cp.get("dvr_access") or "").strip().lower()
                    lvl = int(u.get("user_level") if u.get("user_level") is not None else 10)
                    if dvr_acc in ("none", "off", "false", "disabled"):
                        by_n[un] = False
                    elif dvr_acc in ("manage", "record", "read", "all", "true"):
                        by_n[un] = True
                    else:
                        by_n[un] = lvl > 1
                _USER_ACL_CACHE.update({"ts": now, "by_name": by_n})
        except Exception:
            pass
    if uname in _USER_ACL_CACHE["by_name"]:
        return _USER_ACL_CACHE["by_name"][uname]
    return True

def _parse_iso(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))

def _load_series_owners() -> dict:
    if os.path.exists(SERIES_OWNERS_FILE):
        try:
            with open(SERIES_OWNERS_FILE, "r") as f:
                return json.load(f)
        except Exception:
            pass
    return {}

def _save_series_owners(data: dict):
    os.makedirs(os.path.dirname(SERIES_OWNERS_FILE), exist_ok=True)
    with open(SERIES_OWNERS_FILE, "w") as f:
        json.dump(data, f, indent=2)

async def _fetch_all_recordings(hdrs: dict) -> list:
    async with httpx.AsyncClient(timeout=15.0) as client:
        r = await client.get(f"{_dvr_base_url()}/api/channels/recordings/", headers=hdrs)
        recs = r.json() if r.status_code == 200 else []
        if isinstance(recs, dict):
            recs = recs.get("results", [])
        return recs if isinstance(recs, list) else []

def _load_rec_owners() -> dict:
    if os.path.exists(REC_OWNERS_FILE):
        try:
            with open(REC_OWNERS_FILE, "r") as f:
                return json.load(f)
        except Exception:
            pass
    return {}

def _save_rec_owners(data: dict):
    os.makedirs(os.path.dirname(REC_OWNERS_FILE), exist_ok=True)
    with open(REC_OWNERS_FILE, "w") as f:
        json.dump(data, f, indent=2)

def _rec_owner_set(rec: dict, rec_owners: dict = None) -> set:
    props = rec.get("custom_properties") or {}
    rid = str(rec.get("id") or "")
    ro = rec_owners if rec_owners is not None else _load_rec_owners()
    owners = set()
    if props.get("user_id"):
        owners.add(str(props["user_id"]))
    val = ro.get(rid)
    if isinstance(val, list):
        owners.update(str(x) for x in val if x)
    elif val:
        owners.add(str(val))
    return owners

def _is_owner(rec: dict, uid: str, rec_owners: dict = None) -> bool:
    return str(uid) in _rec_owner_set(rec, rec_owners)

def _add_rec_owner(rid: str, uid: str):
    ro = _load_rec_owners()
    cur = ro.get(str(rid))
    lst = [str(x) for x in cur] if isinstance(cur, list) else ([str(cur)] if cur else [])
    if str(uid) not in lst:
        lst.append(str(uid))
    ro[str(rid)] = lst
    _save_rec_owners(ro)

def _remove_rec_owner(rid: str, uid: str) -> int:
    ro = _load_rec_owners()
    cur = ro.get(str(rid))
    lst = [str(x) for x in cur] if isinstance(cur, list) else ([str(cur)] if cur else [])
    lst = [x for x in lst if x != str(uid)]
    if lst:
        ro[str(rid)] = lst
    else:
        ro.pop(str(rid), None)
    _save_rec_owners(ro)
    return len(lst)

@router.get("/LiveTv/Timers/Defaults")
async def get_timer_defaults(request: Request, ProgramId: str = Query(default=""), programId: str = Query(default="")):
    import shim
    session = shim.get_session(request)
    pid = ProgramId or programId
    now = datetime.now(timezone.utc)
    start_iso, end_iso = now.isoformat(), (now + timedelta(hours=1)).isoformat()
    chan_id, name, overview = "", "Scheduled Recording", ""
    if pid:
        _, _, prog_by_id = await shim.fetch_dispatcharr_channels(session)
        p = prog_by_id.get(pid)
        if p:
            start_iso, end_iso = p.get("StartDate", start_iso), p.get("EndDate", end_iso)
            chan_id, name, overview = p.get("ChannelId", ""), p.get("Name", name), p.get("Overview", "")
    return {
        "ChannelId": chan_id, "ProgramId": pid or None, "Name": name, "Overview": overview,
        "StartDate": start_iso, "EndDate": end_iso, "PrePaddingSeconds": 60, "PostPaddingSeconds": 180,
        "IsPrePaddingRequired": False, "IsPostPaddingRequired": False, "Priority": 0,
        "Days": ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"],
        "RecordAnyTime": True, "RecordAnyChannel": False, "RecordNewOnly": False
    }

def _rec_is_finished(rec: dict, end_dt: datetime, now: datetime) -> bool:
    props = rec.get("custom_properties") or {}
    st_val = str(props.get("status") or rec.get("status") or props.get("state") or rec.get("state") or "").strip().lower()
    if st_val in ("stopped", "completed", "finished", "cancelled", "canceled", "failed", "error", "done"):
        return True
    if props.get("stopped_at") or props.get("ended_at") or props.get("completed") or rec.get("stopped_at") or rec.get("ended_at"):
        return True
    return end_dt <= now

def _fmt_rec_window(start_dt: datetime, end_dt: datetime) -> str:
    try:
        from zoneinfo import ZoneInfo
        tz = ZoneInfo(os.getenv("TZ") or "America/Chicago")
        ls, le = start_dt.astimezone(tz), end_dt.astimezone(tz)
        s_str = ls.strftime("%a, %b %d • %I:%M %p").replace(" 0", " ")
        e_str = le.strftime("%I:%M %p").lstrip("0")
        return f"{s_str} – {e_str}"
    except Exception:
        return ""

@router.get("/LiveTv/Timers")
async def list_timers(request: Request, IsActive: str = Query(default=""), IsScheduled: str = Query(default="")):
    import shim
    session = shim.get_session(request)
    if not await user_has_dvr_access(session):
        return {"Items": [], "TotalRecordCount": 0}
    uid, hdrs = session["user_id"], get_dispatcharr_headers()
    recs = await _fetch_all_recordings(hdrs)
    channels, epg_map, prog_by_id = await shim.fetch_dispatcharr_channels(session)
    chan_by_id = {c["Id"]: c for c in channels}
    now = datetime.now(timezone.utc)
    timers = []
    for rec in recs:
        if not _is_owner(rec, uid):
            continue
        try:
            end_dt, start_dt = _parse_iso(rec["end_time"]), _parse_iso(rec["start_time"])
        except Exception:
            continue
        if _rec_is_finished(rec, end_dt, now):
            continue
        props = rec.get("custom_properties") or {}
        chan_id = f"live_{rec['channel']}"
        ch_obj = chan_by_id.get(chan_id) or {}
        ch_name = ch_obj.get("Name") or f"Channel {rec['channel']}"
        ch_num = ch_obj.get("ChannelNumber") or str(rec["channel"])
        ch_label = f"{ch_num} • {ch_name}" if ch_num else ch_name
        win_label = _fmt_rec_window(start_dt, end_dt)

        matched_prog = prog_by_id.get(props.get("program_id") or "")
        if not matched_prog:
            best_ov = 0
            for p_cand in epg_map.get(chan_id, []):
                try:
                    ps, pe = _parse_iso(p_cand["StartDate"]), _parse_iso(p_cand["EndDate"])
                    ov = (min(pe, end_dt) - max(ps, start_dt)).total_seconds()
                    if ov > best_ov:
                        best_ov = ov
                        matched_prog = p_cand
                except Exception:
                    pass

        title = (props.get("title") or (matched_prog or {}).get("_RawTitle") or (matched_prog or {}).get("Name") or f"Channel {rec['channel']} Recording").strip()
        raw_ov = (props.get("overview") or (matched_prog or {}).get("Overview") or "").strip()
        prefix_meta = " • ".join(x for x in (win_label, ch_label) if x)
        overview = f"{prefix_meta}\n{raw_ov}".strip() if prefix_meta else raw_ov
        ep_title = (props.get("episode_title") or props.get("sub_title") or (props.get("program") or {}).get("sub_title") or (matched_prog or {}).get("EpisodeTitle") or "").strip()
        art_url = props.get("poster_url") or props.get("icon_url") or (matched_prog or {}).get("_IconUrl") or ch_obj.get("_LogoUrl") or ""
        timer_id = f"timer_{rec['id']}"
        ticks = max(0, int((end_dt - start_dt).total_seconds() * 10_000_000))
        t_obj = {
            "Id": timer_id,
            "Type": "Timer",
            "ServerId": SERVER_ID,
            "ChannelId": None if art_url else chan_id,
            "ChannelName": ch_label,
            "ChannelNumber": ch_num,
            "ProgramId": props.get("program_id") or (matched_prog or {}).get("Id"),
            "Name": title,
            "EpisodeTitle": ep_title or None,
            "SeriesName": re.sub(r"\s*\[(?:REPEAT|NEW|LIVE|HD|4K|UHD|CC)\]", "", ((props.get("program") or {}).get("title") or title), flags=re.I).strip() if (ep_title or (matched_prog or {}).get("IsSeries")) else None,
            "ParentIndexNumber": (int(m_se.group(1)) if (m_se := re.search(r"S(\d{1,2})E(\d{1,3})", str(props.get("file_name") or ""), re.I)) else (matched_prog or {}).get("ParentIndexNumber")),
            "IndexNumber": (int(m_se.group(2)) if (m_se := re.search(r"S(\d{1,2})E(\d{1,3})", str(props.get("file_name") or ""), re.I)) else (matched_prog or {}).get("IndexNumber")),
            "Overview": overview,
            "StartDate": rec["start_time"],
            "EndDate": rec["end_time"],
            "PremiereDate": rec["start_time"],
            "RunTimeTicks": ticks,
            "Status": "InProgress" if start_dt <= now else "New",
            "TimerId": timer_id,
            "CanDelete": True,
            "PrePaddingSeconds": 60,
            "PostPaddingSeconds": 180,
            "Genres": (matched_prog or {}).get("Genres") or [],
            "_LogoUrl": art_url,
            "ProgramInfo": {
                "Id": (matched_prog or {}).get("Id") or timer_id,
                "Type": "Program",
                "ServerId": SERVER_ID,
                "TimerId": timer_id,
                "Name": title,
                "EpisodeTitle": ep_title or None,
                "Overview": overview,
                "ChannelId": None if art_url else chan_id,
                "ChannelName": ch_label,
                "StartDate": rec["start_time"],
                "EndDate": rec["end_time"],
                "PremiereDate": rec["start_time"],
                "RunTimeTicks": ticks,
                **({"ImageTags": {"Primary": "timer"}, "BackdropImageTags": ["timer"]} if art_url else {})
            }
        }
        if art_url:
            t_obj["ImageTags"] = {"Primary": "timer"}
            t_obj["BackdropImageTags"] = ["timer"]
        if ch_obj.get("_LogoUrl") and not art_url:
            t_obj["ChannelPrimaryImageTag"] = "logo"
        timers.append(t_obj)
    if IsActive.lower() == "true":
        timers = [x for x in timers if x.get("Status") == "InProgress"]
    elif IsScheduled.lower() == "true":
        timers = [x for x in timers if x.get("Status") != "InProgress"]
    timers.sort(key=lambda x: x.get("StartDate") or "")
    return {"Items": timers, "TotalRecordCount": len(timers)}

async def get_single_timer(request: Request, timer_id: str):
    res = await list_timers(request)
    return next((x for x in (res.get("Items") or []) if x.get("Id") == timer_id), None)

@router.post("/LiveTv/Timers")
async def create_timer(request: Request):
    import shim
    session = shim.get_session(request)
    if not await user_has_dvr_access(session):
        raise HTTPException(status_code=403, detail="DVR access is disabled for this user")
    uid = session["user_id"]
    body = await request.json()
    hdrs = get_dispatcharr_headers()
    chan_str = str(body.get("ChannelId", "")).replace("live_", "")
    if not chan_str.isdigit() and body.get("ProgramId"):
        parts = str(body["ProgramId"]).split("_")
        if len(parts) >= 2 and parts[1].isdigit():
            chan_str = parts[1]
    pre, post = int(body.get("PrePaddingSeconds", 60)), int(body.get("PostPaddingSeconds", 180))
    start_dt = _parse_iso(body["StartDate"]) - timedelta(seconds=pre)
    end_dt = _parse_iso(body["EndDate"]) + timedelta(seconds=post)
    payload = {
        "channel": int(chan_str), "start_time": start_dt.isoformat(), "end_time": end_dt.isoformat(),
        "custom_properties": {
            "user_id": uid, "username": session.get("username", ""),
            "title": body.get("Name", "Recording"), "overview": body.get("Overview", ""),
            "program_id": body.get("ProgramId", "")
        }
    }
    existing = await _fetch_all_recordings(hdrs)
    prog_id = str(body.get("ProgramId") or "")
    for ex in existing:
        if str(ex.get("channel")) != str(chan_str):
            continue
        ex_props = ex.get("custom_properties") or {}
        same_prog = bool(prog_id and str(ex_props.get("program_id") or "") == prog_id)
        same_win = False
        try:
            es, ee = _parse_iso(ex["start_time"]), _parse_iso(ex["end_time"])
            ov = (min(ee, end_dt) - max(es, start_dt)).total_seconds()
            same_win = ov > 300
        except Exception:
            pass
        if same_prog or same_win:
            ex_rid = str(ex.get("id") or "")
            if ex_rid:
                for prev_u in _rec_owner_set(ex):
                    _add_rec_owner(ex_rid, prev_u)
                _add_rec_owner(ex_rid, uid)
                await _notify_timer_change("TimerCreated", f"timer_{ex_rid}")
                return Response(status_code=204)
    async with httpx.AsyncClient(timeout=15.0) as client:
        r = await client.post(f"{_dvr_base_url()}/api/channels/recordings/", json=payload, headers=hdrs)
        if r.status_code not in (200, 201):
            raise HTTPException(status_code=502, detail=f"Dispatcharr rejected timer: {r.text}")
    created_rec = r.json() if r.content else {}
    new_rid = str(created_rec.get("id") or "")
    if new_rid:
        _add_rec_owner(new_rid, uid)
    await _notify_timer_change("TimerCreated", f"timer_{new_rid}")
    return Response(status_code=204)

@router.get("/LiveTv/Timers/{timer_id}")
async def get_timer_endpoint(request: Request, timer_id: str):
    t_obj = await get_single_timer(request, timer_id)
    if not t_obj:
        raise HTTPException(status_code=404, detail="Timer not found")
    return t_obj

@router.delete("/LiveTv/Timers/{timer_id}")
async def cancel_timer(request: Request, timer_id: str):
    import shim
    session = shim.get_session(request)
    uid, hdrs = session["user_id"], get_dispatcharr_headers()
    rec_id = timer_id.replace("timer_", "")
    recs = await _fetch_all_recordings(hdrs)
    target = next((r for r in recs if str(r.get("id")) == str(rec_id)), None)
    if target and not _is_owner(target, uid):
        raise HTTPException(status_code=403, detail="Not authorized to cancel another user's timer")
    if target:
        for prev_u in _rec_owner_set(target):
            _add_rec_owner(rec_id, prev_u)
    is_started = False
    if target:
        try:
            st_dt = _parse_iso(target["start_time"])
            props_t = target.get("custom_properties") or {}
            is_started = (st_dt <= datetime.now(timezone.utc)) and (int(props_t.get("bytes_written") or 0) > 0 or bool(props_t.get("started_at")))
        except Exception:
            pass
    if is_started:
        async with httpx.AsyncClient(timeout=15.0) as client:
            await client.post(f"{_dvr_base_url()}/api/channels/recordings/{rec_id}/stop/", headers=hdrs)
    else:
        rem = _remove_rec_owner(rec_id, uid)
        if rem == 0:
            async with httpx.AsyncClient(timeout=15.0) as client:
                await client.post(f"{_dvr_base_url()}/api/channels/recordings/{rec_id}/stop/", headers=hdrs)
                await client.delete(f"{_dvr_base_url()}/api/channels/recordings/{rec_id}/", headers=hdrs)
    await _notify_timer_change("TimerCancelled", timer_id)
    return Response(status_code=204)

@router.get("/LiveTv/SeriesTimers")
async def list_series_timers(request: Request):
    import shim
    session = shim.get_session(request)
    if not await user_has_dvr_access(session):
        return {"Items": [], "TotalRecordCount": 0}
    uid, hdrs = session["user_id"], get_dispatcharr_headers()
    owners = _load_series_owners()
    async with httpx.AsyncClient(timeout=15.0) as client:
        r = await client.get(f"{_dvr_base_url()}/api/channels/series-rules/", headers=hdrs)
        rules = r.json() if r.status_code == 200 else []
        if isinstance(rules, dict):
            rules = rules.get("results", [])
    out = []
    for idx, rule in enumerate(rules):
        rid = str(rule.get("id", idx))
        props = rule.get("custom_properties") or {}
        owner_id = str(props.get("user_id") or owners.get(rid) or "")
        if owner_id != str(uid):
            continue
        out.append({
            "Id": f"seriestimer_{rid}", "Type": "SeriesTimer", "ServerId": SERVER_ID,
            "ChannelId": f"live_{rule['channel_id']}" if rule.get("channel_id") else None,
            "Name": rule.get("title") or "Series Recording", "RecordAnyTime": True,
            "RecordAnyChannel": not bool(rule.get("channel_id")), "RecordNewOnly": rule.get("mode") == "new",
            "PrePaddingSeconds": 60, "PostPaddingSeconds": 180
        })
    return {"Items": out, "TotalRecordCount": len(out)}

@router.post("/LiveTv/SeriesTimers")
async def create_series_timer(request: Request):
    import shim
    session = shim.get_session(request)
    if not await user_has_dvr_access(session):
        raise HTTPException(status_code=403, detail="DVR access is disabled for this user")
    uid = session["user_id"]
    body = await request.json()
    hdrs = get_dispatcharr_headers()
    chan_str = str(body.get("ChannelId") or "").replace("live_", "")
    payload = {
        "title": body.get("Name", ""), "title_mode": "exact",
        "mode": "new" if body.get("RecordNewOnly") else "all",
        "custom_properties": {"user_id": uid, "username": session.get("username", "")}
    }
    if chan_str.isdigit() and not body.get("RecordAnyChannel"):
        payload["channel_id"] = int(chan_str)
    async with httpx.AsyncClient(timeout=15.0) as client:
        r = await client.post(f"{_dvr_base_url()}/api/channels/series-rules/", json=payload, headers=hdrs)
        if r.status_code not in (200, 201):
            raise HTTPException(status_code=502, detail=f"Dispatcharr series rule error: {r.text}")
        created = r.json() if r.content else {}
        if isinstance(created, dict) and created.get("id") is not None:
            owners = _load_series_owners()
            owners[str(created["id"])] = uid
            _save_series_owners(owners)
    await _notify_timer_change("SeriesTimerCreated", "")
    return Response(status_code=204)

@router.delete("/LiveTv/SeriesTimers/{timer_id}")
async def delete_series_timer(request: Request, timer_id: str):
    import shim
    session = shim.get_session(request)
    uid, hdrs = session["user_id"], get_dispatcharr_headers()
    raw_id = timer_id.replace("seriestimer_", "")
    owners = _load_series_owners()
    if raw_id in owners and str(owners[raw_id]) != str(uid):
        raise HTTPException(status_code=403, detail="Not authorized to delete another user's series rule")
    async with httpx.AsyncClient(timeout=15.0) as client:
        await client.delete(f"{_dvr_base_url()}/api/channels/series-rules/{raw_id}/", headers=hdrs)
    if raw_id in owners:
        del owners[raw_id]
        _save_series_owners(owners)
    await _notify_timer_change("SeriesTimerCancelled", timer_id)
    return Response(status_code=204)

async def _build_enriched_recordings(session: dict) -> list:
    import shim
    uid, hdrs = session["user_id"], get_dispatcharr_headers()
    recs = await _fetch_all_recordings(hdrs)
    channels, epg_map, prog_by_id = await shim.fetch_dispatcharr_channels(session)
    chan_by_id = {c["Id"]: c for c in channels}
    now, items = datetime.now(timezone.utc), []
    for rec in recs:
        if not _is_owner(rec, uid):
            continue
        try:
            start_dt = _parse_iso(rec["start_time"])
            raw_end = (rec.get("custom_properties") or {}).get("stopped_at") or (rec.get("custom_properties") or {}).get("ended_at") or rec["end_time"]
            end_dt = _parse_iso(str(raw_end).replace(" ", "T") + ("Z" if "+" not in str(raw_end) and "Z" not in str(raw_end) else ""))
        except Exception:
            continue
        if start_dt > now:
            continue
        props = rec.get("custom_properties") or {}
        chan_id = f"live_{rec['channel']}"
        ch_obj = chan_by_id.get(chan_id) or {}
        ch_name = ch_obj.get("Name") or f"Channel {rec['channel']}"
        ch_num = ch_obj.get("ChannelNumber") or str(rec["channel"])

        matched_prog = prog_by_id.get(props.get("program_id") or "")
        if not matched_prog:
            best_ov = 0
            for p_cand in epg_map.get(chan_id, []):
                try:
                    ps, pe = _parse_iso(p_cand["StartDate"]), _parse_iso(p_cand["EndDate"])
                    ov = (min(pe, end_dt) - max(ps, start_dt)).total_seconds()
                    if ov > best_ov:
                        best_ov = ov
                        matched_prog = p_cand
                except Exception:
                    pass

        title = (props.get("title") or (matched_prog or {}).get("_RawTitle") or (matched_prog or {}).get("Name") or f"Recording #{rec['id']}").strip()
        overview = (props.get("overview") or (matched_prog or {}).get("Overview") or "").strip()
        ep_title = (props.get("episode_title") or props.get("sub_title") or (props.get("program") or {}).get("sub_title") or (matched_prog or {}).get("EpisodeTitle") or "").strip()
        genres = (matched_prog or {}).get("Genres") or []
        art_url = props.get("poster_url") or props.get("icon_url") or (matched_prog or {}).get("_IconUrl") or ch_obj.get("_LogoUrl") or ""
        is_in_progress = (start_dt <= now) and not _rec_is_finished(rec, end_dt, now)
        ticks = int((end_dt - start_dt).total_seconds() * 10_000_000)
        rec_item_id = f"rec_{rec['id']}"

        _clean_show = re.sub(r"\s*\[(?:REPEAT|NEW|LIVE|HD|4K|UHD|CC)\]", "", ((props.get("program") or {}).get("title") or title), flags=re.I).strip()
        _m_se = re.search(r"S(\d{1,2})E(\d{1,3})", str(props.get("file_name") or ""), re.I)
        _s_num = int(_m_se.group(1)) if _m_se else (matched_prog or {}).get("ParentIndexNumber")
        _e_num = int(_m_se.group(2)) if _m_se else (matched_prog or {}).get("IndexNumber")
        _has_ep_meta = bool(ep_title or _m_se)
        item = {
            "Name": ep_title if ep_title else (_clean_show if _has_ep_meta else title),
            "EpisodeTitle": ep_title or None,
            "SeriesName": _clean_show if _has_ep_meta else None,
            "ParentIndexNumber": _s_num,
            "IndexNumber": _e_num,
            "Overview": overview,
            "ServerId": SERVER_ID,
            "Id": rec_item_id,
            "Type": "Episode" if _has_ep_meta else "Recording",
            "MediaType": "Video",
            "IsFolder": False,
            "ChannelId": chan_id,
            "ChannelName": f"{ch_num} • {ch_name}" if ch_num else ch_name,
            "ChannelNumber": ch_num,
            "StartDate": rec["start_time"],
            "EndDate": rec["end_time"],
            "PremiereDate": rec["start_time"],
            "DateCreated": rec["start_time"],
            "RunTimeTicks": max(ticks, 0),
            "Status": "InProgress" if is_in_progress else "Completed",
            "Genres": genres,
            "IsLive": bool((matched_prog or {}).get("IsLive")),
            "IsNew": bool((matched_prog or {}).get("IsNew")),
            "IsSports": bool((matched_prog or {}).get("IsSports")),
            "IsMovie": bool((matched_prog or {}).get("IsMovie")),
            "IsKids": bool((matched_prog or {}).get("IsKids")),
            "IsSeries": bool((matched_prog or {}).get("IsSeries")) or not any(bool((matched_prog or {}).get(k)) for k in ("IsMovie", "IsSports", "IsKids")),
            "CanDelete": True,
            "_LogoUrl": art_url,
            "MediaSources": [{
                "Id": rec_item_id,
                "Name": f"{ch_num} • {ch_name}" if ch_num else ch_name,
                "Protocol": "Http",
                "Type": "Default",
                "Container": "ts",
                "IsInfiniteStream": is_in_progress,
                "SupportsDirectPlay": True,
                "SupportsDirectStream": True,
                "SupportsTranscoding": False,
                "MediaStreams": [
                    {"Type": "Video", "Codec": "h264", "Index": 0},
                    {"Type": "Audio", "Codec": "aac", "Index": 1}
                ]
            }],
            "MediaStreams": [
                {"Type": "Video", "Codec": "h264", "Index": 0},
                {"Type": "Audio", "Codec": "aac", "Index": 1}
            ]
        }
        if art_url:
            _rtg = "rec_live" if is_in_progress else "rec"
            item["ImageTags"] = {"Primary": _rtg}
            item["BackdropImageTags"] = [_rtg]
        if ch_obj.get("_LogoUrl"):
            item["ChannelPrimaryImageTag"] = "logo"
        att = shim.attach_user_data(uid, item)
        if is_in_progress:
            att.setdefault("UserData", {})["PlaybackPositionTicks"] = max(10_000_000, int(att.get("UserData", {}).get("PlaybackPositionTicks") or 0))
            att["UserData"]["LastPlayedDate"] = rec["start_time"]
        items.append(att)
        if not is_in_progress:
            try:
                import db
                pb_u = shim._get_pb_mem().setdefault(uid, {})
                auto_set = set(pb_u.get("__auto_cw_recs__") or [])
                if rec_item_id not in auto_set and not pb_u.get(rec_item_id, {}).get("HideFromResume"):
                    db.upsert_single_item(uid, item)
                    ws_cur = db.get_watch_state(uid, rec_item_id)
                    if not ws_cur or (not ws_cur.get("played") and int(ws_cur.get("ticks") or 0) == 0):
                        db.update_watch(uid, rec_item_id, ticks=10_000_000, played=False)
                        shim.update_user_item_state(uid, rec_item_id, {"PlaybackPositionTicks": 10_000_000, "Played": False, "LastPlayedDate": rec["end_time"]})
                    auto_set.add(rec_item_id)
                    pb_u["__auto_cw_recs__"] = sorted(auto_set)
                    shim.save_json(shim.PLAYBACK_FILE, shim._get_pb_mem())
            except Exception:
                pass
    items.sort(key=lambda x: x.get("StartDate") or "", reverse=True)
    return items

@router.get("/LiveTv/Recordings")
async def list_recordings(
    request: Request,
    StartIndex: int = Query(default=0),
    Limit: int = Query(default=100),
    IsSeries: str = Query(default=""),
    IsMovie: str = Query(default=""),
    IsSports: str = Query(default=""),
    IsKids: str = Query(default=""),
    IsInProgress: str = Query(default=""),
    Status: str = Query(default="")
):
    import shim
    session = shim.get_session(request)
    if not await user_has_dvr_access(session):
        return {"Items": [], "TotalRecordCount": 0}
    items = await _build_enriched_recordings(session)
    if IsSeries.lower() == "true":
        items = [x for x in items if x.get("IsSeries") and not x.get("IsSports") and not x.get("IsMovie") and not x.get("IsKids")]
    elif IsMovie.lower() == "true":
        items = [x for x in items if x.get("IsMovie")]
    elif IsSports.lower() == "true":
        items = [x for x in items if x.get("IsSports")]
    elif IsKids.lower() == "true":
        items = [x for x in items if x.get("IsKids")]
    if IsInProgress.lower() == "true":
        items = [x for x in items if str(x.get("Status") or "").lower() == "inprogress"]
    elif IsInProgress.lower() == "false":
        items = [x for x in items if str(x.get("Status") or "").lower() != "inprogress"]
    if Status:
        st_set = {s.strip().lower() for s in Status.split(",") if s.strip()}
        items = [x for x in items if str(x.get("Status") or "").lower() in st_set]
    return {"Items": items[StartIndex:StartIndex + Limit], "TotalRecordCount": len(items)}

async def get_single_recording(request: Request, rec_id: str):
    import shim
    session = shim.get_session(request)
    if not await user_has_dvr_access(session):
        return None
    items = await _build_enriched_recordings(session)
    return next((x for x in items if x.get("Id") == rec_id), None)

@router.delete("/LiveTv/Recordings/{rec_id}")
async def delete_recording(request: Request, rec_id: str):
    import shim
    session = shim.get_session(request)
    uid, hdrs = session["user_id"], get_dispatcharr_headers()
    raw_id = rec_id.replace("rec_", "")
    recs = await _fetch_all_recordings(hdrs)
    target = next((r for r in recs if str(r.get("id")) == str(raw_id)), None)
    if target and not _is_owner(target, uid):
        raise HTTPException(status_code=403, detail="Not authorized to delete another user's recording")
    if target:
        for prev_u in _rec_owner_set(target):
            _add_rec_owner(raw_id, prev_u)
    rem = _remove_rec_owner(raw_id, uid)
    if rem == 0:
        async with httpx.AsyncClient(timeout=15.0) as client:
            await client.post(f"{_dvr_base_url()}/api/channels/recordings/{raw_id}/stop/", headers=hdrs)
            await client.delete(f"{_dvr_base_url()}/api/channels/recordings/{raw_id}/", headers=hdrs)
    try:
        import db
        full_rid = f"rec_{raw_id}"
        with db.get_conn() as conn:
            conn.execute("DELETE FROM watch_state WHERE user_id=? AND item_id=?", (uid, full_rid))
            conn.execute("DELETE FROM items WHERE user_id=? AND id=?", (uid, full_rid))
            conn.commit()
        pb_all = shim._get_pb_mem()
        if uid in pb_all and isinstance(pb_all[uid], dict):
            pb_all[uid].pop(full_rid, None)
            if isinstance(pb_all[uid].get("__auto_cw_recs__"), list):
                pb_all[uid]["__auto_cw_recs__"] = [x for x in pb_all[uid]["__auto_cw_recs__"] if x != full_rid]
            shim.save_json(shim.PLAYBACK_FILE, pb_all)
    except Exception:
        pass
    return Response(status_code=204)

async def proxy_recording_stream(request: Request, rec_id: str):
    import shim
    try:
        session = shim.get_session(request)
    except Exception:
        session = next(iter(shim.load_json(shim.SESSIONS_FILE, {}).values()), None)
    if not session:
        raise HTTPException(status_code=401, detail="Unauthorized")
    uid, hdrs = session["user_id"], get_dispatcharr_headers()
    raw_id = rec_id.replace("rec_", "")
    recs = await _fetch_all_recordings(hdrs)
    target = next((r for r in recs if str(r.get("id")) == str(raw_id)), None)
    if target and not _is_owner(target, uid):
        raise HTTPException(status_code=403, detail="Not authorized to play another user's recording")
    url = f"{_dvr_base_url()}/api/channels/recordings/{raw_id}/file/"
    req_headers = get_dispatcharr_headers()
    if "range" in request.headers:
        req_headers["Range"] = request.headers["range"]
    client = httpx.AsyncClient(timeout=None)
    resp = await client.send(client.build_request("GET", url, headers=req_headers), stream=True)
    if resp.status_code >= 400 and target and target.get("channel"):
        await resp.aclose()
        live_url = f"{_dvr_base_url()}/live/{session['username']}/{session['password']}/{target['channel']}.ts"
        resp = await client.send(client.build_request("GET", live_url, headers={"User-Agent": "VLC/3.0.18 LibVLC/3.0.18"}), stream=True)
    resp_headers = {"X-Accel-Buffering": "no", "Cache-Control": "no-cache"}
    for h in ("content-type", "content-range", "accept-ranges"):
        if h in resp.headers:
            resp_headers[h] = resp.headers[h]
    async def iter_bytes():
        try:
            async for chunk in resp.aiter_bytes(chunk_size=65536):
                if await request.is_disconnected():
                    break
                yield chunk
        except Exception:
            pass
        finally:
            try:
                await resp.aclose()
            except Exception:
                pass
            try:
                await client.aclose()
            except Exception:
                pass
    return StreamingResponse(iter_bytes(), status_code=resp.status_code, headers=resp_headers)

async def _notify_timer_change(msg_type: str, item_id: str):
    _TIMER_MAP_CACHE["ts"] = 0
    try:
        import shim
        shim.app.state.tmap_cache = None
        shim.app.state.tmap_dict = None
        shim.app.state.chan_list_dict = None
        payload = json.dumps({"MessageType": msg_type, "Data": {"Id": item_id}})
        for ws in list(getattr(shim, "ACTIVE_WS", [])):
            try:
                await ws.send_text(payload)
            except Exception:
                pass
    except Exception:
        pass

_TIMER_MAP_CACHE = {"ts": 0, "by_user": {}}

async def get_active_timer_maps(user_id: str = ""):
    now = time.time()
    if now - _TIMER_MAP_CACHE["ts"] >= 10:
        try:
            hdrs = get_dispatcharr_headers()
            owners = _load_series_owners()
            rec_owners = _load_rec_owners()
            by_user = {}
            async with httpx.AsyncClient(timeout=8.0) as client:
                r = await client.get(f"{_dvr_base_url()}/api/channels/recordings/", headers=hdrs)
                recs = r.json() if r.status_code == 200 else []
                if isinstance(recs, dict):
                    recs = recs.get("results", [])
                now_tm = datetime.now(timezone.utc)
                for rec in recs:
                    try:
                        if _rec_is_finished(rec, _parse_iso(rec["end_time"]), now_tm):
                            continue
                    except Exception:
                        pass
                    tid = f"timer_{rec['id']}"
                    props = rec.get("custom_properties") or {}
                    for ouid in _rec_owner_set(rec, rec_owners):
                        ub = by_user.setdefault(ouid, {"by_prog": {}, "by_chan_window": [], "series_titles": {}})
                        if props.get("program_id"):
                            ub["by_prog"][props["program_id"]] = tid
                        ub["by_chan_window"].append((f"live_{rec['channel']}", rec.get("start_time", ""), rec.get("end_time", ""), tid))
                sr = await client.get(f"{_dvr_base_url()}/api/channels/series-rules/", headers=hdrs)
                rules = sr.json() if sr.status_code == 200 else []
                if isinstance(rules, dict):
                    rules = rules.get("results", [])
                for idx, rule in enumerate(rules):
                    rid = str(rule.get("id", idx))
                    props = rule.get("custom_properties") or {}
                    ouid = str(props.get("user_id") or owners.get(rid) or "")
                    if ouid and rule.get("title"):
                        ub = by_user.setdefault(ouid, {"by_prog": {}, "by_chan_window": [], "series_titles": {}})
                        ub["series_titles"][rule["title"].strip().lower()] = f"seriestimer_{rid}"
            _TIMER_MAP_CACHE.update({"ts": now, "by_user": by_user})
        except Exception:
            pass
    if user_id:
        return _TIMER_MAP_CACHE["by_user"].get(str(user_id), {"by_prog": {}, "by_chan_window": [], "series_titles": {}})
    return {"by_prog": {}, "by_chan_window": [], "series_titles": {}}

def annotate_program_timer(prog: dict, tmap: dict) -> dict:
    if not prog:
        return prog
    out = dict(prog)
    pid = out.get("Id", "")
    tid = tmap.get("by_prog", {}).get(pid)
    if not tid:
        cid, ps, pe = out.get("ChannelId", ""), out.get("StartDate", ""), out.get("EndDate", "")
        if not tmap.get("by_prog"):
            for w_cid, ws, we, w_tid in tmap.get("by_chan_window", []):
                if w_cid == cid and ws < pe and we > ps:
                    try:
                        ov = (min(_parse_iso(we), _parse_iso(pe)) - max(_parse_iso(ws), _parse_iso(ps))).total_seconds()
                        if ov > 600:
                            tid = w_tid
                            break
                    except Exception:
                        pass
    if tid:
        out["TimerId"] = tid
    stid = tmap.get("series_titles", {}).get((out.get("Name") or "").strip().lower())
    if stid:
        out["SeriesTimerId"] = stid
    return out
