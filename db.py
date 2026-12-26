import sqlite3, json, os, time

DB_PATH = "/data/moonfin_cache.db"

def get_conn():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn

def init_db():
    conn = get_conn()
    conn.executescript("""
    CREATE TABLE IF NOT EXISTS items (
        user_id TEXT,
        id TEXT,
        type TEXT,
        name TEXT,
        year INTEGER,
        premiere_date TEXT,
        date_created TEXT,
        data_json TEXT,
        PRIMARY KEY (user_id, id)
    );
    CREATE INDEX IF NOT EXISTS idx_items_type ON items(user_id, type);
    CREATE INDEX IF NOT EXISTS idx_watch_user_played ON watch_state(user_id, played, last_played DESC);
    CREATE VIRTUAL TABLE IF NOT EXISTS items_fts USING fts5(
        user_id UNINDEXED,
        id UNINDEXED,
        type UNINDEXED,
        name,
        tokenize='trigram'
    );
    CREATE TABLE IF NOT EXISTS watch_state (
        user_id TEXT,
        item_id TEXT,
        ticks INTEGER DEFAULT 0,
        played INTEGER DEFAULT 0,
        last_played TEXT,
        PRIMARY KEY (user_id, item_id)
    );
    CREATE TABLE IF NOT EXISTS sync_meta (
        user_id TEXT PRIMARY KEY,
        last_sync REAL DEFAULT 0
    );
    """)
    conn.commit()
    conn.close()

def upsert_catalog(user_id: str, records: list):
    # PRESERVE_TMDB_META: keep previously matched ProviderIds & _TmdbBackdropUrl across syncs
    _prev_meta = {}
    try:
        with get_conn() as _c:
            for _r in _c.execute("SELECT id, data_json FROM items WHERE user_id=? AND data_json LIKE ?", (user_id, '%"Tmdb"%')).fetchall():
                _od = json.loads(_r[1])
                _prev_meta[_r[0]] = (_od.get('ProviderIds'), _od.get('_TmdbBackdropUrl'), _od.get('BackdropImageTags'), _od.get('Genres'), _od.get('GenreItems'))
        for _it in records:
            _pm = _prev_meta.get(_it.get('Id'))
            if _pm:
                if _pm[0]: _it.setdefault('ProviderIds', {}).update(_pm[0])
                if _pm[1]: _it['_TmdbBackdropUrl'] = _pm[1]
                if _pm[2]: _it['BackdropImageTags'] = _pm[2]
                if _pm[3]: _it['Genres'] = _pm[3]
                if _pm[4]: _it['GenreItems'] = _pm[4]
    except Exception:
        pass
    conn = get_conn()
    conn.execute("DELETE FROM items WHERE user_id = ? AND type != 'Episode'", (user_id,))
    conn.execute("DELETE FROM items_fts WHERE user_id = ? AND type != 'Episode'", (user_id,))
    conn.executemany(
        "INSERT OR REPLACE INTO items VALUES (?,?,?,?,?,?,?,?)",
        [(user_id, r["Id"], r["Type"], r.get("Name", ""), r.get("ProductionYear"),
          r.get("PremiereDate", ""), r.get("DateCreated", ""), json.dumps(r)) for r in records]
    )
    conn.executemany(
        "INSERT INTO items_fts VALUES (?,?,?,?)",
        [(user_id, r["Id"], r["Type"], r.get("Name", "")) for r in records]
    )
    conn.execute("INSERT OR REPLACE INTO sync_meta VALUES (?, ?)", (user_id, time.time()))
    conn.commit()
    try:
        conn.execute("PRAGMA wal_checkpoint(PASSIVE);")
        conn.execute("PRAGMA optimize;")
    except Exception:
        pass
    conn.close()

def search_fts(user_id: str, query: str, item_type: str = "", limit: int = 50):
    import re
    q_raw = query.strip()
    q = q_raw.replace('"', ' ')
    conn = get_conn()
    if len(q) < 3:
        sql = "SELECT data_json FROM items WHERE user_id = ? AND name LIKE ?"
        params = [user_id, f"%{q}%"]
        if item_type:
            sql += " AND type = ?"
            params.append(item_type)
        sql += " LIMIT ?"
        params.append(limit * 2)
        rows = conn.execute(sql, params).fetchall()
    else:
        sql = """
            SELECT i.data_json FROM items_fts f
            JOIN items i ON f.user_id = i.user_id AND f.id = i.id
            WHERE f.user_id = ? AND items_fts MATCH ?
        """
        params = [user_id, f'"{q}"']
        if item_type:
            sql += " AND f.type = ?"
            params.append(item_type)
        sql += " LIMIT ?"
        params.append(limit * 2)
        rows = conn.execute(sql, params).fetchall()
    conn.close()
    items = [json.loads(r["data_json"]) for r in rows]
    ql = q_raw.lower()
    def _rank(it):
        nm = (it.get("Name") or "").strip().lower()
        clean = re.sub(r"^(?:[a-z]{2,4}\s*[-:|/]\s*)", "", nm)
        clean_noyr = re.sub(r"\s*\(\d{4}\)\s*$", "", clean).strip()
        if clean == ql or clean_noyr == ql:
            return (0, len(nm), nm)
        if clean.startswith(ql) or nm.startswith(ql):
            return (1, len(nm), nm)
        if re.search(r"\b" + re.escape(ql) + r"\b", clean):
            return (2, len(nm), nm)
        return (3, len(nm), nm)
    items.sort(key=_rank)
    if len(items) < 5 and len(q_raw) >= 3:
        from difflib import SequenceMatcher
        seen_ids = {x.get("Id") for x in items if x.get("Id")}
        prefix2 = re.sub(r"[^a-z0-9]", "", ql)[:2]
        if len(prefix2) == 2:
            c2 = get_conn()
            fsql = "SELECT id, name, data_json FROM items WHERE user_id = ? AND type != 'Episode' AND lower(name) LIKE ?"
            fparams = [user_id, f"%{prefix2}%"]
            if item_type:
                fsql += " AND type = ?"
                fparams.append(item_type)
            fsql += " LIMIT 2500"
            frows = c2.execute(fsql, fparams).fetchall()
            c2.close()
            ql_clean = re.sub(r"[^a-z0-9\s]", " ", ql).strip()
            scored = []
            for fr in frows:
                if fr["id"] in seen_ids:
                    continue
                fn = (fr["name"] or "").strip().lower()
                fn_c = re.sub(r"^\s*(?:[a-z]{2,4}|4k|uhd|fhd|hd)\s*(?:[-:|/]\s*|\s+)", "", fn)
                fn_c = re.sub(r"\s*[\(\[].*?[\)\]]\s*", " ", fn_c)
                fn_c = re.sub(r"[^a-z0-9\s]", " ", fn_c).strip()
                fn_c = re.sub(r"\s+", " ", fn_c)
                if not fn_c:
                    continue
                ratio = SequenceMatcher(None, ql_clean, fn_c).ratio()
                if ratio >= 0.72:
                    scored.append((ratio, fr["data_json"]))
            scored.sort(key=lambda x: x[0], reverse=True)
            for _, dj_str in scored[:max(0, limit - len(items))]:
                items.append(json.loads(dj_str))
    return items[:limit]

def update_watch(user_id: str, item_id: str, ticks: int = None, played: bool = None):
    conn = get_conn()
    row = conn.execute("SELECT ticks, played FROM watch_state WHERE user_id=? AND item_id=?", (user_id, item_id)).fetchone()
    cur_ticks = ticks if ticks is not None else (row["ticks"] if row else 0)
    cur_played = (1 if played else 0) if played is not None else (row["played"] if row else 0)
    from datetime import datetime, timezone
    now = datetime.now(timezone.utc).isoformat()
    conn.execute("INSERT OR REPLACE INTO watch_state VALUES (?,?,?,?,?)", (user_id, item_id, cur_ticks, cur_played, now))
    conn.commit()
    conn.close()

def upsert_single_item(user_id: str, r: dict):
    conn = get_conn()
    conn.execute(
        "INSERT OR REPLACE INTO items VALUES (?,?,?,?,?,?,?,?)",
        (user_id, r["Id"], r["Type"], r.get("Name", ""), r.get("ProductionYear"),
         r.get("PremiereDate", ""), r.get("DateCreated", ""), json.dumps(r))
    )
    conn.commit()
    conn.close()

def get_item_by_id(user_id: str, item_id: str):
    conn = get_conn()
    row = conn.execute("SELECT data_json FROM items WHERE user_id=? AND id=?", (user_id, item_id)).fetchone()
    conn.close()
    return json.loads(row["data_json"]) if row else None

def get_watch_state(user_id: str, item_id: str):
    conn = get_conn()
    row = conn.execute("SELECT ticks, played, last_played FROM watch_state WHERE user_id=? AND item_id=?", (user_id, item_id)).fetchone()
    conn.close()
    return dict(row) if row else None

def get_resume_items(user_id: str, limit: int = 20):
    conn = get_conn()
    rows = conn.execute("""
        SELECT i.data_json, w.ticks, w.played, w.last_played
        FROM watch_state w
        JOIN items i ON w.user_id = i.user_id AND w.item_id = i.id
        WHERE w.user_id = ? AND w.ticks > 0 AND w.played = 0
        ORDER BY w.last_played DESC
        LIMIT ?
    """, (user_id, limit)).fetchall()
    conn.close()
    results = []
    for r in rows:
        item = json.loads(r["data_json"])
        rt = item.get("RunTimeTicks") or 0
        pct = min(100.0, round((r["ticks"] / rt) * 100, 1)) if rt > 0 else 0
        item["UserData"] = {
            "PlaybackPositionTicks": r["ticks"],
            "PlayedPercentage": pct,
            "PlayCount": 0,
            "IsFavorite": False,
            "Played": False,
            "LastPlayedDate": r["last_played"]
        }
        results.append(item)
    return results

def get_played_episodes(user_id: str, limit: int = 100):
    conn = get_conn()
    rows = conn.execute("""
        SELECT i.data_json, w.ticks, w.last_played
        FROM watch_state w
        JOIN items i ON w.user_id = i.user_id AND w.item_id = i.id
        WHERE w.user_id = ? AND i.type = 'Episode' AND w.played = 1
        ORDER BY w.last_played DESC
        LIMIT ?
    """, (user_id, limit)).fetchall()
    conn.close()
    results = []
    for r in rows:
        item = json.loads(r["data_json"])
        item["UserData"] = {
            "PlaybackPositionTicks": 0,
            "PlayCount": 1,
            "IsFavorite": False,
            "Played": True,
            "LastPlayedDate": r["last_played"]
        }
        results.append(item)
    return results

def compact_db() -> dict:
    def _tot_size():
        tot = 0
        for suf in ("", "-wal", "-shm"):
            fp = DB_PATH + suf
            if os.path.exists(fp):
                tot += os.path.getsize(fp)
        return tot
    before_b = _tot_size()
    conn = sqlite3.connect(DB_PATH, isolation_level=None)
    try:
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        try:
            conn.execute("INSERT INTO items_fts(items_fts) VALUES('optimize');")
        except Exception:
            pass
        conn.execute("VACUUM;")
        conn.execute("PRAGMA optimize;")
    finally:
        conn.close()
    after_b = _tot_size()
    return {
        "ok": True,
        "beforeMb": round(before_b / (1024 * 1024), 1),
        "afterMb": round(after_b / (1024 * 1024), 1),
        "savedMb": round(max(0, before_b - after_b) / (1024 * 1024), 1)
    }
