"""
core.py - Shared Constants, Configuration & Session Management
"""

import os
import re
import json
import socket
from fastapi import Request, HTTPException
import admin_ui

SERVER_ID = "d15047c4-0000-4000-8000-000000000001"
LIVETV_VIEW_ID = "d15047c4-11b3-4000-8000-000000000002"
MOVIES_VIEW_ID = "d15047c4-00b1-4000-8000-000000000003"
SERIES_VIEW_ID = "d15047c4-53b1-4000-8000-000000000004"

SESSIONS_FILE = "/data/sessions.json"
PLAYBACK_FILE = "/data/user_playback_state.json"


def get_dispatcharr_url() -> str:
    try:
        g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, {})
        if g.get("dispatcharrUrl"):
            return g["dispatcharrUrl"].strip().rstrip("/")
    except Exception:
        pass
    return (os.getenv("DISPATCHARR_URL") or "http://192.168.0.200:9000").strip().rstrip("/")


def load_json(path):
    if os.path.exists(path):
        try:
            with open(path, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return {}
    return {}


def save_json(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)


def extract_token(request: Request):
    token = request.headers.get("x-emby-token") or request.headers.get("x-mediabrowser-token")
    if not token:
        auth = request.headers.get("x-emby-authorization") or request.headers.get("authorization") or ""
        match = re.search(r'Token="([^"]+)"', auth, re.I)
        if match:
            token = match.group(1)
    if not token:
        token = request.query_params.get("api_key") or request.query_params.get("ApiKey")
    return token


def get_session(request: Request):
    sessions = load_json(SESSIONS_FILE)
    token = extract_token(request)
    session = sessions.get(token)
    if not session:
        if sessions:
            return list(sessions.values())[-1]
        raise HTTPException(status_code=401, detail="Unauthorized")
    return session


def get_server_name() -> str:
    try:
        g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, {})
        if g.get("serverName"):
            return g["serverName"].strip()
    except Exception:
        pass
    return (os.getenv("SERVER_NAME") or "Moonfin Dispatcharr").strip()


def get_server_broadcast_url() -> str:
    try:
        g = admin_ui.load_json(admin_ui.ADMIN_CONFIG_FILE, {})
        if g.get("serverPublicUrl"):
            return g["serverPublicUrl"].strip().rstrip("/")
    except Exception:
        pass
    env_u = (os.getenv("SHIM_PUBLIC_URL") or "").strip().rstrip("/")
    if env_u:
        return env_u
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        local_ip = s.getsockname()[0]
        s.close()
        return f"http://{local_ip}:8097"
    except Exception:
        return "http://localhost:8097"


def get_public_base(request: Request) -> str:
    env_pub = (os.getenv("SHIM_PUBLIC_URL") or "").strip().rstrip("/")
    if not admin_ui.is_lan_request(request):
        host = (request.headers.get("x-forwarded-host") or request.headers.get("host") or "").split(",")[0].strip()
        xf_proto = (request.headers.get("x-forwarded-proto") or "").split(",")[0].strip().lower()
        if host:
            h_only = host.split(":")[0].lower()
            is_ip_or_local = h_only.replace(".", "").isdigit() or h_only.endswith((".local", ".lan", ".internal")) or h_only == "localhost"
            proto = xf_proto if xf_proto in ("http", "https") else ("http" if is_ip_or_local else "https")
            return f"{proto}://{host}".rstrip("/")
        if env_pub:
            return env_pub
    return env_pub or "http://192.168.0.200:8097"