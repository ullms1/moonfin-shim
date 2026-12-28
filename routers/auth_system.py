"""
routers/auth_system.py - System Info, Ping, Plugins, Users & Authentication Router
"""

import uuid
import httpx
from fastapi import APIRouter, Request, Response, HTTPException, Query
import admin_ui
import dvr
import core

router = APIRouter(tags=["System & Auth"])


def _build_user_dto(username: str, user_id: str):
    return {
        "Name": username,
        "ServerId": core.SERVER_ID,
        "Id": user_id,
        "HasPassword": True,
        "HasConfiguredPassword": True,
        "HasConfiguredEasyPassword": False,
        "EnableAutoLogin": False,
        "Configuration": {
            "PlayDefaultAudioTrack": True,
            "SubtitleLanguagePreference": "eng",
            "DisplayMissingEpisodes": False,
            "GroupedFolders": [],
            "SubtitleMode": "None",
            "DisplayCollectionsView": False,
            "EnableLocalPassword": False,
            "OrderedViews": [],
            "LatestItemsExcludes": [],
            "MyMediaExcludes": [],
            "HidePlayedInLatest": True,
            "RememberAudioSelections": True,
            "RememberSubtitleSelections": False,
            "EnableNextEpisodeAutoPlay": True,
            "CastReceiverId": ""
        },
        "Policy": {
            "IsAdministrator": True,
            "IsHidden": False,
            "IsDisabled": False,
            "BlockedTags": [],
            "AllowedTags": [],
            "EnableUserPreferenceAccess": True,
            "AccessSchedules": [],
            "BlockUnratedItems": [],
            "EnableRemoteControlOfOtherUsers": False,
            "EnableSharedDeviceControl": True,
            "EnableRemoteAccess": True,
            "EnableLiveTvManagement": dvr.user_has_dvr_access_sync({"user_id": user_id, "username": username}),
            "EnableLiveTvAccess": True,
            "EnableMediaPlayback": True,
            "EnableAudioPlaybackTranscoding": True,
            "EnableVideoPlaybackTranscoding": True,
            "EnablePlaybackRemuxing": True,
            "ForceRemoteSourceTranscoding": False,
            "EnableContentDeletion": False,
            "EnableContentDeletionFromFolders": [],
            "EnableContentDownloading": True,
            "EnableSyncTranscoding": True,
            "EnableMediaConversion": True,
            "EnabledDevices": [],
            "EnableAllDevices": True,
            "EnabledChannels": [],
            "EnableAllChannels": True,
            "EnabledFolders": [],
            "EnableAllFolders": True,
            "InvalidLoginAttemptCount": 0,
            "LoginAttemptsBeforeLockout": -1,
            "MaxActiveSessions": 0,
            "EnablePublicSharing": False,
            "BlockedMediaFolders": [],
            "BlockedChannels": [],
            "RemoteClientBitrateLimit": 0,
            "AuthenticationProviderId": "Jellyfin.Server.Implementations.Users.DefaultAuthenticationProvider",
            "PasswordResetProviderId": "Jellyfin.Server.Implementations.Users.DefaultPasswordResetProvider",
            "SyncPlayAccess": "CreateAndJoinGroups"
        }
    }


@router.get("/System/Info/Public")
@router.get("/System/Info")
async def system_info(request: Request):
    return {
        "LocalAddress": core.get_public_base(request),
        "ServerName": core.get_server_name(),
        "Version": "10.11.0",
        "ProductName": "Jellyfin Server",
        "OperatingSystem": "Linux",
        "Id": core.SERVER_ID,
        "StartupWizardCompleted": True
    }


@router.get("/Plugins")
async def get_plugins(request: Request):
    return [
        {
            "Name": "Open Subtitles",
            "Version": "20.0.0.0",
            "Description": "Search and download subtitles via Moonfin Shim",
            "Id": "4b9ed42f-5185-48b5-9803-6ff2989014c4",
            "CanUninstall": False,
            "HasImage": False,
            "Status": "Active"
        },
        {
            "Name": "Moonfin",
            "Version": "3.1.1.0",
            "Description": "Moonfin Server Plugin",
            "Id": "8a1b2c3d-4e5f-6789-abcd-ef0123456789",
            "CanUninstall": False,
            "HasImage": False,
            "Status": "Active"
        }
    ]


@router.get("/Localization/Options")
async def get_localization_options(request: Request):
    return [
        {"Name": "English", "Value": "eng"},
        {"Name": "Spanish", "Value": "spa"},
        {"Name": "French", "Value": "fre"},
        {"Name": "German", "Value": "ger"},
        {"Name": "Italian", "Value": "ita"},
        {"Name": "Portuguese", "Value": "por"},
        {"Name": "Japanese", "Value": "jpn"},
        {"Name": "Korean", "Value": "kor"}
    ]


@router.get("/System/Ping")
@router.post("/System/Ping")
async def system_ping():
    return Response(content="Jellyfin Server", media_type="text/plain")


@router.get("/Branding/Configuration")
async def branding_config():
    return {"LoginDisclaimer": "", "CustomCss": "", "SplashscreenEnabled": False}


@router.get("/System/Configuration/encoding")
async def encoding_config():
    return {"EnableHardwareEncoding": False}


@router.post("/Sessions/Capabilities")
@router.post("/Sessions/Capabilities/Full")
@router.post("/ClientLog/Document")
async def empty_ok():
    return Response(status_code=204)


@router.get("/Users/Public")
async def users_public():
    return []


@router.get("/Users/Me")
@router.get("/Users/{user_id}")
async def get_user(request: Request, user_id: str = "me"):
    session = core.get_session(request)
    return _build_user_dto(session["username"], session["user_id"])


@router.post("/Users/AuthenticateByName")
async def authenticate_by_name(request: Request):
    try:
        body = await request.json()
    except Exception:
        body = dict(await request.form())
    username = (body.get("Username") or body.get("username") or request.query_params.get("Username") or "").strip()
    password = body.get("Pw") or body.get("Password") or body.get("password") or request.query_params.get("Pw") or ""

    disp_url = core.get_dispatcharr_url()
    async with httpx.AsyncClient() as client:
        resp = await client.get(
            f"{disp_url}/player_api.php",
            params={"username": username, "password": password}
        )
        if resp.status_code != 200:
            raise HTTPException(status_code=401, detail="Dispatcharr unreachable")

        xc_data = resp.json()
        if xc_data.get("user_info", {}).get("auth") != 1:
            raise HTTPException(status_code=401, detail="Invalid credentials")

    user_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"dispatcharr-{username}"))
    token = uuid.uuid4().hex

    sessions = core.load_json(core.SESSIONS_FILE)
    sessions[token] = {
        "user_id": user_id,
        "username": username,
        "password": password
    }
    core.save_json(core.SESSIONS_FILE, sessions)

    user_dto = _build_user_dto(username, user_id)
    return {
        "User": user_dto,
        "AccessToken": token,
        "ServerId": core.SERVER_ID
    }


@router.get("/Users/{user_id}/Views")
@router.get("/DisplayPreferences/{dp_id}")
@router.post("/DisplayPreferences/{dp_id}")
async def get_display_preferences(request: Request, dp_id: str = "default", userId: str = Query(default=""), client: str = Query(default="emby")):
    session = core.get_session(request)
    uid = userId or session["user_id"]
    res = admin_ui.resolve_settings_for_user(uid, "tv")
    order_list = res.get("homeRowOrder") or ["resume", "livetv", "smalllibrarytiles", "recentlyreleased"]
    custom = {f"homesection{i}": rtype for i, rtype in enumerate(order_list[:15])}
    return {
        "Id": dp_id,
        "SortBy": "SortName",
        "SortOrder": "Ascending",
        "RememberIndexing": False,
        "PrimaryImageHeight": 250,
        "PrimaryImageWidth": 250,
        "CustomPrefs": custom,
        "ScrollDirection": "Horizontal",
        "ShowBackdrop": True,
        "RememberSorting": False,
        "ShowSidebar": False,
        "Client": client
    }