import os
import httpx
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

app = FastAPI(title="Game Server Controller", version="0.1.0")
TOKEN = os.getenv("INTERNAL_API_TOKEN", "")
SERVER_URLS = [
    os.getenv("GAME_SERVER_1_URL", "").rstrip("/"),
    os.getenv("GAME_SERVER_2_URL", "").rstrip("/"),
    os.getenv("GAME_SERVER_3_URL", "").rstrip("/"),
]
SERVER_URLS = [url for url in SERVER_URLS if url]

def authorize(value: str | None):
    if not TOKEN:
        raise HTTPException(503, "INTERNAL_API_TOKEN is not configured")
    if value != f"Bearer {TOKEN}":
        raise HTTPException(401, "Unauthorized")

class AllocateRequest(BaseModel):
    game_id: str = Field(min_length=1, max_length=100)
    player_limit: int = Field(default=20, ge=1, le=100)

class PlayerRequest(BaseModel):
    player_id: str = Field(min_length=1, max_length=100)

async def get_workers():
    workers = []
    async with httpx.AsyncClient(timeout=3.0) as client:
        for url in SERVER_URLS:
            try:
                response = await client.get(f"{url}/status")
                response.raise_for_status()
                data = response.json()
                workers.append({"url": url, "active_sessions": data.get("active_sessions", 0), "healthy": True})
            except (httpx.HTTPError, ValueError):
                workers.append({"url": url, "active_sessions": 10**9, "healthy": False})
    return workers

@app.get("/")
def root():
    return {"service": "Game Server Controller", "workers_configured": len(SERVER_URLS)}

@app.get("/health")
async def health():
    workers = await get_workers()
    return {"status": "ok" if any(w["healthy"] for w in workers) else "degraded", "workers": workers}

@app.post("/allocate")
async def allocate(body: AllocateRequest, authorization: str | None = Header(default=None)):
    authorize(authorization)
    workers = await get_workers()
    available = [w for w in workers if w["healthy"] and w["active_sessions"] < 100]
    if not available:
        raise HTTPException(503, "No healthy game servers available")
    chosen = min(available, key=lambda w: w["active_sessions"])
    async with httpx.AsyncClient(timeout=5.0) as client:
        response = await client.post(
            f"{chosen['url']}/sessions",
            headers={"Authorization": f"Bearer {TOKEN}"},
            json=body.model_dump()
        )
    if response.status_code >= 400:
        raise HTTPException(response.status_code, response.text[:300])
    return {"allocated_server": chosen["url"], "session": response.json()}

@app.get("/servers")
async def servers(authorization: str | None = Header(default=None)):
    authorize(authorization)
    return {"servers": await get_workers()}


@app.post("/test-allocation")
async def test_allocation(authorization: str | None = Header(default=None)):
    """Create a short-lived test session on the least-loaded healthy worker, then remove it."""
    authorize(authorization)
    workers = await get_workers()
    available = [w for w in workers if w["healthy"] and w["active_sessions"] < 100]
    if not available:
        raise HTTPException(503, "No healthy game servers available")
    chosen = min(available, key=lambda w: w["active_sessions"])
    session_id = None
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            response = await client.post(
                f"{chosen['url']}/sessions",
                headers={"Authorization": f"Bearer {TOKEN}"},
                json={"game_id": "allocation-health-test", "player_limit": 1},
            )
            response.raise_for_status()
            session = response.json()
            session_id = session.get("session_id")
            if not session_id:
                raise HTTPException(502, "Worker did not return a session_id")
            cleanup = await client.delete(
                f"{chosen['url']}/sessions/{session_id}",
                headers={"Authorization": f"Bearer {TOKEN}"},
            )
            cleanup.raise_for_status()
        return {
            "status": "ok",
            "allocation_test": "passed",
            "allocated_server": chosen["url"],
            "session_created": True,
            "test_session_cleaned_up": True,
        }
    except httpx.HTTPError as exc:
        if session_id:
            try:
                async with httpx.AsyncClient(timeout=3.0) as client:
                    await client.delete(
                        f"{chosen['url']}/sessions/{session_id}",
                        headers={"Authorization": f"Bearer {TOKEN}"},
                    )
            except httpx.HTTPError:
                pass
        raise HTTPException(502, f"Allocation test failed: {type(exc).__name__}")


# Prototype registry: this is in-memory and resets when the controller restarts.
session_registry: dict[str, dict] = {}

@app.post("/sessions")
async def create_managed_session(body: AllocateRequest, authorization: str | None = Header(default=None)):
    authorize(authorization)
    workers = await get_workers()
    available = [w for w in workers if w["healthy"] and w["active_sessions"] < 100]
    if not available:
        raise HTTPException(503, "No healthy game servers available")
    chosen = min(available, key=lambda w: w["active_sessions"])
    async with httpx.AsyncClient(timeout=5.0) as client:
        response = await client.post(
            f"{chosen['url']}/sessions",
            headers={"Authorization": f"Bearer {TOKEN}"},
            json=body.model_dump(),
        )
    if response.status_code >= 400:
        raise HTTPException(response.status_code, response.text[:300])
    session = response.json()
    session_id = session.get("session_id")
    if not session_id:
        raise HTTPException(502, "Worker did not return a session ID")
    session_registry[session_id] = {
        "session_id": session_id,
        "game_id": body.game_id,
        "player_limit": body.player_limit,
        "server_url": chosen["url"],
    }
    return {"status": "created", **session_registry[session_id]}

@app.get("/sessions")
async def list_managed_sessions(authorization: str | None = Header(default=None)):
    authorize(authorization)
    return {"sessions": list(session_registry.values()), "count": len(session_registry)}

async def forward_session_action(session_id: str, action: str, player_id: str):
    session = session_registry.get(session_id)
    if session is None:
        raise HTTPException(404, "Session not found in controller registry")
    async with httpx.AsyncClient(timeout=5.0) as client:
        response = await client.post(
            f"{session['server_url']}/sessions/{session_id}/{action}",
            headers={"Authorization": f"Bearer {TOKEN}"},
            json={"player_id": player_id},
        )
    if response.status_code >= 400:
        raise HTTPException(response.status_code, response.text[:300])
    return response.json()

@app.post("/sessions/{session_id}/join")
async def join_managed_session(session_id: str, body: PlayerRequest, authorization: str | None = Header(default=None)):
    authorize(authorization)
    result = await forward_session_action(session_id, "join", body.player_id)
    return {"session_id": session_id, **result}

@app.post("/sessions/{session_id}/leave")
async def leave_managed_session(session_id: str, body: PlayerRequest, authorization: str | None = Header(default=None)):
    authorize(authorization)
    result = await forward_session_action(session_id, "leave", body.player_id)
    return {"session_id": session_id, **result}

@app.delete("/sessions/{session_id}")
async def delete_managed_session(session_id: str, authorization: str | None = Header(default=None)):
    authorize(authorization)
    session = session_registry.get(session_id)
    if session is None:
        raise HTTPException(404, "Session not found in controller registry")
    async with httpx.AsyncClient(timeout=5.0) as client:
        response = await client.delete(
            f"{session['server_url']}/sessions/{session_id}",
            headers={"Authorization": f"Bearer {TOKEN}"},
        )
    if response.status_code >= 400:
        raise HTTPException(response.status_code, response.text[:300])
    session_registry.pop(session_id, None)
    return {"deleted": True, "session_id": session_id}


# Google Drive account connection and encrypted token storage.
# Drive files themselves are not copied or duplicated by this module.
import json
import secrets
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode

import psycopg
from cryptography.fernet import Fernet, InvalidToken
from fastapi.responses import RedirectResponse
from google.auth.transport.requests import Request as GoogleAuthRequest
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import Flow
from googleapiclient.discovery import build

DATABASE_URL = os.getenv("DATABASE_URL", "")
GOOGLE_CLIENT_ID = os.getenv("GOOGLE_CLIENT_ID", "")
GOOGLE_CLIENT_SECRET = os.getenv("GOOGLE_CLIENT_SECRET", "")
GOOGLE_REDIRECT_URI = os.getenv(
    "GOOGLE_REDIRECT_URI",
    "https://game-server-controller.onrender.com/google/oauth/callback",
)
TOKEN_ENCRYPTION_KEY = os.getenv("TOKEN_ENCRYPTION_KEY", "")
GOOGLE_SCOPES = [
    "https://www.googleapis.com/auth/drive.file",
    "https://www.googleapis.com/auth/drive.metadata.readonly",
]

def db_connect():
    if not DATABASE_URL:
        raise HTTPException(503, "DATABASE_URL is not configured")
    return psycopg.connect(DATABASE_URL, connect_timeout=10)

def token_cipher():
    if not TOKEN_ENCRYPTION_KEY:
        raise HTTPException(503, "TOKEN_ENCRYPTION_KEY is not configured")
    try:
        return Fernet(TOKEN_ENCRYPTION_KEY.encode("utf-8"))
    except (ValueError, TypeError):
        raise HTTPException(503, "TOKEN_ENCRYPTION_KEY is invalid; generate a Fernet key")

def ensure_drive_tables():
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS google_drive_accounts (
                    slot SMALLINT PRIMARY KEY CHECK (slot BETWEEN 1 AND 3),
                    email TEXT NOT NULL,
                    encrypted_credentials TEXT NOT NULL,
                    connected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS google_oauth_states (
                    state TEXT PRIMARY KEY,
                    slot SMALLINT NOT NULL CHECK (slot BETWEEN 1 AND 3),
                    expires_at TIMESTAMPTZ NOT NULL
                )
            """)
            cur.execute("ALTER TABLE google_oauth_states ADD COLUMN IF NOT EXISTS code_verifier TEXT")
            cur.execute("DELETE FROM google_oauth_states WHERE expires_at < NOW()")
        conn.commit()

@app.on_event("startup")
def initialize_drive_storage():
    # Keep the game-server API usable while storage setup is incomplete.
    if DATABASE_URL:
        ensure_drive_tables()

def google_flow(state=None, code_verifier=None):
    if not GOOGLE_CLIENT_ID or not GOOGLE_CLIENT_SECRET or not GOOGLE_REDIRECT_URI:
        raise HTTPException(503, "Google OAuth environment variables are incomplete")
    client_config = {
        "web": {
            "client_id": GOOGLE_CLIENT_ID,
            "client_secret": GOOGLE_CLIENT_SECRET,
            "auth_uri": "https://accounts.google.com/o/oauth2/auth",
            "token_uri": "https://oauth2.googleapis.com/token",
            "redirect_uris": [GOOGLE_REDIRECT_URI],
        }
    }
    flow = Flow.from_client_config(
        client_config,
        scopes=GOOGLE_SCOPES,
        state=state,
        redirect_uri=GOOGLE_REDIRECT_URI,
        code_verifier=code_verifier,
    )
    return flow

@app.post("/google/connect/{slot}")
def begin_google_connection(slot: int, authorization: str | None = Header(default=None)):
    authorize(authorization)
    if slot not in (1, 2, 3):
        raise HTTPException(400, "Drive slot must be 1, 2, or 3")
    ensure_drive_tables()
    state = secrets.token_urlsafe(32)
    code_verifier = secrets.token_urlsafe(64)
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO google_oauth_states(state, slot, expires_at, code_verifier) VALUES (%s, %s, %s, %s)",
                (state, slot, datetime.now(timezone.utc) + timedelta(minutes=10), code_verifier),
            )
        conn.commit()
    flow = google_flow(state=state, code_verifier=code_verifier)
    auth_url, _ = flow.authorization_url(
        access_type="offline",
        include_granted_scopes="true",
        prompt="consent",
    )
    return {"slot": slot, "authorization_url": auth_url, "expires_in_minutes": 10}

@app.get("/google/oauth/callback")
def google_oauth_callback(state: str, code: str, error: str | None = None):
    if error:
        raise HTTPException(400, f"Google authorization was not completed: {error}")
    ensure_drive_tables()
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT slot, code_verifier FROM google_oauth_states WHERE state = %s AND expires_at > NOW()",
                (state,),
            )
            row = cur.fetchone()
            if not row:
                raise HTTPException(400, "OAuth state is invalid or expired; start the connection again")
            slot, code_verifier = row
            cur.execute("DELETE FROM google_oauth_states WHERE state = %s", (state,))
        conn.commit()

    if not code_verifier:
        raise HTTPException(400, "OAuth verification data is missing; start the Google connection again")
    flow = google_flow(state=state, code_verifier=code_verifier)
    try:
        flow.fetch_token(code=code)
        credentials = flow.credentials
        drive = build("drive", "v3", credentials=credentials, cache_discovery=False)
        about = drive.about().get(fields="user(emailAddress),storageQuota").execute()
        email = (about.get("user") or {}).get("emailAddress")
        if not email:
            raise HTTPException(502, "Google did not return the account email")
        encrypted = token_cipher().encrypt(credentials.to_json().encode("utf-8")).decode("utf-8")
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(502, f"Google account connection failed: {type(exc).__name__}")

    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO google_drive_accounts(slot, email, encrypted_credentials)
                VALUES (%s, %s, %s)
                ON CONFLICT (slot) DO UPDATE SET
                    email = EXCLUDED.email,
                    encrypted_credentials = EXCLUDED.encrypted_credentials,
                    updated_at = NOW()
            """, (slot, email, encrypted))
        conn.commit()
    return {
        "status": "connected",
        "slot": slot,
        "account": email,
        "message": "Google Drive account connected. You may close this page.",
    }

@app.get("/google/accounts")
def google_accounts(authorization: str | None = Header(default=None)):
    authorize(authorization)
    ensure_drive_tables()
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT slot, email, connected_at FROM google_drive_accounts ORDER BY slot"
            )
            rows = cur.fetchall()
    connected = [
        {"slot": row[0], "email": row[1], "connected_at": row[2].isoformat()}
        for row in rows
    ]
    connected_slots = {item["slot"] for item in connected}
    return {
        "accounts": connected,
        "connected_count": len(connected),
        "remaining_slots": [slot for slot in (1, 2, 3) if slot not in connected_slots],
    }

def get_google_credentials(slot: int):
    ensure_drive_tables()
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT encrypted_credentials FROM google_drive_accounts WHERE slot = %s",
                (slot,),
            )
            row = cur.fetchone()
    if not row:
        raise HTTPException(404, f"Google Drive slot {slot} is not connected")
    try:
        raw = token_cipher().decrypt(row[0].encode("utf-8")).decode("utf-8")
        credentials = Credentials.from_authorized_user_info(json.loads(raw), GOOGLE_SCOPES)
        if credentials.expired and credentials.refresh_token:
            credentials.refresh(GoogleAuthRequest())
            encrypted = token_cipher().encrypt(credentials.to_json().encode("utf-8")).decode("utf-8")
            with db_connect() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "UPDATE google_drive_accounts SET encrypted_credentials = %s, updated_at = NOW() WHERE slot = %s",
                        (encrypted, slot),
                    )
                conn.commit()
        return credentials
    except (InvalidToken, ValueError, TypeError):
        raise HTTPException(500, "Stored Google credentials could not be decrypted; reconnect this Drive")
