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
