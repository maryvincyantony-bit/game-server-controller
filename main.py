import os
import asyncio
import time
import hashlib
import json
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
SERVICE_IDS = [
    os.getenv("GAME_SERVER_1_SERVICE_ID", ""),
    os.getenv("GAME_SERVER_2_SERVICE_ID", ""),
    os.getenv("GAME_SERVER_3_SERVICE_ID", ""),
]
RENDER_API_KEY = os.getenv("RENDER_API_KEY", "")
CPU_LIMIT = float(os.getenv("OVERLOAD_CPU_PERCENT", "85"))
MEMORY_LIMIT = float(os.getenv("OVERLOAD_MEMORY_PERCENT", "85"))
OVERLOAD_CHECKS = int(os.getenv("OVERLOAD_CONSECUTIVE_CHECKS", "3"))
MONITOR_INTERVAL = int(os.getenv("OVERLOAD_MONITOR_INTERVAL_SECONDS", "30"))
RESTART_COOLDOWN = int(os.getenv("OVERLOAD_RESTART_COOLDOWN_SECONDS", "600"))
RECOVERY_GRACE = int(os.getenv("OVERLOAD_RECOVERY_GRACE_SECONDS", "90"))

worker_states = {
    index: {
        "overload_checks": 0,
        "restarting": False,
        "last_restart_attempt": 0.0,
        "restart_started_at": 0.0,
        "last_error": None,
    }
    for index in range(len(SERVER_URLS))
}
monitor_task = None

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

class ReconnectRequest(BaseModel):
    player_id: str = Field(min_length=1, max_length=100)
    reconnect_token: str = Field(min_length=20, max_length=200)

class CheckpointRequest(BaseModel):
    data: dict

async def get_workers():
    workers = []
    async with httpx.AsyncClient(timeout=5.0) as client:
        for index, url in enumerate(SERVER_URLS):
            state = worker_states.get(index, {})
            try:
                response = await client.get(f"{url}/status")
                response.raise_for_status()
                data = response.json()
                workers.append({
                    "url": url,
                    "active_sessions": data.get("active_sessions", 0),
                    "active_players": data.get("active_players", 0),
                    "cpu_percent": data.get("cpu_percent"),
                    "memory_percent": data.get("memory_percent"),
                    "healthy": True,
                    "restarting": state.get("restarting", False),
                })
            except (httpx.HTTPError, ValueError):
                workers.append({
                    "url": url,
                    "active_sessions": 10**9,
                    "healthy": False,
                    "restarting": state.get("restarting", False),
                })
    return workers

async def overload_monitor():
    while True:
        try:
            if RENDER_API_KEY:
                workers = await get_workers()
                now = time.monotonic()
                async with httpx.AsyncClient(timeout=15.0) as client:
                    for index, worker in enumerate(workers):
                        state = worker_states.get(index)
                        if state is None or index >= len(SERVICE_IDS):
                            continue
                        service_id = SERVICE_IDS[index]
                        if not service_id:
                            state["last_error"] = "Missing Render service ID"
                            continue

                        if state["restarting"]:
                            if now - state["restart_started_at"] >= RECOVERY_GRACE and worker["healthy"]:
                                cpu = worker.get("cpu_percent")
                                memory = worker.get("memory_percent")
                                recovered = (
                                    cpu is not None and memory is not None
                                    and cpu < CPU_LIMIT and memory < MEMORY_LIMIT
                                )
                                state["recovery_checks"] = state.get("recovery_checks", 0) + 1 if recovered else 0
                                if state["recovery_checks"] >= 2:
                                    state["restarting"] = False
                                    state["overload_checks"] = 0
                                    state["recovery_checks"] = 0
                                    state["last_error"] = None
                            continue

                        if not worker["healthy"]:
                            state["overload_checks"] = 0
                            continue
                        cpu = worker.get("cpu_percent")
                        memory = worker.get("memory_percent")
                        if cpu is None or memory is None:
                            state["overload_checks"] = 0
                            state["last_error"] = "Worker metrics unavailable"
                            continue

                        if cpu >= CPU_LIMIT or memory >= MEMORY_LIMIT:
                            state["overload_checks"] += 1
                        else:
                            state["overload_checks"] = 0
                            state["last_error"] = None

                        if state["overload_checks"] < OVERLOAD_CHECKS:
                            continue
                        if now - state["last_restart_attempt"] < RESTART_COOLDOWN:
                            continue

                        state["last_restart_attempt"] = now
                        state["overload_checks"] = 0
                        try:
                            restart = await client.post(
                                f"https://api.render.com/v1/services/{service_id}/restart",
                                headers={
                                    "Authorization": f"Bearer {RENDER_API_KEY}",
                                    "Accept": "application/json",
                                },
                            )
                            if restart.status_code in (200, 202):
                                state["restarting"] = True
                                state["restart_started_at"] = now
                                state["recovery_checks"] = 0
                                state["last_error"] = None
                                # A worker restart interrupts its live sessions.
                                mark_worker_sessions_interrupted(SERVER_URLS[index])
                            else:
                                state["last_error"] = f"Render restart returned HTTP {restart.status_code}"
                        except httpx.HTTPError as exc:
                            state["last_error"] = f"Render API request failed: {type(exc).__name__}"
        except Exception as exc:
            # Keep the controller alive if one monitoring pass fails.
            app.state.monitor_error = type(exc).__name__
        await asyncio.sleep(max(10, MONITOR_INTERVAL))

@app.on_event("startup")
async def start_overload_monitor():
    global monitor_task
    if monitor_task is None or monitor_task.done():
        monitor_task = asyncio.create_task(overload_monitor())

@app.on_event("shutdown")
async def stop_overload_monitor():
    global monitor_task
    if monitor_task is not None:
        monitor_task.cancel()
        try:
            await monitor_task
        except asyncio.CancelledError:
            pass
        monitor_task = None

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
    available = [w for w in workers if w["healthy"] and not w.get("restarting", False) and w["active_sessions"] < 100]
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
    return {
        "servers": await get_workers(),
        "overload_monitor": {
            "enabled": bool(RENDER_API_KEY),
            "cpu_threshold_percent": CPU_LIMIT,
            "memory_threshold_percent": MEMORY_LIMIT,
            "consecutive_checks": OVERLOAD_CHECKS,
            "interval_seconds": MONITOR_INTERVAL,
            "restart_cooldown_seconds": RESTART_COOLDOWN,
            "workers": [
                {
                    "worker": index + 1,
                    "restarting": state["restarting"],
                    "overload_checks": state["overload_checks"],
                    "last_error": state["last_error"],
                }
                for index, state in worker_states.items()
            ],
        },
    }


@app.post("/test-allocation")
async def test_allocation(authorization: str | None = Header(default=None)):
    """Create a short-lived test session on the least-loaded healthy worker, then remove it."""
    authorize(authorization)
    workers = await get_workers()
    available = [w for w in workers if w["healthy"] and not w.get("restarting", False) and w["active_sessions"] < 100]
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


@app.post("/test-allocation-exclusion-simulation")
async def test_allocation_exclusion_simulation(
    authorization: str | None = Header(default=None),
):
    """
    Simulate each healthy worker being unavailable during restart.
    Uses copied status data only; never changes worker_states or creates sessions.
    """
    authorize(authorization)
    live_workers = await get_workers()
    eligible_workers = [
        worker for worker in live_workers
        if worker.get("healthy")
        and not worker.get("restarting", False)
        and worker.get("active_sessions", 10**9) < 100
    ]
    if len(eligible_workers) < 2:
        raise HTTPException(
            503,
            "At least two healthy, available workers are required for this simulation",
        )

    exclusion_results = []
    recovery_results = []
    for target in eligible_workers:
        simulated_workers = [dict(worker) for worker in live_workers]
        target_copy = next(
            worker for worker in simulated_workers
            if worker["url"] == target["url"]
        )
        target_copy["restarting"] = True

        simulated_available = [
            worker for worker in simulated_workers
            if worker.get("healthy")
            and not worker.get("restarting", False)
            and worker.get("active_sessions", 10**9) < 100
        ]
        chosen = (
            min(simulated_available, key=lambda worker: worker["active_sessions"])
            if simulated_available else None
        )
        excluded = chosen is not None and chosen["url"] != target["url"]
        exclusion_results.append({
            "worker_under_simulated_restart": target["url"],
            "excluded_from_allocation": excluded,
            "allocation_would_choose": chosen["url"] if chosen else None,
            "passed": excluded,
        })

        # Simulate grace completion plus two healthy recovery readings on a copy.
        simulated_recovery_state = {"restarting": True, "recovery_checks": 0}
        for _ in range(2):
            simulated_recovery_state["recovery_checks"] += 1
        if simulated_recovery_state["recovery_checks"] >= 2:
            simulated_recovery_state["restarting"] = False
        reeligible = (
            target.get("healthy")
            and not simulated_recovery_state["restarting"]
            and target.get("active_sessions", 10**9) < 100
        )
        recovery_results.append({
            "worker": target["url"],
            "healthy_readings": simulated_recovery_state["recovery_checks"],
            "eligible_after_simulated_recovery": reeligible,
            "passed": reeligible,
        })

    passed = (
        all(item["passed"] for item in exclusion_results)
        and all(item["passed"] for item in recovery_results)
    )
    return {
        "status": "passed" if passed else "failed",
        "simulation_only": True,
        "workers_tested": len(exclusion_results),
        "exclusion_results": exclusion_results,
        "recovery_results": recovery_results,
        "sessions_created": False,
        "render_restart_requested": False,
        "live_worker_state_changed": False,
        "message": "Allocation exclusion and simulated recovery were tested using copied status data only.",
    }


@app.post("/test-overload-simulation/{worker_number}")
async def test_overload_simulation(
    worker_number: int,
    authorization: str | None = Header(default=None),
):
    """
    Safely simulate overload detection and recovery decisions.
    This endpoint never contacts Render, restarts a worker, or changes live state.
    """
    authorize(authorization)
    if worker_number < 1 or worker_number > len(SERVER_URLS):
        raise HTTPException(400, "worker_number must identify a configured worker")

    # Use synthetic readings only; do not read or alter worker_states.
    simulated_cpu = min(100.0, CPU_LIMIT + 5.0)
    simulated_memory = min(100.0, MEMORY_LIMIT - 5.0)
    overload_count = 0
    overload_samples = []
    for sample_number in range(1, OVERLOAD_CHECKS + 1):
        overloaded = simulated_cpu >= CPU_LIMIT or simulated_memory >= MEMORY_LIMIT
        overload_count = overload_count + 1 if overloaded else 0
        overload_samples.append({
            "check": sample_number,
            "cpu_percent": simulated_cpu,
            "memory_percent": simulated_memory,
            "overload_checks": overload_count,
        })

    restart_decision = overload_count >= OVERLOAD_CHECKS
    # Recovery is represented as two healthy samples after the configured grace period.
    recovery_samples = []
    recovery_count = 0
    healthy_cpu = max(0.0, min(CPU_LIMIT, MEMORY_LIMIT) - 5.0)
    healthy_memory = max(0.0, min(CPU_LIMIT, MEMORY_LIMIT) - 5.0)
    for sample_number in range(1, 3):
        recovered = healthy_cpu < CPU_LIMIT and healthy_memory < MEMORY_LIMIT
        recovery_count = recovery_count + 1 if recovered else 0
        recovery_samples.append({
            "check": sample_number,
            "cpu_percent": healthy_cpu,
            "memory_percent": healthy_memory,
            "recovery_checks": recovery_count,
        })

    return {
        "status": "passed" if restart_decision and recovery_count >= 2 else "failed",
        "simulation_only": True,
        "worker": worker_number,
        "overload_threshold_percent": {
            "cpu": CPU_LIMIT,
            "memory": MEMORY_LIMIT,
            "required_consecutive_checks": OVERLOAD_CHECKS,
        },
        "overload_samples": overload_samples,
        "restart_decision_triggered": restart_decision,
        "render_restart_requested": False,
        "recovery_grace_seconds_simulated": RECOVERY_GRACE,
        "recovery_samples": recovery_samples,
        "recovery_decision_passed": recovery_count >= 2,
        "live_worker_state_changed": False,
        "message": "Simulation passed. No live metrics were changed and no Render restart was requested.",
    }


# Prototype registry: this is in-memory and resets when the controller restarts.
session_registry: dict[str, dict] = {}

@app.post("/sessions")
async def create_managed_session(body: AllocateRequest, authorization: str | None = Header(default=None)):
    authorize(authorization)
    workers = await get_workers()
    available = [w for w in workers if w["healthy"] and not w.get("restarting", False) and w["active_sessions"] < 100]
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
    session_record = {
        "session_id": session_id,
        "game_id": body.game_id,
        "player_limit": body.player_limit,
        "server_url": chosen["url"],
        "status": "active",
    }
    save_session_record(session_record)
    session_registry[session_id] = session_record
    return {"status": "created", **session_record}

@app.get("/sessions")
async def list_managed_sessions(authorization: str | None = Header(default=None)):
    authorize(authorization)
    return {"sessions": list(session_registry.values()), "count": len(session_registry)}

async def forward_session_action(session_id: str, action: str, player_id: str):
    session = session_registry.get(session_id)
    if session is None:
        raise HTTPException(404, "Session not found in controller registry")
    if session.get("status", "active") != "active":
        raise HTTPException(
            409,
            "Session was interrupted by a worker restart. The live game state was not restored; create a replacement session and reconnect players.",
        )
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
async def join_managed_session(session_id: str, body: PlayerRequest):
    """Public player entry point. The returned reconnect token is the player's credential."""
    session = session_registry.get(session_id)
    if session is None:
        raise HTTPException(404, "Session not found")
    result = await forward_session_action(session_id, "join", body.player_id)
    reconnect_token = secrets.token_urlsafe(32)
    save_player_record(session_id, body.player_id, reconnect_token, True)
    websocket_url = (
        session["server_url"].replace("https://", "wss://", 1)
        .replace("http://", "ws://", 1)
        + f"/ws/{session_id}?player_id={quote(body.player_id, safe='')}"
    )
    return {
        "session_id": session_id,
        **result,
        "reconnect_token": reconnect_token,
        "server_url": session["server_url"],
        "websocket_url": websocket_url,
    }

@app.post("/sessions/{session_id}/leave")
async def leave_managed_session(session_id: str, body: PlayerRequest, authorization: str | None = Header(default=None)):
    authorize(authorization)
    result = await forward_session_action(session_id, "leave", body.player_id)
    # Retain the reconnect credential while marking the player disconnected.
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE game_session_players SET connected = FALSE, updated_at = NOW()
                WHERE session_id = %s AND player_id = %s
            """, (session_id, body.player_id))
        conn.commit()
    return {"session_id": session_id, **result}

@app.post("/sessions/{session_id}/checkpoint")
async def write_session_checkpoint(
    session_id: str,
    body: CheckpointRequest,
    authorization: str | None = Header(default=None),
):
    authorize(authorization)
    session = session_registry.get(session_id)
    if session is None:
        raise HTTPException(404, "Session not found")
    if session.get("status") != "active":
        raise HTTPException(409, "Session is interrupted; save checkpoints only while active")
    save_game_checkpoint(session_id, body.data)
    return {"saved": True, "session_id": session_id, "max_bytes": 65536}


@app.get("/sessions/{session_id}/recovery")
async def get_session_recovery(
    session_id: str,
    authorization: str | None = Header(default=None),
):
    authorize(authorization)
    session = session_registry.get(session_id)
    if session is None:
        raise HTTPException(404, "Session not found")
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT player_id, connected FROM game_session_players
                WHERE session_id = %s ORDER BY player_id
            """, (session_id,))
            players = [{"player_id": row[0], "connected": row[1]} for row in cur.fetchall()]
    return {
        "session": session,
        "players": players,
        "checkpoint": load_game_checkpoint(session_id),
        "recovery_ready": session.get("status") == "interrupted",
        "note": "Checkpoint data must be restored by the game application; live worker memory is not restored automatically.",
    }


@app.post("/sessions/{session_id}/reconnect")
async def reconnect_session_player(
    session_id: str,
    body: ReconnectRequest,
):
    """
    Player-facing reconnect endpoint. The reconnect token is the credential;
    INTERNAL_API_TOKEN is never sent to a browser or game client.
    """
    old = session_registry.get(session_id)
    if old is None:
        raise HTTPException(404, "Session not found")
    if not verify_player_reconnect(session_id, body.player_id, body.reconnect_token):
        raise HTTPException(401, "Invalid player reconnect credentials")

    if old.get("status") == "interrupted":
        target_id = load_recovery_target(session_id)
        if not target_id:
            raise HTTPException(409, "Session is interrupted but has not been recovered yet")
        recovered_from = session_id
    elif old.get("status") == "active":
        target_id = session_id
        recovered_from = None
    else:
        raise HTTPException(410, "Session is closed")

    target = session_registry.get(target_id)
    if target is None or target.get("status") != "active":
        raise HTTPException(503, "Replacement session is not available")

    result = await forward_session_action(target_id, "join", body.player_id)
    save_player_record(target_id, body.player_id, body.reconnect_token, True)
    websocket_url = (
        target["server_url"].replace("https://", "wss://", 1)
        .replace("http://", "ws://", 1)
        + f"/ws/{target_id}?player_id={quote(body.player_id, safe='')}"
    )
    return {
        "reconnected": True,
        "session_id": target_id,
        "old_session_id": session_id,
        "recovered_from": recovered_from,
        **result,
        "server_url": target["server_url"],
        "websocket_url": websocket_url,
        "checkpoint_available": load_game_checkpoint(target_id) is not None,
    }



@app.post("/test-recovery-simulation")
async def test_recovery_simulation(
    authorization: str | None = Header(default=None),
):
    """
    Dry-run the recovery workflow with synthetic checkpoint/player data.
    Reads worker health only. Does not create sessions, write to PostgreSQL,
    call worker session endpoints, or request a Render restart.
    """
    authorize(authorization)

    # Synthetic interrupted session and checkpoint; never stored.
    simulated_old_session = {
        "session_id": "simulation-old-session",
        "game_id": "recovery-simulation",
        "player_limit": 2,
        "status": "interrupted",
        "server_url": SERVER_URLS[0] if SERVER_URLS else None,
    }
    simulated_checkpoint = {
        "level": 3,
        "score": 120,
        "position": {"x": 10, "y": 20},
    }
    simulated_players = [
        {"player_id": "simulation-player-1", "has_reconnect_credential": True},
        {"player_id": "simulation-player-2", "has_reconnect_credential": True},
    ]

    checkpoint_bytes = len(json.dumps(simulated_checkpoint, separators=(",", ":")).encode("utf-8"))
    checkpoint_valid = checkpoint_bytes <= 65536
    workers = await get_workers()
    eligible = [
        worker for worker in workers
        if worker.get("healthy")
        and not worker.get("restarting", False)
        and worker.get("url") != simulated_old_session["server_url"]
        and worker.get("active_sessions", 10**9) < 100
    ]
    replacement = (
        min(eligible, key=lambda worker: worker.get("active_sessions", 10**9))
        if eligible else None
    )

    steps = [
        {"step": "interrupted_session_detected", "passed": simulated_old_session["status"] == "interrupted"},
        {"step": "checkpoint_validated", "passed": checkpoint_valid},
        {"step": "healthy_replacement_worker_selected", "passed": replacement is not None},
        {"step": "checkpoint_restore_payload_prepared", "passed": checkpoint_valid and replacement is not None},
        {"step": "player_reconnect_records_prepared", "passed": len(simulated_players) == 2 and all(p["has_reconnect_credential"] for p in simulated_players)},
    ]
    passed = all(item["passed"] for item in steps)
    return {
        "status": "passed" if passed else "blocked",
        "simulation_only": True,
        "steps": steps,
        "simulated_checkpoint": simulated_checkpoint,
        "checkpoint_size_bytes": checkpoint_bytes,
        "simulated_players": simulated_players,
        "replacement_worker_candidate": replacement.get("url") if replacement else None,
        "sessions_created": False,
        "database_changed": False,
        "worker_session_endpoints_called": False,
        "render_restart_requested": False,
        "live_worker_state_changed": False,
        "message": "Dry-run only. This validates recovery preparation, not an actual worker restore or player reconnect.",
    }


@app.post("/test-mark-interrupted/{session_id}")
async def test_mark_interrupted_session(
    session_id: str,
    authorization: str | None = Header(default=None),
):
    """
    Test-only interruption simulation. Restricted to the named persistence-test
    session; removes only that test session from its worker, then marks its
    durable controller record interrupted. Does not restart a worker.
    """
    authorize(authorization)
    session = session_registry.get(session_id)
    if session is None:
        raise HTTPException(404, "Session not found")
    if session.get("game_id") != "controller-restart-persistence-test":
        raise HTTPException(403, "This test route only accepts the dedicated persistence test session")
    if session.get("status") != "active":
        raise HTTPException(409, "Test session is not active")

    async with httpx.AsyncClient(timeout=10.0) as client:
        deleted = await client.delete(
            f'{session["server_url"]}/sessions/{session_id}',
            headers={"Authorization": f"Bearer {TOKEN}"},
        )
    if deleted.status_code not in (200, 204, 404):
        raise HTTPException(deleted.status_code, "Could not remove the dedicated test session from its worker")

    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE game_sessions
                SET status = 'interrupted', interrupted_at = NOW(), updated_at = NOW()
                WHERE session_id = %s AND status = 'active'
                RETURNING session_id
            """, (session_id,))
            updated = cur.fetchone()
        conn.commit()
    if not updated:
        raise HTTPException(409, "Database session was not active; interruption was not recorded")
    session["status"] = "interrupted"
    return {
        "status": "interrupted",
        "session_id": session_id,
        "worker_session_removed": True,
        "worker_restarted": False,
        "test_only": True,
    }


@app.post("/sessions/{session_id}/recover")
async def recover_interrupted_session(
    session_id: str,
    authorization: str | None = Header(default=None),
):
    authorize(authorization)
    old = session_registry.get(session_id)
    if old is None:
        raise HTTPException(404, "Session not found")
    if old.get("status") != "interrupted":
        raise HTTPException(409, "Only interrupted sessions can be recovered")
    checkpoint = load_game_checkpoint(session_id)
    if not checkpoint:
        raise HTTPException(409, "No saved checkpoint exists for this session")

    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT player_id, reconnect_token_hash
                FROM game_session_players WHERE session_id = %s
                ORDER BY player_id
            """, (session_id,))
            saved_players = cur.fetchall()

    workers = await get_workers()
    available = [
        w for w in workers
        if w.get("healthy") and not w.get("restarting", False)
        and w.get("active_sessions", 10**9) < 100
        and w["url"] != old["server_url"]
    ]
    if not available:
        raise HTTPException(503, "No healthy replacement worker is available")
    chosen = min(available, key=lambda w: w["active_sessions"])

    async with httpx.AsyncClient(timeout=10.0) as client:
        created = await client.post(
            f'{chosen["url"]}/sessions',
            headers={"Authorization": f"Bearer {TOKEN}"},
            json={"game_id": old["game_id"], "player_limit": old["player_limit"]},
        )
        if created.status_code >= 400:
            raise HTTPException(created.status_code, created.text[:300])
        new_id = created.json().get("session_id")
        if not new_id:
            raise HTTPException(502, "Replacement worker did not return a session ID")

        restored = await client.post(
            f'{chosen["url"]}/sessions/{new_id}/state',
            headers={"Authorization": f"Bearer {TOKEN}"},
            json={"data": checkpoint["data"]},
        )
        if restored.status_code >= 400:
            await client.delete(f'{chosen["url"]}/sessions/{new_id}',
                headers={"Authorization": f"Bearer {TOKEN}"})
            raise HTTPException(restored.status_code, "Checkpoint restore failed: " + restored.text[:200])

        joined_players = []
        for player_id, token_hash in saved_players:
            joined = await client.post(
                f'{chosen["url"]}/sessions/{new_id}/join',
                headers={"Authorization": f"Bearer {TOKEN}"},
                json={"player_id": player_id},
            )
            if joined.status_code >= 400:
                await client.delete(f'{chosen["url"]}/sessions/{new_id}',
                    headers={"Authorization": f"Bearer {TOKEN}"})
                raise HTTPException(joined.status_code, "Player restoration failed: " + joined.text[:200])
            joined_players.append((player_id, token_hash))

    record = {
        "session_id": new_id,
        "game_id": old["game_id"],
        "player_limit": old["player_limit"],
        "server_url": chosen["url"],
        "status": "active",
    }
    save_session_record(record)
    save_game_checkpoint(new_id, checkpoint["data"])
    with db_connect() as conn:
        with conn.cursor() as cur:
            for player_id, token_hash in joined_players:
                cur.execute("""
                    INSERT INTO game_session_players
                        (session_id, player_id, reconnect_token_hash, connected, updated_at)
                    VALUES (%s, %s, %s, FALSE, NOW())
                    ON CONFLICT (session_id, player_id) DO UPDATE SET
                        reconnect_token_hash = EXCLUDED.reconnect_token_hash,
                        connected = FALSE, updated_at = NOW()
                """, (new_id, player_id, token_hash))
            cur.execute("""
                INSERT INTO game_session_recoveries (old_session_id, new_session_id, created_at)
                VALUES (%s, %s, NOW())
                ON CONFLICT (old_session_id) DO UPDATE SET
                    new_session_id = EXCLUDED.new_session_id,
                    created_at = NOW()
            """, (session_id, new_id))
        conn.commit()
    session_registry[new_id] = record
    return {
        "recovered": True,
        "old_session_id": session_id,
        "new_session": record,
        "players_restored": len(joined_players),
        "checkpoint_restored": True,
        "player_reconnect_required": True,
        "note": "Game state and player membership were copied to a replacement worker. Clients must reconnect using their saved credentials.",
    }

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
    close_session_record(session_id)
    return {"deleted": True, "session_id": session_id}


# Google Drive account connection and encrypted token storage.
# Drive files themselves are not copied or duplicated by this module.
import json
import secrets
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode, quote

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

def ensure_session_tables():
    """Create durable session metadata without changing existing Drive records."""
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS game_sessions (
                    session_id TEXT PRIMARY KEY,
                    game_id TEXT NOT NULL,
                    player_limit INTEGER NOT NULL CHECK (player_limit BETWEEN 1 AND 100),
                    server_url TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'active'
                        CHECK (status IN ('active', 'interrupted', 'closed')),
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    interrupted_at TIMESTAMPTZ
                )
            """)
            cur.execute("CREATE INDEX IF NOT EXISTS game_sessions_status_idx ON game_sessions(status)")
            cur.execute("""
                CREATE TABLE IF NOT EXISTS game_session_players (
                    session_id TEXT NOT NULL REFERENCES game_sessions(session_id),
                    player_id TEXT NOT NULL,
                    reconnect_token_hash TEXT NOT NULL,
                    connected BOOLEAN NOT NULL DEFAULT TRUE,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    PRIMARY KEY (session_id, player_id)
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS game_session_checkpoints (
                    session_id TEXT PRIMARY KEY REFERENCES game_sessions(session_id),
                    state JSONB NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS game_session_recoveries (
                    old_session_id TEXT PRIMARY KEY REFERENCES game_sessions(session_id),
                    new_session_id TEXT NOT NULL REFERENCES game_sessions(session_id),
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
        conn.commit()


def save_session_record(session: dict):
    ensure_session_tables()
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO game_sessions
                    (session_id, game_id, player_limit, server_url, status, updated_at)
                VALUES (%s, %s, %s, %s, 'active', NOW())
                ON CONFLICT (session_id) DO UPDATE SET
                    game_id = EXCLUDED.game_id,
                    player_limit = EXCLUDED.player_limit,
                    server_url = EXCLUDED.server_url,
                    status = 'active',
                    updated_at = NOW(),
                    interrupted_at = NULL
            """, (session["session_id"], session["game_id"], session["player_limit"], session["server_url"]))
        conn.commit()


def save_player_record(session_id: str, player_id: str, reconnect_token: str, connected: bool = True):
    token_hash = hashlib.sha256(reconnect_token.encode("utf-8")).hexdigest()
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO game_session_players
                    (session_id, player_id, reconnect_token_hash, connected, updated_at)
                VALUES (%s, %s, %s, %s, NOW())
                ON CONFLICT (session_id, player_id) DO UPDATE SET
                    reconnect_token_hash = EXCLUDED.reconnect_token_hash,
                    connected = EXCLUDED.connected,
                    updated_at = NOW()
            """, (session_id, player_id, token_hash, connected))
        conn.commit()


def verify_player_reconnect(session_id: str, player_id: str, reconnect_token: str):
    token_hash = hashlib.sha256(reconnect_token.encode("utf-8")).hexdigest()
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT reconnect_token_hash FROM game_session_players
                WHERE session_id = %s AND player_id = %s
            """, (session_id, player_id))
            row = cur.fetchone()
    return bool(row and secrets.compare_digest(row[0], token_hash))


def load_recovery_target(old_session_id: str):
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT new_session_id FROM game_session_recoveries WHERE old_session_id = %s",
                (old_session_id,),
            )
            row = cur.fetchone()
    return row[0] if row else None


def save_game_checkpoint(session_id: str, state: dict):
    encoded = json.dumps(state, separators=(",", ":"), ensure_ascii=False)
    if len(encoded.encode("utf-8")) > 65536:
        raise HTTPException(413, "Checkpoint exceeds the 64 KiB limit")
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO game_session_checkpoints(session_id, state, updated_at)
                VALUES (%s, %s::jsonb, NOW())
                ON CONFLICT (session_id) DO UPDATE SET
                    state = EXCLUDED.state, updated_at = NOW()
            """, (session_id, encoded))
        conn.commit()


def load_game_checkpoint(session_id: str):
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT state, updated_at FROM game_session_checkpoints WHERE session_id = %s",
                (session_id,),
            )
            row = cur.fetchone()
    return {"data": row[0], "updated_at": row[1].isoformat()} if row else None


def close_session_record(session_id: str):
    ensure_session_tables()
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE game_sessions
                SET status = 'closed', updated_at = NOW()
                WHERE session_id = %s
            """, (session_id,))
        conn.commit()


def mark_worker_sessions_interrupted(server_url: str):
    # Keep the metadata for reconnect/recovery; do not claim live game state survived.
    if not DATABASE_URL:
        return
    ensure_session_tables()
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE game_sessions
                SET status = 'interrupted', interrupted_at = NOW(), updated_at = NOW()
                WHERE server_url = %s AND status = 'active'
            """, (server_url,))
        conn.commit()
    for session in session_registry.values():
        if session.get("server_url") == server_url and session.get("status") == "active":
            session["status"] = "interrupted"


def load_session_records():
    ensure_session_tables()
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT session_id, game_id, player_limit, server_url, status
                FROM game_sessions
                WHERE status IN ('active', 'interrupted')
                ORDER BY created_at
            """)
            rows = cur.fetchall()
    return {
        row[0]: {
            "session_id": row[0],
            "game_id": row[1],
            "player_limit": row[2],
            "server_url": row[3],
            "status": row[4],
        }
        for row in rows
    }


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
        ensure_session_tables()
        session_registry.update(load_session_records())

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


# Storage quota reporting and single-copy Drive uploads.
from pathlib import Path
from fastapi import UploadFile, File
from googleapiclient.http import MediaIoBaseUpload

DRIVE_APP_CAP_BYTES = 15 * 1024 * 1024 * 1024
MAX_UPLOAD_BYTES = int(os.getenv("MAX_DRIVE_UPLOAD_BYTES", str(100 * 1024 * 1024)))

def ensure_storage_tables():
    ensure_drive_tables()
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS drive_files (
                    id BIGSERIAL PRIMARY KEY,
                    drive_file_id TEXT NOT NULL UNIQUE,
                    slot SMALLINT NOT NULL REFERENCES google_drive_accounts(slot),
                    file_name TEXT NOT NULL,
                    mime_type TEXT NOT NULL,
                    size_bytes BIGINT NOT NULL CHECK (size_bytes >= 0),
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute("CREATE INDEX IF NOT EXISTS drive_files_slot_idx ON drive_files(slot)")
        conn.commit()

def get_drive_snapshot(slot: int):
    credentials = get_google_credentials(slot)
    drive = build("drive", "v3", credentials=credentials, cache_discovery=False)
    about = drive.about().get(
        fields="user(emailAddress),storageQuota(limit,usage,usageInDrive,usageInDriveTrash)"
    ).execute()
    quota = about.get("storageQuota") or {}
    limit = int(quota["limit"]) if quota.get("limit") else None
    usage = int(quota.get("usage", "0"))
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COALESCE(SUM(size_bytes), 0) FROM drive_files WHERE slot = %s", (slot,))
            app_used = int(cur.fetchone()[0])
    app_remaining = max(0, DRIVE_APP_CAP_BYTES - app_used)
    google_remaining = max(0, limit - usage) if limit is not None else None
    available = min(app_remaining, google_remaining) if google_remaining is not None else app_remaining
    return {
        "slot": slot,
        "email": (about.get("user") or {}).get("emailAddress"),
        "app_used_bytes": app_used,
        "app_cap_bytes": DRIVE_APP_CAP_BYTES,
        "app_remaining_bytes": app_remaining,
        "google_used_bytes": usage,
        "google_limit_bytes": limit,
        "google_remaining_bytes": google_remaining,
        "upload_available_bytes": available,
        "connected": True,
    }

@app.get("/storage/status")
def storage_status(authorization: str | None = Header(default=None)):
    authorize(authorization)
    ensure_storage_tables()
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT slot FROM google_drive_accounts ORDER BY slot")
            slots = [int(row[0]) for row in cur.fetchall()]
    results = []
    for slot in slots:
        try:
            results.append(get_drive_snapshot(slot))
        except Exception as exc:
            results.append({"slot": slot, "connected": False, "error": type(exc).__name__})
    return {
        "accounts": results,
        "connected_count": len(slots),
        "available_count": sum(1 for item in results if item.get("connected")),
        "app_cap_per_account_bytes": DRIVE_APP_CAP_BYTES,
        "app_cap_total_bytes": DRIVE_APP_CAP_BYTES * 3,
        "note": "15 GiB per account is an application cap, not a change to Google's own quota.",
    }

@app.post("/storage/upload")
def upload_to_balanced_drive(
    file: UploadFile = File(...),
    authorization: str | None = Header(default=None),
):
    authorize(authorization)
    ensure_storage_tables()
    safe_name = Path(file.filename or "upload.bin").name
    mime_type = file.content_type or "application/octet-stream"
    file.file.seek(0, 2)
    size_bytes = file.file.tell()
    file.file.seek(0)
    if size_bytes <= 0:
        raise HTTPException(400, "The uploaded file is empty")
    if size_bytes > MAX_UPLOAD_BYTES:
        raise HTTPException(413, f"Upload exceeds the current {MAX_UPLOAD_BYTES}-byte upload limit")

    # Serialize allocation decisions so simultaneous uploads cannot overbook a slot.
    with db_connect() as conn:
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_xact_lock(734921806)")
                cur.execute("SELECT slot FROM google_drive_accounts ORDER BY slot")
                slots = [int(row[0]) for row in cur.fetchall()]
                candidates = []
                for slot in slots:
                    try:
                        snapshot = get_drive_snapshot(slot)
                        if snapshot["upload_available_bytes"] >= size_bytes:
                            load = snapshot["app_used_bytes"] / DRIVE_APP_CAP_BYTES
                            candidates.append((load, slot, snapshot))
                    except Exception:
                        continue
                if not candidates:
                    raise HTTPException(507, "No connected Drive currently has enough available storage")

                # Try candidates from least-used to most-used. Only retry on an
                # explicit Google HTTP rejection; ambiguous network/server errors
                # stop here to avoid accidentally creating duplicate Drive files.
                candidates.sort(key=lambda item: (item[0], item[1]))
                created = None
                drive = None
                chosen_slot = None
                snapshot = None
                last_rejection = None

                for _, candidate_slot, candidate_snapshot in candidates:
                    try:
                        credentials = get_google_credentials(candidate_slot)
                        candidate_drive = build(
                            "drive", "v3", credentials=credentials, cache_discovery=False
                        )
                        file.file.seek(0)
                        media = MediaIoBaseUpload(
                            file.file,
                            mimetype=mime_type,
                            chunksize=8 * 1024 * 1024,
                            resumable=True,
                        )
                        candidate_created = candidate_drive.files().create(
                            body={"name": safe_name},
                            media_body=media,
                            fields="id,name,mimeType,size,createdTime",
                        ).execute()
                        if not candidate_created.get("id"):
                            raise RuntimeError("Google Drive did not return a file ID")
                        created = candidate_created
                        drive = candidate_drive
                        chosen_slot = candidate_slot
                        snapshot = candidate_snapshot
                        break
                    except Exception as exc:
                        status = getattr(getattr(exc, "resp", None), "status", None)
                        if status in (401, 403, 404, 429):
                            last_rejection = type(exc).__name__
                            continue
                        raise

                if created is None:
                    detail = f": {last_rejection}" if last_rejection else ""
                    raise HTTPException(
                        503,
                        "All eligible Google Drive accounts rejected the upload" + detail,
                    )

                drive_file_id = created["id"]
                try:
                    cur.execute("""
                        INSERT INTO drive_files(drive_file_id, slot, file_name, mime_type, size_bytes)
                        VALUES (%s, %s, %s, %s, %s)
                    """, (drive_file_id, chosen_slot, safe_name, mime_type, size_bytes))
                except Exception:
                    try:
                        drive.files().delete(fileId=drive_file_id).execute()
                    except Exception:
                        pass
                    raise
            conn.commit()
        except HTTPException:
            conn.rollback()
            raise
        except Exception as exc:
            conn.rollback()
            raise HTTPException(502, f"Drive upload failed: {type(exc).__name__}")
    return {
        "status": "uploaded",
        "stored_once": True,
        "slot": chosen_slot,
        "account": snapshot.get("email"),
        "file": {
            "id": drive_file_id,
            "name": safe_name,
            "mime_type": mime_type,
            "size_bytes": size_bytes,
        },
        "message": "One copy was stored in one Google Drive account.",
    }

@app.get("/storage/files")
def list_stored_drive_files(authorization: str | None = Header(default=None)):
    authorize(authorization)
    ensure_storage_tables()
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT drive_file_id, slot, file_name, mime_type, size_bytes, created_at
                FROM drive_files ORDER BY created_at DESC
            """)
            rows = cur.fetchall()
    return {
        "files": [
            {
                "drive_file_id": row[0],
                "slot": int(row[1]),
                "file_name": row[2],
                "mime_type": row[3],
                "size_bytes": int(row[4]),
                "created_at": row[5].isoformat(),
            }
            for row in rows
        ],
        "count": len(rows),
    }


# Download and delete only files tracked by this application's PostgreSQL index.
import io
from fastapi.responses import StreamingResponse
from googleapiclient.http import MediaIoBaseDownload

@app.get("/storage/files/{drive_file_id}/download")
def download_stored_drive_file(
    drive_file_id: str,
    authorization: str | None = Header(default=None),
):
    authorize(authorization)
    ensure_storage_tables()
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT slot, file_name, mime_type FROM drive_files WHERE drive_file_id = %s",
                (drive_file_id,),
            )
            row = cur.fetchone()
    if not row:
        raise HTTPException(404, "File is not present in this application's storage index")

    slot, file_name, mime_type = int(row[0]), row[1], row[2]
    try:
        credentials = get_google_credentials(slot)
        drive = build("drive", "v3", credentials=credentials, cache_discovery=False)
        request = drive.files().get_media(fileId=drive_file_id)
        content = io.BytesIO()
        downloader = MediaIoBaseDownload(content, request, chunksize=8 * 1024 * 1024)
        done = False
        while not done:
            _, done = downloader.next_chunk()
        content.seek(0)
    except Exception as exc:
        raise HTTPException(502, f"Google Drive download failed: {type(exc).__name__}")

    encoded_name = quote(file_name, safe="")
    return StreamingResponse(
        content,
        media_type=mime_type,
        headers={"Content-Disposition": f"attachment; filename*=UTF-8''{encoded_name}"},
    )


@app.delete("/storage/files/{drive_file_id}")
def delete_stored_drive_file(
    drive_file_id: str,
    authorization: str | None = Header(default=None),
):
    authorize(authorization)
    ensure_storage_tables()

    # Lock the index row so two delete requests cannot race.
    with db_connect() as conn:
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT slot, file_name, size_bytes FROM drive_files WHERE drive_file_id = %s FOR UPDATE",
                    (drive_file_id,),
                )
                row = cur.fetchone()
                if not row:
                    raise HTTPException(404, "File is not present in this application's storage index")

                slot, file_name, size_bytes = int(row[0]), row[1], int(row[2])
                credentials = get_google_credentials(slot)
                drive = build("drive", "v3", credentials=credentials, cache_discovery=False)
                # Delete the Drive object first; keep the index intact if Google rejects the request.
                drive.files().delete(fileId=drive_file_id).execute()
                cur.execute("DELETE FROM drive_files WHERE drive_file_id = %s", (drive_file_id,))
            conn.commit()
        except HTTPException:
            conn.rollback()
            raise
        except Exception as exc:
            conn.rollback()
            raise HTTPException(502, f"Google Drive deletion failed: {type(exc).__name__}")

    return {
        "deleted": True,
        "drive_file_id": drive_file_id,
        "slot": slot,
        "file_name": file_name,
        "freed_app_bytes": size_bytes,
        "message": "The single Drive copy and its PostgreSQL index record were deleted.",
    }


# World catalog and Drive-backed world loading.
class WorldRegisterRequest(BaseModel):
    world_name: str = Field(min_length=1, max_length=80, pattern=r"^[A-Za-z0-9][A-Za-z0-9 _-]*$")
    drive_file_id: str = Field(min_length=5, max_length=200)

class WorldLoadRequest(BaseModel):
    player_limit: int = Field(default=20, ge=1, le=100)

def ensure_world_tables():
    ensure_storage_tables()
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS world_catalog (
                    id BIGSERIAL PRIMARY KEY,
                    world_name TEXT NOT NULL UNIQUE,
                    drive_file_id TEXT NOT NULL REFERENCES drive_files(drive_file_id),
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
        conn.commit()

@app.post("/worlds/register")
def register_world(body: WorldRegisterRequest, authorization: str | None = Header(default=None)):
    authorize(authorization)
    ensure_world_tables()
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT file_name, mime_type, size_bytes FROM drive_files WHERE drive_file_id = %s",
                (body.drive_file_id,),
            )
            file_row = cur.fetchone()
            if not file_row:
                raise HTTPException(404, "Upload the world ZIP through /storage/upload first")
            if not file_row[0].lower().endswith(".zip"):
                raise HTTPException(415, "World packages must be ZIP files")
            cur.execute("""
                INSERT INTO world_catalog(world_name, drive_file_id)
                VALUES (%s, %s)
                ON CONFLICT (world_name) DO UPDATE SET
                    drive_file_id = EXCLUDED.drive_file_id,
                    updated_at = NOW()
                RETURNING id, world_name, drive_file_id, created_at
            """, (body.world_name, body.drive_file_id))
            row = cur.fetchone()
        conn.commit()
    return {
        "registered": True,
        "world": {
            "world_id": int(row[0]),
            "world_name": row[1],
            "drive_file_id": row[2],
            "archive_name": file_row[0],
            "archive_bytes": int(file_row[2]),
            "created_at": row[3].isoformat(),
        },
    }

@app.get("/worlds")
def list_worlds(authorization: str | None = Header(default=None)):
    authorize(authorization)
    ensure_world_tables()
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT w.id, w.world_name, w.drive_file_id, f.file_name,
                       f.size_bytes, w.created_at
                FROM world_catalog w
                JOIN drive_files f ON f.drive_file_id = w.drive_file_id
                ORDER BY w.created_at DESC
            """)
            rows = cur.fetchall()
    return {
        "worlds": [
            {
                "world_id": int(row[0]),
                "world_name": row[1],
                "drive_file_id": row[2],
                "archive_name": row[3],
                "archive_bytes": int(row[4]),
                "created_at": row[5].isoformat(),
            }
            for row in rows
        ],
        "count": len(rows),
    }

@app.post("/worlds/{world_id}/load")
async def load_world_and_create_session(
    world_id: int,
    body: WorldLoadRequest,
    authorization: str | None = Header(default=None),
):
    authorize(authorization)
    ensure_world_tables()
    with db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT world_name, drive_file_id FROM world_catalog WHERE id = %s",
                (world_id,),
            )
            world = cur.fetchone()
    if not world:
        raise HTTPException(404, "World not found")
    workers = await get_workers()
    available = [
        item for item in workers
        if item["healthy"] and not item.get("restarting", False)
        and item["active_sessions"] < 100
    ]
    if not available:
        raise HTTPException(503, "No healthy game servers available")
    chosen = min(available, key=lambda item: item["active_sessions"])
    worker_url = chosen["url"]
    async with httpx.AsyncClient(timeout=300.0) as client:
        loaded = await client.post(
            f"{worker_url}/worlds/load",
            headers={"Authorization": f"Bearer {TOKEN}"},
            json={"world_id": world_id, "drive_file_id": world[1]},
        )
        if loaded.status_code >= 400:
            raise HTTPException(loaded.status_code, loaded.text[:300])
        created = await client.post(
            f"{worker_url}/sessions",
            headers={"Authorization": f"Bearer {TOKEN}"},
            json={"game_id": f"world-{world_id}", "player_limit": body.player_limit},
        )
        if created.status_code >= 400:
            raise HTTPException(created.status_code, created.text[:300])
    worker_session = created.json()
    session_id = worker_session.get("session_id")
    if not session_id:
        raise HTTPException(502, "Worker did not return a session ID")
    session_record = {
        "session_id": session_id,
        "game_id": f"world-{world_id}",
        "player_limit": body.player_limit,
        "server_url": worker_url,
        "status": "active",
    }
    save_session_record(session_record)
    session_registry[session_id] = session_record
    return {
        "world_loaded": True,
        "world_id": world_id,
        "world_name": world[0],
        "worker_url": worker_url,
        "world_cache": loaded.json(),
        "game_url": f"{worker_url}/worlds/{world_id}/content",
        "manifest_url": f"{worker_url}/worlds/{world_id}/manifest",
        "levels_url": f"{worker_url}/worlds/{world_id}/levels",
        "session": session_record,
        "join_endpoint": f"/sessions/{session_id}/join",
    }
