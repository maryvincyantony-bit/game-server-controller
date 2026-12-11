# Game Server Controller

Central allocator for three independent game-server workers. This is an original standalone platform prototype, not an official Roblox service.

## Render deployment
- Build: `pip install -r requirements.txt`
- Start: `uvicorn main:app --host 0.0.0.0 --port $PORT`

## Required environment variables
- `INTERNAL_API_TOKEN`: same strong random secret on controller and all workers. Keep it server-side; never ship it to a browser or game client.
- `GAME_SERVER_1_URL`, `GAME_SERVER_2_URL`, `GAME_SERVER_3_URL`: each Render worker's HTTPS base URL.
- `DATABASE_URL`: PostgreSQL connection string for durable sessions, player reconnect-token hashes, recovery mappings and checkpoints.
- Optional Drive asset variables: `GOOGLE_SERVICE_ACCOUNT_JSON`, `GOOGLE_DRIVE_FOLDER_ID`.

## Player connection flow

1. A trusted game backend creates a managed session with `POST /sessions` using the internal Bearer token.
2. A player joins through `POST /sessions/{session_id}/join` with JSON `{"player_id":"player-123"}`. This player-facing route does not require the internal token. It returns a one-time reconnect credential, the worker URL and a WebSocket URL. Keep the reconnect credential private to that player.
3. The client opens the returned WebSocket URL. The worker sends a `session_state` message immediately after connection, followed by room events.
4. Save checkpoints from the authoritative game server with `POST /sessions/{session_id}/checkpoint` and JSON `{"data":{...}}; this endpoint requires the internal token.
5. After recovery, a client posts `{"player_id":"player-123","reconnect_token":"..."}` to `POST /sessions/{old_session_id}/reconnect`. The controller validates the player's credential, resolves the durable old-to-new session mapping, rejoins the player on the replacement worker and returns its new WebSocket URL.

Example browser-side reconnect:

```js
async function reconnectPlayer(controllerUrl, oldSessionId, playerId, reconnectToken) {
  const response = await fetch(
    `${controllerUrl}/sessions/${oldSessionId}/reconnect`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ player_id: playerId, reconnect_token: reconnectToken })
    }
  );
  if (!response.ok) throw new Error(`Reconnect failed: ${response.status}`);
  const result = await response.json();
  if (!result.reconnected || !result.websocket_url) {
    throw new Error("The session is not ready for reconnection");
  }
  const socket = new WebSocket(result.websocket_url);
  socket.addEventListener("message", event => {
    const message = JSON.parse(event.data);
    if (message.type === "session_state") {
      // Apply message.data to the game's own state model before resuming play.
      restoreGameState(message.data);
    }
  });
  return { result, socket };
}
```

The game client must implement `restoreGameState(data)` for its own game schema. The worker transports and stores JSON; it cannot infer game-specific rules, physics, inventory, or authoritative simulation behavior.

## API and operational notes
- `GET /health`: worker health overview.
- `GET /servers`: worker status (Bearer token).
- `POST /allocate`: low-level allocation (Bearer token).
- `POST /sessions`: create a managed session (Bearer token).
- `POST /sessions/{id}/join`: player-facing join; returns reconnect credential.
- `POST /sessions/{id}/reconnect`: player-facing reconnect; credential required.
- `POST /sessions/{id}/checkpoint`: save a checkpoint (Bearer token).
- `POST /sessions/{id}/recover`: recover an interrupted session (Bearer token).

This is still a multiplayer game-server prototype, not a complete production game platform. Add application-specific state validation, rate limiting/abuse controls, TLS-only client access, reconnect expiry/rotation, observability and load testing before public production use. Google Drive is for static assets/backups only; do not use it for real-time player traffic.


## Folder-based HTML worlds

Package each game folder as a ZIP before uploading it. The ZIP must contain
`index.html` at its root, or exactly one enclosing game folder containing
`index.html`. Keep relative folders such as `assets/`, `scripts/`, and
`levels/` inside the ZIP so the browser can resolve the original paths.

Example:

```text
my-game.zip
  index.html
  assets/
  scripts/
  levels/
    level-01/
      index.html
    level-02/
      index.html
```

Register the ZIP using the existing `POST /storage/upload` and
`POST /worlds/register` endpoints, then call `POST /worlds/{world_id}/load`.
The load response now includes:

- `game_url`: the world's HTML entrypoint on the selected worker.
- `manifest_url`: a JSON manifest of the loaded world and its levels.
- `levels_url`: a JSON list of level entrypoints.
- `join_endpoint`: the session's player-join endpoint.

Each worker serves the extracted HTML and static assets under
`/worlds/{world_id}/content/{path}`. It exposes
`GET /worlds/{world_id}/manifest` and `GET /worlds/{world_id}/levels`.
The HTML game itself must implement its own game logic; the server handles
world file delivery, session allocation, player transport and state recovery.
