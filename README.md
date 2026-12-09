# Game Server Controller

Central allocator for three independent game-server workers. This is an original standalone platform prototype, not an official Roblox service.

## Render deployment
- Build: `pip install -r requirements.txt`
- Start: `uvicorn main:app --host 0.0.0.0 --port $PORT`

## Required environment variables
- `INTERNAL_API_TOKEN`: same strong random secret on controller and all workers.
- `GAME_SERVER_1_URL`, `GAME_SERVER_2_URL`, `GAME_SERVER_3_URL`: each Render worker's HTTPS base URL.
- Optional Drive asset variables: `GOOGLE_SERVICE_ACCOUNT_JSON`, `GOOGLE_DRIVE_FOLDER_ID`.

## API
- `GET /health`: health-check workers.
- `GET /servers`: worker status (Bearer token).
- `POST /allocate`: choose the healthy worker with the fewest active sessions and create a session (Bearer token).

This first version uses simple session-count balancing and in-memory worker state. Add persistent database-backed sessions, player authentication, matchmaking, WebSocket transport, rate limits and observability before production use.

Google Drive is for static assets/backups only; do not use it for real-time player traffic.
