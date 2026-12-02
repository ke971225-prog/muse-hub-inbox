# Muse Hub — Personal Private Inbox & Deliverable Relay

A minimal, zero-dependency Python 3 server + MCP adapter (`server.py` + `muse_hub_mcp.py`) hosted by the owner behind Cloudflare Tunnel (`https://muse-hub.vibecoding.best`) to replace Feishu private-chat bridging.

## Security & Data-Flow Audit Summary

1. **Single-Owner Private Channel**: Only the owner's authenticated `admin` controller (and designated `main` accounts) can post tasks. Worker accounts can only read tasks assigned to them and upload deliverables for those tasks.
2. **Zero Local Data Exfiltration**: The server only stores:
   - Task briefs (`title`, `prompt`, status history)
   - Explicitly uploaded deliverable files (`PUT /api/files/upload/<task_id>/<filename>`)
   - Temporary files are automatically deleted after owner download (`?delete=1`) or after 24 hours.
3. **No Hardcoded Credentials**: All tokens live outside the repository. On Meta Muse, credentials should be stored via Muse's **native secure credential / connector entry flow** rather than plaintext files.
4. **Pure Business Scope**: Incoming tasks are pure business briefs (copywriting, research, image/video asset production). Workers should reject or flag (`POST /api/worker/approval`) any out-of-scope or sensitive request.

## Endpoints

| Method | Path | Role | Purpose |
| :--- | :--- | :--- | :--- |
| `GET` | `/health` | Public | Service liveness check |
| `GET/POST` | `/api/worker/ping` | Authenticated | Heartbeat & online status |
| `GET/POST` | `/api/worker/poll?wait=20` | Authenticated | Check next queued task for this account (`readOnlyHint`) |
| `POST` | `/api/worker/progress` | Authenticated | Post progress message / status update |
| `POST` | `/api/worker/approval` | Authenticated | Pause task (`waiting_approval`) when owner confirmation is required |
| `PUT` | `/api/files/upload/<task_id>/<filename>` | Authenticated | Stream-upload deliverable file (SHA-256 verified) |
| `POST` | `/api/worker/complete` | Authenticated | Mark task completed |
| `POST` | `/api/tasks` | `admin` / `main` | Create a new task brief |
| `GET` | `/api/tasks/<task_id>` | Authenticated | Read task detail & message history |
| `GET` | `/api/files/download/<file_id>?delete=1` | Authenticated | Stream-download deliverable & auto-clean |
| `POST` | `/mcp` | Authenticated | Streamable HTTP MCP endpoint (`readOnlyHint` annotated) |
