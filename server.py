#!/usr/bin/env python3
"""
Muse Hub - General-purpose MCP & Task Bus over HTTP/HTTPS (zero third-party deps).
Designed for 1C/1G VPS behind Cloudflare Tunnel:
- Bind 127.0.0.1:18800 only
- Streaming file upload/download (no full-file RAM buffering)
- SQLite persistence + 24h auto-cleanup
- Main accounts (explicit routing only) + Dynamic Worker pool (auto-routing)
- Long-polling (/api/worker/poll?wait=25) + 4-step ACK & waiting_approval state machine
- MCP Streamable HTTP (/mcp) with readOnlyHint annotations for Meta Muse Sentinel compatibility
"""
import hashlib
import json
import os
import secrets
import shutil
import sqlite3
import threading
import time
import urllib.parse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

DATA_DIR = Path(os.environ.get("MUSE_HUB_DATA", "/opt/muse-hub/data"))
FILES_DIR = Path(os.environ.get("MUSE_HUB_FILES", "/opt/muse-hub/files"))
CONFIG_PATH = Path(os.environ.get("MUSE_HUB_CONFIG", "/opt/muse-hub/config.json"))
HOST = os.environ.get("MUSE_HUB_HOST", "127.0.0.1")
PORT = int(os.environ.get("MUSE_HUB_PORT", "18800"))
MAX_FILE_BYTES = int(os.environ.get("MUSE_HUB_MAX_FILE_BYTES", str(512 * 1024 * 1024)))
FILE_TTL_SEC = int(os.environ.get("MUSE_HUB_FILE_TTL_SEC", str(24 * 3600)))

DATA_DIR.mkdir(parents=True, exist_ok=True)
FILES_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = DATA_DIR / "hub.db"

DB_LOCK = threading.Lock()
TASK_COND = threading.Condition()


def now_ts() -> int:
    return int(time.time())


def get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(str(DB_PATH), check_same_thread=False, timeout=30)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    with DB_LOCK:
        conn = get_db()
        conn.executescript(
            """
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS accounts (
                account_id TEXT PRIMARY KEY,
                role TEXT NOT NULL,          -- 'admin' | 'main' | 'worker'
                tier TEXT NOT NULL,          -- 'admin' | 'pro_30b' | 'free'
                token TEXT UNIQUE NOT NULL,
                alias TEXT DEFAULT '',
                specialty TEXT DEFAULT '',
                capabilities TEXT DEFAULT '[]',
                status TEXT DEFAULT 'offline',
                last_seen INTEGER DEFAULT 0,
                active_task_id TEXT DEFAULT '',
                meta TEXT DEFAULT '{}'
            );
            CREATE TABLE IF NOT EXISTS tasks (
                task_id TEXT PRIMARY KEY,
                sender_id TEXT NOT NULL,
                target_account TEXT NOT NULL,
                assigned_account TEXT DEFAULT '',
                title TEXT DEFAULT '',
                prompt TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'queued', -- queued | accepted | running | waiting_approval | completed | failed
                approval_reason TEXT DEFAULT '',
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                accepted_at INTEGER DEFAULT 0,
                completed_at INTEGER DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                task_id TEXT NOT NULL,
                sender TEXT NOT NULL,
                role TEXT NOT NULL,
                content TEXT NOT NULL,
                created_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS files (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                task_id TEXT NOT NULL,
                uploader TEXT NOT NULL,
                filename TEXT NOT NULL,
                size_bytes INTEGER NOT NULL,
                sha256 TEXT NOT NULL,
                storage_path TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                deleted INTEGER DEFAULT 0
            );
            """
        )
        conn.commit()
        conn.close()


def seed_from_config():
    if not CONFIG_PATH.exists():
        return
    cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    with DB_LOCK:
        conn = get_db()
        for acc in cfg.get("accounts", []):
            conn.execute(
                """
                INSERT INTO accounts (account_id, role, tier, token, alias, specialty, capabilities, status, last_seen, meta)
                VALUES (?, ?, ?, ?, ?, ?, ?, 'offline', 0, ?)
                ON CONFLICT(account_id) DO UPDATE SET
                    role=excluded.role,
                    tier=excluded.tier,
                    token=excluded.token,
                    alias=excluded.alias,
                    specialty=excluded.specialty,
                    capabilities=excluded.capabilities,
                    meta=excluded.meta
                """,
                (
                    acc["account_id"],
                    acc["role"],
                    acc.get("tier", "free"),
                    acc["token"],
                    acc.get("alias", acc["account_id"]),
                    acc.get("specialty", ""),
                    json.dumps(acc.get("capabilities", []), ensure_ascii=False),
                    json.dumps(acc.get("meta", {}), ensure_ascii=False),
                ),
            )
        conn.commit()
        conn.close()


def load_hub_secrets() -> dict:
    if CONFIG_PATH.exists():
        return json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    return {}


def auth_account(token: str):
    if not token:
        return None
    with DB_LOCK:
        conn = get_db()
        row = conn.execute("SELECT * FROM accounts WHERE token = ?", (token,)).fetchone()
        conn.close()
        return dict(row) if row else None


def touch_account(account_id: str, status: str = "online", active_task_id: str = None):
    with DB_LOCK:
        conn = get_db()
        if active_task_id is None:
            conn.execute(
                "UPDATE accounts SET last_seen = ?, status = ? WHERE account_id = ?",
                (now_ts(), status, account_id),
            )
        else:
            conn.execute(
                "UPDATE accounts SET last_seen = ?, status = ?, active_task_id = ? WHERE account_id = ?",
                (now_ts(), status, active_task_id, account_id),
            )
        conn.commit()
        conn.close()


def format_account(row: dict) -> dict:
    ts = now_ts()
    online = (ts - int(row.get("last_seen") or 0)) <= 120
    return {
        "account_id": row["account_id"],
        "role": row["role"],
        "tier": row["tier"],
        "alias": row["alias"],
        "specialty": row["specialty"],
        "capabilities": json.loads(row.get("capabilities") or "[]"),
        "online": online,
        "status": "busy" if (online and row.get("active_task_id")) else ("online" if online else "offline"),
        "active_task_id": row.get("active_task_id") or "",
        "last_seen": row.get("last_seen") or 0,
        "last_seen_ago_sec": (ts - int(row["last_seen"])) if row.get("last_seen") else None,
    }


def list_accounts_data(role_filter: str = "") -> list:
    with DB_LOCK:
        conn = get_db()
        if role_filter:
            rows = conn.execute("SELECT * FROM accounts WHERE role = ? ORDER BY role, account_id", (role_filter,)).fetchall()
        else:
            rows = conn.execute("SELECT * FROM accounts WHERE role != 'admin' ORDER BY role, account_id").fetchall()
        conn.close()
    return [format_account(dict(r)) for r in rows]


def pick_worker_account(conn: sqlite3.Connection, target: str) -> str:
    """
    If target is an explicit account_id (main or worker), return it directly.
    If target is 'auto' or 'auto:worker' or 'auto:free', pick an online idle worker ONLY (never auto-pick main).
    """
    if target not in ("", "auto", "auto:worker", "auto:free"):
        row = conn.execute("SELECT account_id FROM accounts WHERE account_id = ?", (target,)).fetchone()
        if not row:
            raise ValueError(f"Unknown account: {target}")
        return row["account_id"]

    ts = now_ts()
    workers = conn.execute("SELECT * FROM accounts WHERE role = 'worker' ORDER BY last_seen DESC").fetchall()
    online_idle = [w["account_id"] for w in workers if (ts - int(w["last_seen"] or 0)) <= 120 and not w["active_task_id"]]
    if online_idle:
        return online_idle[0]
    online_any = [w["account_id"] for w in workers if (ts - int(w["last_seen"] or 0)) <= 120]
    if online_any:
        return online_any[0]
    return "auto:worker"


def create_task(sender_id: str, target_account: str, title: str, prompt: str) -> dict:
    ts = now_ts()
    task_id = f"tsk_{ts}_{secrets.token_hex(3)}"
    with DB_LOCK:
        conn = get_db()
        resolved = pick_worker_account(conn, target_account or "auto:worker")
        conn.execute(
            """
            INSERT INTO tasks (task_id, sender_id, target_account, assigned_account, title, prompt, status, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, 'queued', ?, ?)
            """,
            (task_id, sender_id, target_account or "auto:worker", resolved, title or "", prompt, ts, ts),
        )
        conn.execute(
            "INSERT INTO messages (task_id, sender, role, content, created_at) VALUES (?, ?, 'sender', ?, ?)",
            (task_id, sender_id, prompt, ts),
        )
        conn.commit()
        row = dict(conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone())
        conn.close()
    with TASK_COND:
        TASK_COND.notify_all()
    return row


def claim_next_task(account: dict) -> dict | None:
    acc_id = account["account_id"]
    role = account["role"]
    ts = now_ts()
    with DB_LOCK:
        conn = get_db()
        if role == "worker":
            row = conn.execute(
                """
                SELECT * FROM tasks
                WHERE status = 'queued' AND (assigned_account = ? OR assigned_account = 'auto:worker')
                ORDER BY created_at ASC LIMIT 1
                """,
                (acc_id,),
            ).fetchone()
        else:
            row = conn.execute(
                """
                SELECT * FROM tasks
                WHERE status = 'queued' AND assigned_account = ?
                ORDER BY created_at ASC LIMIT 1
                """,
                (acc_id,),
            ).fetchone()
        if not row:
            conn.execute("UPDATE accounts SET last_seen = ?, status = 'online' WHERE account_id = ?", (ts, acc_id))
            conn.commit()
            conn.close()
            return None
        task = dict(row)
        conn.execute(
            "UPDATE tasks SET assigned_account = ?, status = 'accepted', accepted_at = ?, updated_at = ? WHERE task_id = ?",
            (acc_id, ts, ts, task["task_id"]),
        )
        conn.execute(
            "UPDATE accounts SET last_seen = ?, status = 'busy', active_task_id = ? WHERE account_id = ?",
            (ts, task["task_id"], acc_id),
        )
        conn.commit()
        msgs = [dict(m) for m in conn.execute("SELECT sender, role, content, created_at FROM messages WHERE task_id = ? ORDER BY id ASC", (task["task_id"],)).fetchall()]
        task["status"] = "accepted"
        task["assigned_account"] = acc_id
        task["messages"] = msgs
        conn.close()
        return task


def get_task_detail(task_id: str) -> dict | None:
    with DB_LOCK:
        conn = get_db()
        row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
        if not row:
            conn.close()
            return None
        task = dict(row)
        task["messages"] = [
            dict(m)
            for m in conn.execute(
                "SELECT id, sender, role, content, created_at FROM messages WHERE task_id = ? ORDER BY id ASC", (task_id,)
            ).fetchall()
        ]
        task["files"] = [
            dict(f)
            for f in conn.execute(
                "SELECT id, uploader, filename, size_bytes, sha256, created_at, deleted FROM files WHERE task_id = ? AND deleted = 0 ORDER BY id ASC",
                (task_id,),
            ).fetchall()
        ]
        conn.close()
        return task


def update_task_event(account: dict, task_id: str, status: str = "", message: str = "", approval_reason: str = "") -> dict:
    ts = now_ts()
    with DB_LOCK:
        conn = get_db()
        row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
        if not row:
            conn.close()
            raise ValueError(f"Task not found: {task_id}")
        task = dict(row)
        if account["role"] == "worker" and task["assigned_account"] not in (account["account_id"], "auto:worker"):
            conn.close()
            raise PermissionError("Task belongs to another account")
        new_status = status or task["status"]
        if new_status not in ("queued", "accepted", "running", "waiting_approval", "completed", "failed"):
            conn.close()
            raise ValueError(f"Invalid status: {new_status}")
        completed_at = ts if new_status in ("completed", "failed") else task["completed_at"]
        accepted_at = ts if (new_status == "accepted" and not task["accepted_at"]) else task["accepted_at"]
        conn.execute(
            """
            UPDATE tasks SET status = ?, approval_reason = ?, updated_at = ?, accepted_at = ?, completed_at = ?
            WHERE task_id = ?
            """,
            (new_status, approval_reason or task["approval_reason"], ts, accepted_at, completed_at, task_id),
        )
        if message:
            conn.execute(
                "INSERT INTO messages (task_id, sender, role, content, created_at) VALUES (?, ?, ?, ?, ?)",
                (task_id, account["account_id"], account["role"], message, ts),
            )
        if new_status in ("completed", "failed"):
            conn.execute(
                "UPDATE accounts SET active_task_id = '', status = 'online', last_seen = ? WHERE account_id = ?",
                (ts, account["account_id"]),
            )
        else:
            conn.execute(
                "UPDATE accounts SET last_seen = ?, status = 'busy', active_task_id = ? WHERE account_id = ?",
                (ts, task_id, account["account_id"]),
            )
        conn.commit()
        conn.close()
    if new_status == "queued":
        with TASK_COND:
            TASK_COND.notify_all()
    return get_task_detail(task_id)


def register_dynamic_worker(register_key: str, account_id: str = "", alias: str = "", capabilities=None) -> dict:
    cfg = load_hub_secrets()
    expected = cfg.get("worker_register_key", "")
    if not expected or register_key != expected:
        raise PermissionError("Invalid worker_register_key")
    aid = (account_id or "").strip() or f"worker-{secrets.token_hex(3)}"
    if not aid.replace("-", "").replace("_", "").isalnum():
        raise ValueError("account_id must be alphanumeric/-/_")
    with DB_LOCK:
        conn = get_db()
        existing = conn.execute("SELECT * FROM accounts WHERE account_id = ?", (aid,)).fetchone()
        if existing:
            row = dict(existing)
            if row["role"] != "worker":
                conn.close()
                raise PermissionError("Cannot overwrite non-worker account")
            conn.execute(
                "UPDATE accounts SET alias = ?, capabilities = ?, last_seen = ?, status = 'online' WHERE account_id = ?",
                (alias or row["alias"], json.dumps(capabilities or json.loads(row["capabilities"]), ensure_ascii=False), now_ts(), aid),
            )
            conn.commit()
            conn.close()
            return {"account_id": aid, "role": "worker", "token": row["token"], "reused": True}
        tok = f"mh_w_{secrets.token_urlsafe(24)}"
        conn.execute(
            """
            INSERT INTO accounts (account_id, role, tier, token, alias, specialty, capabilities, status, last_seen, meta)
            VALUES (?, 'worker', 'free', ?, ?, '动态接入指纹浏览器小号', ?, 'online', ?, '{}')
            """,
            (aid, tok, alias or aid, json.dumps(capabilities or [], ensure_ascii=False), now_ts()),
        )
        conn.commit()
        conn.close()
        return {"account_id": aid, "role": "worker", "token": tok, "reused": False}


# ---------- MCP Tool Definitions ----------
MCP_TOOLS = [
    {
        "name": "list_accounts",
        "description": "List all main Muse accounts (Edge 300B, explicit routing) and online/offline worker accounts in the dynamic pool, including specialty notes and live busy/idle status.",
        "annotations": {"readOnlyHint": True, "destructiveHint": False, "openWorldHint": False},
        "inputSchema": {
            "type": "object",
            "properties": {"role": {"type": "string", "description": "Optional filter: 'main' or 'worker'"}},
        },
    },
    {
        "name": "send_task",
        "description": "Dispatch a pure business task to a named main account (e.g. 'ke971225'), a named worker, or 'auto:worker' to automatically pick an idle worker. Keep prompt pure business text (no shell commands).",
        "annotations": {"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False},
        "inputSchema": {
            "type": "object",
            "properties": {
                "target_account": {"type": "string", "default": "auto:worker"},
                "title": {"type": "string"},
                "prompt": {"type": "string"},
            },
            "required": ["prompt"],
        },
    },
    {
        "name": "list_tasks",
        "description": "List recent tasks optionally filtered by status or account_id.",
        "annotations": {"readOnlyHint": True, "destructiveHint": False, "openWorldHint": False},
        "inputSchema": {
            "type": "object",
            "properties": {
                "account_id": {"type": "string"},
                "status": {"type": "string"},
                "limit": {"type": "integer", "default": 20},
            },
        },
    },
    {
        "name": "get_task",
        "description": "Get full task status (queued/accepted/running/waiting_approval/completed/failed), message history, and uploaded file list.",
        "annotations": {"readOnlyHint": True, "destructiveHint": False, "openWorldHint": False},
        "inputSchema": {
            "type": "object",
            "properties": {"task_id": {"type": "string"}},
            "required": ["task_id"],
        },
    },
    {
        "name": "reply_task",
        "description": "Send follow-up instructions, approval confirmation, or revision feedback on an existing task and optionally re-queue it.",
        "annotations": {"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False},
        "inputSchema": {
            "type": "object",
            "properties": {
                "task_id": {"type": "string"},
                "message": {"type": "string"},
                "requeue": {"type": "boolean", "default": True},
            },
            "required": ["task_id", "message"],
        },
    },
    {
        "name": "poll_task",
        "description": "Read-only check/claim of the next queued task assigned to the authenticated account. Supports long-polling via wait_sec (0..25).",
        "annotations": {"readOnlyHint": True, "destructiveHint": False, "openWorldHint": False},
        "inputSchema": {
            "type": "object",
            "properties": {"wait_sec": {"type": "integer", "default": 0}},
        },
    },
    {
        "name": "report_task",
        "description": "Update task status (accepted/running/waiting_approval/completed/failed) and post a progress message or approval blocker.",
        "annotations": {"readOnlyHint": False, "destructiveHint": False, "openWorldHint": False},
        "inputSchema": {
            "type": "object",
            "properties": {
                "task_id": {"type": "string"},
                "status": {"type": "string"},
                "message": {"type": "string"},
                "approval_reason": {"type": "string"},
            },
            "required": ["task_id"],
        },
    },
]


def handle_mcp_tool(account: dict, name: str, args: dict):
    if name == "list_accounts":
        return {"accounts": list_accounts_data(args.get("role", ""))}
    if name == "send_task":
        if account["role"] not in ("admin", "main"):
            raise PermissionError("Only admin or main accounts can dispatch tasks")
        return create_task(account["account_id"], args.get("target_account", "auto:worker"), args.get("title", ""), args["prompt"])
    if name == "list_tasks":
        limit = min(int(args.get("limit") or 20), 100)
        with DB_LOCK:
            conn = get_db()
            q = "SELECT * FROM tasks WHERE 1=1"
            params = []
            if args.get("account_id"):
                q += " AND assigned_account = ?"
                params.append(args["account_id"])
            if args.get("status"):
                q += " AND status = ?"
                params.append(args["status"])
            q += " ORDER BY created_at DESC LIMIT ?"
            params.append(limit)
            rows = [dict(r) for r in conn.execute(q, params).fetchall()]
            conn.close()
        return {"tasks": rows}
    if name == "get_task":
        detail = get_task_detail(args["task_id"])
        if not detail:
            raise ValueError("Task not found")
        return detail
    if name == "reply_task":
        if account["role"] not in ("admin", "main"):
            raise PermissionError("Only admin or main accounts can reply/requeue tasks")
        new_status = "queued" if args.get("requeue", True) else ""
        return update_task_event(account, args["task_id"], status=new_status, message=args["message"])
    if name == "poll_task":
        wait_sec = max(0, min(int(args.get("wait_sec") or 0), 25))
        task = claim_next_task(account)
        if not task and wait_sec > 0:
            deadline = time.time() + wait_sec
            while time.time() < deadline:
                with TASK_COND:
                    TASK_COND.wait(timeout=min(2.0, max(0.1, deadline - time.time())))
                task = claim_next_task(account)
                if task:
                    break
        return {"task": task, "account_id": account["account_id"]}
    if name == "report_task":
        return update_task_event(
            account,
            args["task_id"],
            status=args.get("status", ""),
            message=args.get("message", ""),
            approval_reason=args.get("approval_reason", ""),
        )
    raise ValueError(f"Unknown tool: {name}")


class HubHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        print(f"[HUB] {self.address_string()} {fmt % args}", flush=True)

    def send_json(self, code: int, obj: dict):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def read_json_body(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        if length > 4 * 1024 * 1024:
            raise ValueError("JSON body too large")
        raw = self.rfile.read(length)
        return json.loads(raw.decode("utf-8"))

    def require_auth(self):
        auth = (self.headers.get("Authorization") or "").strip()
        if auth.lower().startswith("bearer "):
            tok = auth[7:].strip()
        elif auth:
            tok = auth
        else:
            tok = (self.headers.get("X-API-Key") or self.headers.get("X-Api-Key") or "").strip()
        acc = auth_account(tok)
        if not acc:
            self.send_json(401, {"error": "Unauthorized"})
            return None
        return acc

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)

        if path == "/health":
            self.send_json(200, {"ok": True, "service": "muse-hub", "ts": now_ts()})
            return

        acc = self.require_auth()
        if not acc:
            return

        try:
            if path in ("/", "/api/worker/ping"):
                touch_account(acc["account_id"], "online")
                self.send_json(200, {"ok": True, "account_id": acc["account_id"], "role": acc["role"], "ts": now_ts()})
                return
            if path == "/api/accounts":
                self.send_json(200, {"accounts": list_accounts_data(qs.get("role", [""])[0])})
                return

            if path == "/api/tasks":
                limit = min(int(qs.get("limit", ["20"])[0]), 100)
                res = handle_mcp_tool(acc, "list_tasks", {
                    "account_id": qs.get("account_id", [""])[0],
                    "status": qs.get("status", [""])[0],
                    "limit": limit,
                })
                self.send_json(200, res)
                return

            if path.startswith("/api/tasks/"):
                parts = path.strip("/").split("/")
                if len(parts) == 3:
                    detail = get_task_detail(parts[2])
                    if not detail:
                        self.send_json(404, {"error": "Task not found"})
                        return
                    self.send_json(200, detail)
                    return

            if path.startswith("/api/files/download/"):
                file_id = int(path.rstrip("/").split("/")[-1])
                del_after = qs.get("delete", ["0"])[0] == "1"
                with DB_LOCK:
                    conn = get_db()
                    frow = conn.execute("SELECT * FROM files WHERE id = ? AND deleted = 0", (file_id,)).fetchone()
                    conn.close()
                if not frow:
                    self.send_json(404, {"error": "File not found"})
                    return
                fpath = Path(frow["storage_path"])
                if not fpath.exists():
                    self.send_json(404, {"error": "File missing on disk"})
                    return
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Content-Length", str(frow["size_bytes"]))
                self.send_header("X-File-Name", urllib.parse.quote(frow["filename"]))
                self.send_header("X-File-Sha256", frow["sha256"])
                self.end_headers()
                with open(fpath, "rb") as f:
                    while True:
                        chunk = f.read(65536)
                        if not chunk:
                            break
                        self.wfile.write(chunk)
                if del_after:
                    try:
                        fpath.unlink(missing_ok=True)
                    except Exception:
                        pass
                    with DB_LOCK:
                        conn = get_db()
                        conn.execute("UPDATE files SET deleted = 1 WHERE id = ?", (file_id,))
                        conn.commit()
                        conn.close()
                return

            if path == "/api/worker/poll":
                wait_sec = int(qs.get("wait", ["0"])[0])
                res = handle_mcp_tool(acc, "poll_task", {"wait_sec": wait_sec})
                self.send_json(200, res)
                return

            self.send_json(404, {"error": "Not found"})
        except Exception as e:
            self.send_json(400, {"error": str(e)})

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path

        if path == "/api/register":
            try:
                body = self.read_json_body()
                res = register_dynamic_worker(
                    body.get("register_key", ""),
                    body.get("account_id", ""),
                    body.get("alias", ""),
                    body.get("capabilities", []),
                )
                self.send_json(200, res)
            except PermissionError as e:
                self.send_json(403, {"error": str(e)})
            except Exception as e:
                self.send_json(400, {"error": str(e)})
            return

        acc = self.require_auth()
        if not acc:
            return

        try:
            if path == "/mcp":
                req = self.read_json_body()
                req_id = req.get("id")
                method = req.get("method", "")
                params = req.get("params") or {}

                if method == "initialize":
                    touch_account(acc["account_id"], "online")
                    self.send_json(200, {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "protocolVersion": "2024-11-05",
                            "capabilities": {"tools": {}},
                            "serverInfo": {"name": "muse-hub", "version": "1.0.0"},
                        },
                    })
                    return
                if method == "notifications/initialized":
                    self.send_response(HTTPStatus.NO_CONTENT)
                    self.end_headers()
                    return
                if method == "tools/list":
                    # Workers only see worker-safe tools
                    tools = MCP_TOOLS if acc["role"] in ("admin", "main") else [
                        t for t in MCP_TOOLS if t["name"] in ("poll_task", "report_task", "get_task")
                    ]
                    self.send_json(200, {"jsonrpc": "2.0", "id": req_id, "result": {"tools": tools}})
                    return
                if method == "tools/call":
                    tname = params.get("name", "")
                    targs = params.get("arguments") or {}
                    try:
                        out = handle_mcp_tool(acc, tname, targs)
                        self.send_json(200, {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {"content": [{"type": "text", "text": json.dumps(out, ensure_ascii=False)}]},
                        })
                    except Exception as te:
                        self.send_json(200, {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {"isError": True, "content": [{"type": "text", "text": str(te)}]},
                        })
                    return

                self.send_json(200, {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Method not found: {method}"}})
                return

            body = self.read_json_body()
            if path == "/api/worker/ping":
                touch_account(acc["account_id"], "online")
                self.send_json(200, {"ok": True, "account_id": acc["account_id"], "role": acc["role"], "ts": now_ts()})
                return
            if path == "/api/worker/claim" or path == "/api/worker/poll":
                res = handle_mcp_tool(acc, "poll_task", {"wait_sec": int(body.get("wait_sec") or 0)})
                self.send_json(200, res)
                return
            if path == "/api/worker/progress":
                res = update_task_event(acc, body["task_id"], status=body.get("status", "running"), message=body.get("message", ""))
                self.send_json(200, res)
                return
            if path == "/api/worker/approval":
                res = update_task_event(acc, body["task_id"], status="waiting_approval", message=body.get("message", ""), approval_reason=body.get("reason", "需要主页人工确认"))
                self.send_json(200, res)
                return
            if path == "/api/worker/complete":
                st = body.get("status", "completed")
                if st == "done":
                    st = "completed"
                res = update_task_event(acc, body["task_id"], status=st, message=body.get("note", body.get("message", "已完成")))
                self.send_json(200, res)
                return
            if path == "/api/tasks":
                res = handle_mcp_tool(acc, "send_task", body)
                self.send_json(200, res)
                return
            if path.startswith("/api/tasks/") and path.endswith("/reply"):
                tid = path.strip("/").split("/")[2]
                res = handle_mcp_tool(acc, "reply_task", {"task_id": tid, "message": body["message"], "requeue": body.get("requeue", True)})
                self.send_json(200, res)
                return

            self.send_json(404, {"error": "Not found"})
        except PermissionError as e:
            self.send_json(403, {"error": str(e)})
        except Exception as e:
            self.send_json(400, {"error": str(e)})

    def do_PUT(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        acc = self.require_auth()
        if not acc:
            return
        if not path.startswith("/api/files/upload/"):
            self.send_json(404, {"error": "Not found"})
            return
        try:
            parts = path[len("/api/files/upload/"):].split("/", 1)
            if len(parts) != 2:
                raise ValueError("Use /api/files/upload/<task_id>/<filename>")
            task_id, raw_name = parts
            filename = Path(urllib.parse.unquote(raw_name)).name
            length = int(self.headers.get("Content-Length") or 0)
            if length <= 0 or length > MAX_FILE_BYTES:
                raise ValueError(f"Invalid Content-Length: {length}")

            tdir = FILES_DIR / task_id
            tdir.mkdir(parents=True, exist_ok=True)
            dest = tdir / f"{now_ts()}_{filename}"
            h = hashlib.sha256()
            remaining = length
            with open(dest, "wb") as f:
                while remaining > 0:
                    chunk = self.rfile.read(min(65536, remaining))
                    if not chunk:
                        break
                    f.write(chunk)
                    h.update(chunk)
                    remaining -= len(chunk)
            if remaining != 0:
                dest.unlink(missing_ok=True)
                raise ValueError("Incomplete upload")

            sha = h.hexdigest()
            with DB_LOCK:
                conn = get_db()
                cur = conn.execute(
                    "INSERT INTO files (task_id, uploader, filename, size_bytes, sha256, storage_path, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (task_id, acc["account_id"], filename, length, sha, str(dest), now_ts()),
                )
                fid = cur.lastrowid
                conn.commit()
                conn.close()
            self.send_json(200, {"ok": True, "file_id": fid, "task_id": task_id, "filename": filename, "size_bytes": length, "sha256": sha})
        except Exception as e:
            self.send_json(400, {"error": str(e)})


def cleanup_loop():
    while True:
        time.sleep(600)
        try:
            cutoff = now_ts() - FILE_TTL_SEC
            with DB_LOCK:
                conn = get_db()
                old_files = conn.execute("SELECT id, storage_path FROM files WHERE deleted = 0 AND created_at < ?", (cutoff,)).fetchall()
                for row in old_files:
                    Path(row["storage_path"]).unlink(missing_ok=True)
                    conn.execute("UPDATE files SET deleted = 1 WHERE id = ?", (row["id"],))
                # If disk usage > 82%, prune oldest files
                usage = shutil.disk_usage(str(FILES_DIR))
                if usage.used / usage.total > 0.82:
                    extra = conn.execute("SELECT id, storage_path FROM files WHERE deleted = 0 ORDER BY created_at ASC LIMIT 20").fetchall()
                    for row in extra:
                        Path(row["storage_path"]).unlink(missing_ok=True)
                        conn.execute("UPDATE files SET deleted = 1 WHERE id = ?", (row["id"],))
                conn.commit()
                conn.close()
        except Exception:
            pass


if __name__ == "__main__":
    init_db()
    seed_from_config()
    threading.Thread(target=cleanup_loop, daemon=True).start()
    srv = ThreadingHTTPServer((HOST, PORT), HubHandler)
    print(f"Muse Hub listening on http://{HOST}:{PORT}", flush=True)
    srv.serve_forever()
