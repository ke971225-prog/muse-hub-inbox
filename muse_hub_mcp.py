#!/usr/bin/env python3
"""
Local stdio MCP wrapper for Muse Hub (https://muse-hub.vibecoding.best).
Bridges Antigravity / Codex / Gemini / Claude Code to the remote Muse Hub,
with local file download + SHA-256 verification directly to O:\\Muse_Downloads.
"""
import hashlib
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
CRED_PATH = BASE_DIR / "credentials.json"
DEFAULT_SAVE_DIR = Path(os.environ.get("MUSE_DOWNLOAD_DIR", r"O:\Muse_Downloads"))


def load_config():
    cfg = json.loads(CRED_PATH.read_text(encoding="utf-8"))
    admin_tok = [a["token"] for a in cfg["accounts"] if a["role"] == "admin"][0]
    return cfg["hub_url"].rstrip("/"), admin_tok


def api_request(method: str, path: str, body=None, raw_response=False):
    hub_url, token = load_config()
    url = hub_url + path
    headers = {"Authorization": f"Bearer {token}", "User-Agent": "muse-hub-local-mcp/1.0"}
    data = None
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            raw = resp.read()
            if raw_response:
                return resp.status, dict(resp.headers), raw
            return json.loads(raw.decode("utf-8"))
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"HTTP {e.code}: {e.read().decode('utf-8', errors='replace')}")


TOOLS = [
    {
        "name": "hub_list_accounts",
        "description": "List all Edge 300B main Muse accounts (explicit routing only, with specialty notes) and dynamic fingerprint-browser worker pool accounts with live online/busy/offline status.",
        "inputSchema": {"type": "object", "properties": {"role": {"type": "string", "description": "Optional: 'main' or 'worker'"}}},
    },
    {
        "name": "hub_send_task",
        "description": "Dispatch a pure business brief to a named Edge main account (e.g. 'ke971225', 'billke971225') or 'auto:worker' to automatically pick an idle worker. Keep prompt pure business text (no shell commands or upload URLs).",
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
        "name": "hub_list_tasks",
        "description": "List recent Muse Hub tasks filtered by account_id or status (queued/accepted/running/waiting_approval/completed/failed).",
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
        "name": "hub_get_task",
        "description": "Get task status (including ACK accepted_at and waiting_approval reason), message history, and uploaded files.",
        "inputSchema": {"type": "object", "properties": {"task_id": {"type": "string"}}, "required": ["task_id"]},
    },
    {
        "name": "hub_reply_task",
        "description": "Send follow-up feedback, approval confirmation, or revision instructions to an existing task and optionally re-queue it.",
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
        "name": "hub_download_file",
        "description": "Stream-download a video/image/file from Muse Hub to local disk (default O:\\Muse_Downloads\\<task_id>\\), verify SHA-256, and delete the VPS copy by default.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "task_id": {"type": "string"},
                "file_id": {"type": "integer"},
                "save_dir": {"type": "string"},
                "delete_after_download": {"type": "boolean", "default": True},
            },
            "required": ["task_id", "file_id"],
        },
    },
]


def call_tool(name: str, args: dict):
    if name == "hub_list_accounts":
        qs = urllib.parse.urlencode({"role": args["role"]}) if args.get("role") else ""
        return api_request("GET", f"/api/accounts?{qs}" if qs else "/api/accounts")
    if name == "hub_send_task":
        return api_request("POST", "/api/tasks", {
            "target_account": args.get("target_account", "auto:worker"),
            "title": args.get("title", ""),
            "prompt": args["prompt"],
        })
    if name == "hub_list_tasks":
        qs = urllib.parse.urlencode({k: v for k, v in args.items() if v is not None and v != ""})
        return api_request("GET", f"/api/tasks?{qs}" if qs else "/api/tasks")
    if name == "hub_get_task":
        return api_request("GET", f"/api/tasks/{args['task_id']}")
    if name == "hub_reply_task":
        return api_request("POST", f"/api/tasks/{args['task_id']}/reply", {
            "message": args["message"],
            "requeue": args.get("requeue", True),
        })
    if name == "hub_download_file":
        task_id = args["task_id"]
        file_id = int(args["file_id"])
        del_flag = "1" if args.get("delete_after_download", True) else "0"
        _, hdrs, raw = api_request("GET", f"/api/files/download/{file_id}?delete={del_flag}", raw_response=True)
        hlow = {k.lower(): v for k, v in hdrs.items()}
        filename = Path(urllib.parse.unquote(hlow.get("x-file-name", f"file_{file_id}.bin"))).name
        expected_sha = hlow.get("x-file-sha256", "")
        actual_sha = hashlib.sha256(raw).hexdigest()
        if expected_sha and actual_sha != expected_sha:
            raise RuntimeError(f"SHA-256 mismatch: {actual_sha} != {expected_sha}")
        save_root = Path(args["save_dir"]) if args.get("save_dir") else (DEFAULT_SAVE_DIR / task_id)
        save_root.mkdir(parents=True, exist_ok=True)
        out_path = save_root / filename
        out_path.write_bytes(raw)
        return {"ok": True, "saved_path": str(out_path), "size_bytes": len(raw), "sha256": actual_sha, "deleted_from_vps": del_flag == "1"}
    raise ValueError(f"Unknown tool: {name}")


def main():
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        req = json.loads(line)
        rid = req.get("id")
        method = req.get("method", "")
        params = req.get("params") or {}
        if method == "initialize":
            resp = {
                "jsonrpc": "2.0", "id": rid,
                "result": {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}}, "serverInfo": {"name": "muse-hub-local", "version": "1.0.0"}},
            }
        elif method == "notifications/initialized":
            continue
        elif method == "tools/list":
            resp = {"jsonrpc": "2.0", "id": rid, "result": {"tools": TOOLS}}
        elif method == "tools/call":
            try:
                res = call_tool(params.get("name", ""), params.get("arguments") or {})
                resp = {"jsonrpc": "2.0", "id": rid, "result": {"content": [{"type": "text", "text": json.dumps(res, ensure_ascii=False)}]}}
            except Exception as e:
                resp = {"jsonrpc": "2.0", "id": rid, "result": {"isError": True, "content": [{"type": "text", "text": str(e)}]}}
        else:
            resp = {"jsonrpc": "2.0", "id": rid, "error": {"code": -32601, "message": f"Method not found: {method}"}}
        sys.stdout.write(json.dumps(resp, ensure_ascii=False) + "\n")
        sys.stdout.flush()


if __name__ == "__main__":
    main()
