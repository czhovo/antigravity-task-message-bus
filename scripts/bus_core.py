"""Core SQLite WAL message bus and task registry for task-message-bus plugin."""

from __future__ import annotations

import json
import os
import platform
import shutil
import socket
import sqlite3
import subprocess
import threading
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone
from typing import Any

import relay_client

DEFAULT_TTL_SECONDS = 7 * 24 * 3600
RUNNING_FRESH_SECONDS = 120
WAKE_COOLDOWN_SECONDS = 10
DEFAULT_DELIVERY_GRACE_SECONDS = 3.0
SWEEP_WAKE_COOLDOWN_SECONDS = 20.0
MAX_SWEEP_WAKE_ATTEMPTS = 1


def get_local_node_id() -> str:
    return relay_client.load_relay_config()["nodeId"]


def get_data_dir() -> str:
    env_dir = os.environ.get("TASK_BUS_DATA_DIR")
    if env_dir:
        return os.path.abspath(env_dir)
    return os.path.join(os.path.expanduser("~"), ".gemini", "antigravity", "task_bus")


def get_db_path() -> str:
    data_dir = get_data_dir()
    os.makedirs(data_dir, exist_ok=True)
    return os.path.join(data_dir, "bus.sqlite3")


def get_app_wake_queue_dir() -> str:
    d = os.path.join(get_data_dir(), "app_wake_queue")
    os.makedirs(d, exist_ok=True)
    return d


def get_app_wake_results_dir() -> str:
    d = os.path.join(get_data_dir(), "app_wake_results")
    os.makedirs(d, exist_ok=True)
    return d


def get_ls_endpoint_path() -> str:
    data_dir = get_data_dir()
    os.makedirs(data_dir, exist_ok=True)
    return os.path.join(data_dir, "ls_endpoint.json")


def _normalize_ls_address(addr: str) -> str:
    s = str(addr or "").strip()
    if s.lower().startswith("localhost:"):
        return "127.0.0.1:" + s[len("localhost:"):]
    return s


def _is_ls_address_reachable(addr: str, timeout: float = 0.25) -> bool:
    norm = _normalize_ls_address(addr)
    if ":" not in norm:
        return False
    host, port_str = norm.rsplit(":", 1)
    host = host.strip("[]")
    try:
        port = int(port_str)
        if port <= 0 or port > 65535:
            return False
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except Exception:
        return False


def save_ls_endpoint_from_env() -> bool:
    """Persist ANTIGRAVITY_LS_ADDRESS and ANTIGRAVITY_CSRF_TOKEN when available in env
    so background processes (mcp_server, relay_daemon) can query official ConversationService.
    Probes reachability first to prevent stale hook processes from overwriting with a dead port.
    """
    addr = _normalize_ls_address(os.environ.get("ANTIGRAVITY_LS_ADDRESS") or "")
    token = str(os.environ.get("ANTIGRAVITY_CSRF_TOKEN") or "").strip()
    if not addr or not token:
        return False
    if not _is_ls_address_reachable(addr):
        return False
    ep_path = get_ls_endpoint_path()
    try:
        if os.path.isfile(ep_path):
            with open(ep_path, "r", encoding="utf-8") as f:
                existing = json.load(f)
            if existing.get("address") == addr and existing.get("csrfToken") == token:
                return True
    except Exception:
        pass
    try:
        tmp = ep_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(
                {"address": addr, "csrfToken": token, "updatedAt": utc_now_iso()},
                f,
                ensure_ascii=False,
                indent=2,
            )
        try:
            os.chmod(tmp, 0o600)
        except Exception:
            pass
        os.replace(tmp, ep_path)
        return True
    except Exception as exc:
        log_error("save_ls_endpoint_from_env", exc)
        return False


def load_ls_endpoint() -> tuple[str, str]:
    addr = _normalize_ls_address(os.environ.get("ANTIGRAVITY_LS_ADDRESS") or "")
    token = str(os.environ.get("ANTIGRAVITY_CSRF_TOKEN") or "").strip()
    if addr and token and _is_ls_address_reachable(addr):
        return addr, token
    ep_path = get_ls_endpoint_path()
    if os.path.isfile(ep_path):
        try:
            with open(ep_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            cached_addr = _normalize_ls_address(data.get("address") or "")
            cached_token = str(data.get("csrfToken") or "").strip()
            if cached_addr and cached_token:
                return cached_addr, cached_token
        except Exception:
            pass
    if addr and token:
        return addr, token
    return "", ""


def query_conversation_run_state(conversation_id: str, *, timeout: float = 1.5) -> dict[str, Any]:
    """Query official product.v1.ConversationService/GetConversation for authoritative runState.
    Returns: {"available": bool, "runState": str, "updateTime": str, "error": str}
    """
    cid = (conversation_id or "").strip()
    if not cid:
        return {"available": False, "runState": "", "error": "empty_conversation_id"}
    addr, token = load_ls_endpoint()
    if not addr or not token:
        return {"available": False, "runState": "", "error": "missing_ls_endpoint"}
    url = f"http://{addr}/product.v1.ConversationService/GetConversation"
    body = json.dumps({"conversationId": cid}).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        headers={
            "Content-Type": "application/json",
            "Connect-Protocol-Version": "1",
            "x-antigravity-csrf-token": token,
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8", errors="replace"))
        state = data.get("state") or (data.get("conversation") or {}).get("state") or {}
        run_state = str(state.get("runState") or "").strip()
        if not run_state:
            return {"available": False, "runState": "", "error": "empty_run_state"}
        return {
            "available": True,
            "runState": run_state,
            "updateTime": str(state.get("updateTime") or ""),
        }
    except Exception as exc:
        return {"available": False, "runState": "", "error": f"{type(exc).__name__}: {exc}"}


def infer_unregistered_source(conversation_id: str) -> str:
    cid = (conversation_id or "").strip()
    if not cid or any(ch in cid for ch in ("/", "\\", "..")):
        return "unknown"
    home = os.path.expanduser("~")
    app_base = os.environ.get("TASK_BUS_APP_ROOT") or os.path.join(home, ".gemini", "antigravity")
    if (
        os.path.isdir(os.path.join(app_base, "brain", cid))
        or os.path.isfile(os.path.join(app_base, "conversations", f"{cid}.pb"))
        or os.path.isfile(os.path.join(app_base, "conversations", f"{cid}.db"))
    ):
        return "app"
    cli_base = os.environ.get("TASK_BUS_CLI_ROOT") or os.path.join(home, ".gemini", "antigravity-cli")
    if (
        os.path.isdir(os.path.join(cli_base, "brain", cid))
        or os.path.isfile(os.path.join(cli_base, "conversations", f"{cid}.pb"))
        or os.path.isfile(os.path.join(cli_base, "conversations", f"{cid}.db"))
    ):
        return "cli"
    return "unknown"


def _get_session_base_dir(source: str) -> str | None:
    src = (source or "").strip().lower()
    home = os.path.expanduser("~")
    if src == "app":
        return os.environ.get("TASK_BUS_APP_ROOT") or os.path.join(home, ".gemini", "antigravity")
    if src == "cli":
        return os.environ.get("TASK_BUS_CLI_ROOT") or os.path.join(home, ".gemini", "antigravity-cli")
    return None


def inspect_target_runtime_state(conversation_id: str, source: str) -> dict[str, Any]:
    """Inspect target session's transcript.jsonl and .db-wal to avoid redundant wake-ups
    when the target is actively running or has pending background tasks / subagents / timers.
    """
    cid = (conversation_id or "").strip()
    base = _get_session_base_dir(source)
    if not cid or not base or any(ch in cid for ch in ("/", "\\", "..")):
        return {"state": "unknown", "shouldWake": True, "reasons": []}

    tp = os.path.join(base, "brain", cid, ".system_generated", "logs", "transcript.jsonl")
    wal = os.path.join(base, "conversations", f"{cid}.db-wal")
    if not os.path.isfile(tp):
        return {"state": "unknown", "shouldWake": True, "reasons": []}

    now = time.time()
    try:
        st = os.stat(tp)
        tp_age = max(0.0, now - st.st_mtime)
        wal_age = max(0.0, now - os.path.getmtime(wal)) if os.path.isfile(wal) else 999999.0
        min_age = min(tp_age, wal_age)

        read_size = min(st.st_size, 131072)
        with open(tp, "rb") as f:
            if st.st_size > read_size:
                f.seek(st.st_size - read_size)
            raw = f.read(read_size).decode("utf-8", errors="replace")

        steps: list[dict[str, Any]] = []
        for ln in raw.splitlines():
            s = ln.strip()
            if not s or not s.startswith("{"):
                continue
            try:
                steps.append(json.loads(s))
            except Exception:
                continue

        if not steps:
            return {"state": "truly_idle", "shouldWake": True, "reasons": []}

        last_closed_idx = -1
        last_trigger_idx = -1
        last_restart_idx = -1
        for i, step in enumerate(steps):
            t = step.get("type")
            st_str = str(step.get("status") or "")
            content = str(step.get("content") or "")
            if t == "USER_INPUT":
                last_trigger_idx = i
            elif t == "PLANNER_RESPONSE":
                tcs = step.get("tool_calls") or []
                tc_names = {tc.get("name") for tc in tcs if isinstance(tc, dict)}
                if tcs and "swarm_wait" not in tc_names:
                    last_trigger_idx = i
                elif st_str in ("DONE", "ERROR", "CANCELED"):
                    last_closed_idx = i
            elif t == "ERROR_MESSAGE":
                last_closed_idx = i
            elif t == "SYSTEM_MESSAGE" and "stopped due to server restart" in content:
                last_restart_idx = i
                prev_t = steps[i - 1].get("type") if i > 0 else None
                if prev_t != "USER_INPUT":
                    last_closed_idx = i

        active_steps: list[Any] = []
        for i, step in enumerate(steps):
            if i <= last_restart_idx:
                continue
            if str(step.get("status") or "") not in ("RUNNING", "PENDING", "WAITING", "IN_PROGRESS"):
                continue
            has_later_sys = any(
                steps[j].get("type") == "SYSTEM_MESSAGE"
                for j in range(i + 1, len(steps))
            )
            if i > last_closed_idx or not has_later_sys:
                active_steps.append(step.get("step_index", i))

        reasons: list[str] = []
        if active_steps and min_age < 7200:
            reasons.append(f"active_steps={active_steps}")
        if last_trigger_idx > last_closed_idx and min_age < 1800:
            reasons.append(f"unclosed_turn(trigger={last_trigger_idx},closed={last_closed_idx})")
        if wal_age < 5.0:
            reasons.append(f"wal_recent({wal_age:.1f}s)")

        if active_steps and min_age < 7200:
            return {"state": "waiting_bg", "shouldWake": False, "reasons": reasons}
        if (last_trigger_idx > last_closed_idx and min_age < 1800) or wal_age < 5.0:
            return {"state": "running", "shouldWake": False, "reasons": reasons}
        return {"state": "truly_idle", "shouldWake": True, "reasons": []}
    except Exception as exc:
        log_error("inspect_target_runtime_state", exc)
        return {"state": "unknown", "shouldWake": True, "reasons": []}


def _is_delivery_still_pending(
    msg_id: int, recipient_id: str, conn: sqlite3.Connection | None = None
) -> bool:
    if conn is not None:
        row = conn.execute(
            "SELECT status FROM deliveries WHERE msg_id = ? AND recipient_id = ?",
            (msg_id, recipient_id),
        ).fetchone()
    else:
        with _connect() as c:
            row = c.execute(
                "SELECT status FROM deliveries WHERE msg_id = ? AND recipient_id = ?",
                (msg_id, recipient_id),
            ).fetchone()
    return row is not None and str(row["status"]) == "pending"


def _get_delivery_info(msg_id: int, recipient_id: str) -> dict[str, Any]:
    with _connect() as conn:
        row = conn.execute(
            "SELECT status, delivered_at, delivered_via_event FROM deliveries WHERE msg_id = ? AND recipient_id = ?",
            (msg_id, recipient_id),
        ).fetchone()
    if row is None:
        return {"status": "unknown", "deliveredViaEvent": ""}
    return {
        "status": str(row["status"] or ""),
        "deliveredAt": row["delivered_at"],
        "deliveredViaEvent": str(row["delivered_via_event"] or ""),
    }


def _wait_for_hook_delivery(msg_id: int, recipient_id: str, grace_seconds: float) -> tuple[bool, dict[str, Any]]:
    """Wait up to grace_seconds to see if target hooks consume the message.
    Returns (was_delivered, delivery_info).
    """
    info = _get_delivery_info(msg_id, recipient_id)
    if info["status"] == "delivered":
        return True, info
    deadline = time.time() + max(0.0, float(grace_seconds or 0.0))
    while time.time() < deadline:
        time.sleep(min(0.25, max(0.05, deadline - time.time())))
        info = _get_delivery_info(msg_id, recipient_id)
        if info["status"] == "delivered":
            return True, info
    return False, info


def _has_pending_app_wake_file(conversation_id: str) -> bool:
    cid_lower = (conversation_id or "").strip().lower()
    if not cid_lower:
        return False
    queue_dir = os.path.join(get_data_dir(), "app_wake_queue")
    if not os.path.isdir(queue_dir):
        return False
    try:
        for fname in os.listdir(queue_dir):
            if not fname.endswith(".json") or fname.startswith("."):
                continue
            fpath = os.path.join(queue_dir, fname)
            try:
                with open(fpath, "r", encoding="utf-8") as f:
                    payload = json.load(f)
                if str(payload.get("targetConversationId") or "").strip().lower() == cid_lower:
                    return True
            except Exception:
                continue
    except Exception:
        pass
    return False


def _read_app_wake_result(wake_id: str) -> dict[str, Any]:
    wid = str(wake_id or "").strip()
    if not wid or any(ch in wid for ch in ("/", "\\", "..")):
        return {}
    path = os.path.join(get_app_wake_results_dir(), f"{wid}.json")
    if not os.path.isfile(path):
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _check_target_busy_for_wake(
    conversation_id: str,
    target_src: str,
    *,
    task_status: str = "",
    task_last_seen_at: float = 0.0,
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """Determine if a target session is actively running or waiting on background tasks
    so we MUST NOT inject a wake message into its queue.
    Returns (suppress_action_or_None, ls_state).
    """
    ls_state = (
        query_conversation_run_state(conversation_id)
        if target_src == "app"
        else {"available": False, "runState": ""}
    )
    if ls_state.get("available") and ls_state.get("runState") in (
        "RUN_STATE_RUNNING",
        "RUN_STATE_CANCELLING",
    ):
        return (
            {
                "attempted": False,
                "woken": False,
                "mode": "ls_running_no_wake",
                "runState": ls_state.get("runState"),
                "note": f"官方 ConversationService 确认目标会话正在运行（{ls_state.get('runState')}），无需发唤醒，当前步骤结束后将由钩子自动注入。",
            },
            ls_state,
        )

    # Even when GetConversation reports RUN_STATE_IDLE, a session waiting on a background task /
    # subagent / timer still queues any user prompt until the background task finishes.
    now = time.time()
    if str(task_status or "").strip() == "waiting_bg" and (
        task_last_seen_at <= 0.0 or (now - float(task_last_seen_at)) < 7200.0
    ):
        return (
            {
                "attempted": False,
                "woken": False,
                "mode": "waiting_background_task_no_wake",
                "reason": "task_status_waiting_bg",
                "runState": ls_state.get("runState", ""),
                "note": "目标任务正在等待后台任务/子代理/定时器结束（Stop.fullyIdle=False），不发唤醒，后台完成唤醒后将由钩子自动注入。",
            },
            ls_state,
        )

    rt = inspect_target_runtime_state(conversation_id, target_src)
    if rt.get("state") == "waiting_bg":
        return (
            {
                "attempted": False,
                "woken": False,
                "mode": "waiting_background_task_no_wake",
                "runtimeCheck": rt,
                "runState": ls_state.get("runState", ""),
                "note": "目标会话 transcript 存在运行中的后台任务/子代理/定时器，不发唤醒，待其完成后将由钩子自动注入。",
            },
            ls_state,
        )

    return None, ls_state


def _cancel_pending_app_wakes(conversation_id: str, *, via_event: str) -> int:
    """Remove any unconsumed app_wake_queue files for a target whose messages were already delivered by hooks."""
    cid_lower = (conversation_id or "").strip().lower()
    if not cid_lower:
        return 0
    queue_dir = os.path.join(get_data_dir(), "app_wake_queue")
    if not os.path.isdir(queue_dir):
        return 0
    results_dir = get_app_wake_results_dir()
    cancelled = 0
    try:
        for fname in os.listdir(queue_dir):
            if not fname.endswith(".json") or fname.startswith("."):
                continue
            fpath = os.path.join(queue_dir, fname)
            try:
                with open(fpath, "r", encoding="utf-8") as f:
                    payload = json.load(f)
            except Exception:
                continue
            target_id = str(payload.get("targetConversationId") or "").strip().lower()
            if target_id != cid_lower:
                continue
            wake_id = str(payload.get("wakeId") or "")
            try:
                os.remove(fpath)
                cancelled += 1
            except FileNotFoundError:
                continue
            except Exception:
                continue
            if wake_id:
                try:
                    res = {
                        "wakeId": wake_id,
                        "finishedAt": utc_now_iso(),
                        "ok": True,
                        "reason": "cancelled_already_delivered_by_hook",
                        "deliveredViaEvent": via_event,
                        "targetConversationId": conversation_id,
                    }
                    tmp_r = os.path.join(results_dir, f".{wake_id}.tmp")
                    fin_r = os.path.join(results_dir, f"{wake_id}.json")
                    with open(tmp_r, "w", encoding="utf-8") as rf:
                        json.dump(res, rf, ensure_ascii=False, indent=2)
                    os.replace(tmp_r, fin_r)
                except Exception:
                    pass
    except Exception as exc:
        log_error("cancel_pending_app_wakes", exc)
    return cancelled


def get_error_log_path() -> str:
    data_dir = get_data_dir()
    os.makedirs(data_dir, exist_ok=True)
    return os.path.join(data_dir, "bus_errors.log")


def log_error(context: str, exc: BaseException) -> None:
    try:
        ts = datetime.now(timezone.utc).isoformat()
        with open(get_error_log_path(), "a", encoding="utf-8") as f:
            f.write(f"[{ts}] {context}: {type(exc).__name__}: {exc}\n")
    except Exception:
        pass


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def detect_source(transcript_path: str = "", artifact_dir: str = "") -> str:
    combined = f"{transcript_path} {artifact_dir}".replace("\\", "/").lower()
    if "/antigravity-cli/" in combined:
        return "cli"
    if "/antigravity-ide/" in combined:
        return "ide"
    if "/antigravity/" in combined:
        return "app"
    return "unknown"


def _connect() -> sqlite3.Connection:
    conn = sqlite3.connect(get_db_path(), timeout=5.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    _init_schema(conn)
    return conn


def _init_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS tasks (
            conversation_id TEXT PRIMARY KEY,
            alias TEXT,
            source TEXT NOT NULL DEFAULT 'unknown',
            status TEXT NOT NULL DEFAULT 'running',
            cwd TEXT DEFAULT '',
            workspace_paths TEXT DEFAULT '[]',
            model_name TEXT DEFAULT '',
            last_user_input TEXT DEFAULT '',
            subscriptions TEXT DEFAULT '[]',
            last_event TEXT DEFAULT '',
            registered_at REAL NOT NULL,
            last_seen_at REAL NOT NULL,
            last_wake_at REAL DEFAULT 0,
            updated_at TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_tasks_alias ON tasks(alias COLLATE NOCASE);
        CREATE INDEX IF NOT EXISTS idx_tasks_last_seen ON tasks(last_seen_at DESC);

        CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            msg_uuid TEXT UNIQUE NOT NULL,
            from_conversation_id TEXT NOT NULL,
            from_alias TEXT DEFAULT '',
            target_type TEXT NOT NULL,
            target_value TEXT NOT NULL,
            priority TEXT NOT NULL DEFAULT 'normal',
            subject TEXT DEFAULT '',
            body TEXT NOT NULL,
            metadata TEXT DEFAULT '{}',
            created_at REAL NOT NULL,
            created_at_iso TEXT NOT NULL,
            expires_at REAL NOT NULL,
            wake_requested INTEGER NOT NULL DEFAULT 1,
            wake_result TEXT DEFAULT ''
        );

        CREATE INDEX IF NOT EXISTS idx_messages_target ON messages(target_type, target_value, created_at);
        CREATE INDEX IF NOT EXISTS idx_messages_created ON messages(created_at DESC);

        CREATE TABLE IF NOT EXISTS deliveries (
            msg_id INTEGER NOT NULL,
            recipient_id TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            delivered_at REAL,
            delivered_via_event TEXT DEFAULT '',
            PRIMARY KEY (msg_id, recipient_id)
        );

        CREATE INDEX IF NOT EXISTS idx_deliveries_recipient_status
            ON deliveries(recipient_id, status);
        """
    )
    _migrate_schema(conn)


def _migrate_schema(conn: sqlite3.Connection) -> None:
    local_node = get_local_node_id()
    task_cols = {
        str(r["name"]) for r in conn.execute("PRAGMA table_info(tasks)").fetchall()
    }
    if "node_id" not in task_cols:
        conn.execute("ALTER TABLE tasks ADD COLUMN node_id TEXT NOT NULL DEFAULT ''")
        conn.execute("UPDATE tasks SET node_id = ? WHERE node_id = ''", (local_node,))
    else:
        conn.execute("UPDATE tasks SET node_id = ? WHERE node_id = ''", (local_node,))
    conn.execute("CREATE INDEX IF NOT EXISTS idx_tasks_node ON tasks(node_id)")

    msg_cols = {
        str(r["name"]) for r in conn.execute("PRAGMA table_info(messages)").fetchall()
    }
    if "from_node" not in msg_cols:
        conn.execute("ALTER TABLE messages ADD COLUMN from_node TEXT NOT NULL DEFAULT ''")
    if "target_node" not in msg_cols:
        conn.execute("ALTER TABLE messages ADD COLUMN target_node TEXT NOT NULL DEFAULT ''")
    if "relay_status" not in msg_cols:
        conn.execute("ALTER TABLE messages ADD COLUMN relay_status TEXT NOT NULL DEFAULT 'local'")
    if "relay_transport" not in msg_cols:
        conn.execute("ALTER TABLE messages ADD COLUMN relay_transport TEXT NOT NULL DEFAULT ''")


def _normalize_list(values: Any) -> list[str]:
    if not values:
        return []
    if isinstance(values, str):
        try:
            parsed = json.loads(values)
            if isinstance(parsed, list):
                values = parsed
            else:
                values = [values]
        except Exception:
            values = [v.strip() for v in values.split(",") if v.strip()]
    result: list[str] = []
    seen: set[str] = set()
    for item in values:
        s = str(item).strip()
        if s and s not in seen:
            seen.add(s)
            result.append(s)
    return result


def upsert_task_heartbeat(
    conversation_id: str,
    *,
    source: str | None = None,
    status: str = "running",
    cwd: str | None = None,
    workspace_paths: list[str] | None = None,
    model_name: str | None = None,
    last_user_input: str | None = None,
    last_event: str | None = None,
) -> dict[str, Any]:
    if not conversation_id:
        return {}
    now = time.time()
    now_iso = utc_now_iso()
    summary_input = (last_user_input or "").strip()[:240]

    with _connect() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT * FROM tasks WHERE conversation_id = ?", (conversation_id,)
        ).fetchone()
        if row is None:
            conn.execute(
                """
                INSERT INTO tasks (
                    conversation_id, node_id, alias, source, status, cwd, workspace_paths,
                    model_name, last_user_input, subscriptions, last_event,
                    registered_at, last_seen_at, last_wake_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    conversation_id,
                    get_local_node_id(),
                    None,
                    source or "unknown",
                    status,
                    cwd or "",
                    json.dumps(workspace_paths or [], ensure_ascii=False),
                    model_name or "",
                    summary_input,
                    "[]",
                    last_event or "",
                    now,
                    now,
                    0.0,
                    now_iso,
                ),
            )
        else:
            new_source = source if (source and source != "unknown") else row["source"]
            new_cwd = cwd if cwd else row["cwd"]
            new_ws = (
                json.dumps(workspace_paths, ensure_ascii=False)
                if workspace_paths
                else row["workspace_paths"]
            )
            new_model = model_name if model_name else row["model_name"]
            new_input = summary_input if summary_input else row["last_user_input"]
            new_event = last_event if last_event else row["last_event"]
            conn.execute(
                """
                UPDATE tasks
                SET node_id = ?, source = ?, status = ?, cwd = ?, workspace_paths = ?,
                    model_name = ?, last_user_input = ?, last_event = ?,
                    last_seen_at = ?, updated_at = ?
                WHERE conversation_id = ?
                """,
                (
                    get_local_node_id(),
                    new_source,
                    status,
                    new_cwd,
                    new_ws,
                    new_model,
                    new_input,
                    new_event,
                    now,
                    now_iso,
                    conversation_id,
                ),
            )
        updated = conn.execute(
            "SELECT * FROM tasks WHERE conversation_id = ?", (conversation_id,)
        ).fetchone()
        conn.execute("COMMIT")
        return _task_row_to_dict(updated) if updated else {}


def register_task(
    conversation_id: str,
    *,
    alias: str | None = None,
    subscriptions: list[str] | None = None,
    add_subscriptions: list[str] | None = None,
    remove_subscriptions: list[str] | None = None,
    source: str | None = None,
    cwd: str | None = None,
) -> dict[str, Any]:
    if not conversation_id:
        raise ValueError("conversation_id is required")
    now = time.time()
    now_iso = utc_now_iso()

    with _connect() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT * FROM tasks WHERE conversation_id = ?", (conversation_id,)
        ).fetchone()

        if alias is not None:
            cleaned_alias = alias.strip() or None
            if cleaned_alias:
                # Reassign alias uniquely if another task previously held it
                conn.execute(
                    "UPDATE tasks SET alias = NULL WHERE alias COLLATE NOCASE = ? AND conversation_id != ?",
                    (cleaned_alias, conversation_id),
                )
        else:
            cleaned_alias = row["alias"] if row else None

        existing_subs = _normalize_list(row["subscriptions"] if row else [])
        if subscriptions is not None:
            new_subs = _normalize_list(subscriptions)
        else:
            new_subs = list(existing_subs)
            for ch in _normalize_list(add_subscriptions):
                if ch not in new_subs:
                    new_subs.append(ch)
            rm_set = set(_normalize_list(remove_subscriptions))
            if rm_set:
                new_subs = [c for c in new_subs if c not in rm_set]

        if row is None:
            conn.execute(
                """
                INSERT INTO tasks (
                    conversation_id, node_id, alias, source, status, cwd, workspace_paths,
                    model_name, last_user_input, subscriptions, last_event,
                    registered_at, last_seen_at, last_wake_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    conversation_id,
                    get_local_node_id(),
                    cleaned_alias,
                    source or "unknown",
                    "running",
                    cwd or "",
                    "[]",
                    "",
                    "",
                    json.dumps(new_subs, ensure_ascii=False),
                    "register_task",
                    now,
                    now,
                    0.0,
                    now_iso,
                ),
            )
        else:
            conn.execute(
                """
                UPDATE tasks
                SET node_id = ?, alias = ?, subscriptions = ?, source = ?, cwd = ?,
                    last_seen_at = ?, updated_at = ?
                WHERE conversation_id = ?
                """,
                (
                    get_local_node_id(),
                    cleaned_alias,
                    json.dumps(new_subs, ensure_ascii=False),
                    source if (source and source != "unknown") else row["source"],
                    cwd if cwd else row["cwd"],
                    now,
                    now_iso,
                    conversation_id,
                ),
            )
        updated = conn.execute(
            "SELECT * FROM tasks WHERE conversation_id = ?", (conversation_id,)
        ).fetchone()
        conn.execute("COMMIT")
        return _task_row_to_dict(updated) if updated else {}


def _task_row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
    now = time.time()
    age = max(0.0, now - float(row["last_seen_at"] or 0.0))
    effective_status = row["status"]
    if effective_status == "running" and age > RUNNING_FRESH_SECONDS:
        effective_status = "idle"
    node_id = ""
    try:
        node_id = str(row["node_id"] or "")
    except Exception:
        node_id = ""
    local_node = get_local_node_id()
    return {
        "conversationId": row["conversation_id"],
        "nodeId": node_id or local_node,
        "isRemote": bool(node_id and node_id != local_node),
        "alias": row["alias"] or "",
        "source": row["source"],
        "status": effective_status,
        "rawStatus": row["status"],
        "cwd": row["cwd"] or "",
        "workspacePaths": _normalize_list(row["workspace_paths"]),
        "modelName": row["model_name"] or "",
        "lastUserInput": row["last_user_input"] or "",
        "subscriptions": _normalize_list(row["subscriptions"]),
        "lastEvent": row["last_event"] or "",
        "lastSeenSecondsAgo": round(age, 1),
        "updatedAt": row["updated_at"],
    }


def list_tasks(
    *,
    only_running: bool = False,
    source: str | None = None,
    node: str | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    with _connect() as conn:
        rows = conn.execute(
            "SELECT * FROM tasks ORDER BY last_seen_at DESC LIMIT ?", (max(1, min(limit, 200)),)
        ).fetchall()
    result = [_task_row_to_dict(r) for r in rows]
    if only_running:
        result = [t for t in result if t["status"] == "running"]
    if source:
        s = source.strip().lower()
        result = [t for t in result if t["source"].lower() == s]
    if node:
        n = node.strip().lower()
        result = [t for t in result if str(t.get("nodeId") or "").lower() == n]
    return result


def export_local_tasks(limit: int = 80) -> list[dict[str, Any]]:
    local_node = get_local_node_id()
    with _connect() as conn:
        rows = conn.execute(
            """
            SELECT * FROM tasks
            WHERE node_id = ? OR node_id = ''
            ORDER BY last_seen_at DESC
            LIMIT ?
            """,
            (local_node, max(1, min(limit, 200))),
        ).fetchall()
    out: list[dict[str, Any]] = []
    for r in rows:
        d = _task_row_to_dict(r)
        out.append(
            {
                "conversationId": d["conversationId"],
                "alias": d["alias"],
                "source": d["source"],
                "status": d["status"],
                "cwd": d["cwd"],
                "modelName": d["modelName"],
                "lastUserInput": d["lastUserInput"],
                "subscriptions": d["subscriptions"],
                "lastSeenAt": float(r["last_seen_at"] or 0.0),
                "updatedAt": d["updatedAt"],
            }
        )
    return out


def upsert_remote_tasks(peer_tasks: list[dict[str, Any]]) -> int:
    if not peer_tasks:
        return 0
    local_node = get_local_node_id()
    now = time.time()
    count = 0
    with _connect() as conn:
        conn.execute("BEGIN IMMEDIATE")
        for t in peer_tasks:
            node_id = str(t.get("nodeId") or "").strip()
            cid = str(t.get("conversationId") or "").strip()
            if not node_id or node_id == local_node or not cid:
                continue
            existing = conn.execute(
                "SELECT node_id FROM tasks WHERE conversation_id = ?", (cid,)
            ).fetchone()
            if existing and str(existing["node_id"] or "") == local_node:
                continue
            alias = str(t.get("alias") or "").strip() or None
            source = str(t.get("source") or "unknown").strip()
            status = str(t.get("status") or "idle").strip()
            cwd = str(t.get("cwd") or "").strip()
            model_name = str(t.get("modelName") or "").strip()
            last_input = str(t.get("lastUserInput") or "")[:240]
            subs = json.dumps(_normalize_list(t.get("subscriptions")), ensure_ascii=False)
            last_seen = float(t.get("lastSeenAt") or now)
            updated_at = str(t.get("updatedAt") or utc_now_iso())
            if existing is None:
                conn.execute(
                    """
                    INSERT INTO tasks (
                        conversation_id, node_id, alias, source, status, cwd, workspace_paths,
                        model_name, last_user_input, subscriptions, last_event,
                        registered_at, last_seen_at, last_wake_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, '[]', ?, ?, ?, 'remote_sync', ?, ?, 0, ?)
                    """,
                    (
                        cid,
                        node_id,
                        alias,
                        source,
                        status,
                        cwd,
                        model_name,
                        last_input,
                        subs,
                        last_seen,
                        last_seen,
                        updated_at,
                    ),
                )
            else:
                conn.execute(
                    """
                    UPDATE tasks
                    SET node_id = ?, alias = ?, source = ?, status = ?, cwd = ?,
                        model_name = ?, last_user_input = ?, subscriptions = ?,
                        last_event = 'remote_sync', last_seen_at = ?, updated_at = ?
                    WHERE conversation_id = ?
                    """,
                    (
                        node_id,
                        alias,
                        source,
                        status,
                        cwd,
                        model_name,
                        last_input,
                        subs,
                        last_seen,
                        updated_at,
                        cid,
                    ),
                )
            count += 1
        conn.execute("COMMIT")
    return count


def _split_node_target(target: str) -> tuple[str | None, str]:
    s = (target or "").strip()
    if ":" in s:
        prefix, rest = s.split(":", 1)
        prefix = prefix.strip()
        rest = rest.strip()
        # Avoid splitting Windows paths or UUIDs (UUIDs don't contain ':')
        if prefix and rest and len(prefix) <= 32 and " " not in prefix:
            return prefix, rest
    return None, s


def _normalize_node_target(target: str, target_node: str | None = None) -> tuple[str | None, str]:
    explicit_node = (target_node or "").strip() or None
    resolved_target = (target or "").strip()
    parsed_node, parsed_rest = _split_node_target(resolved_target)
    if parsed_node:
        if explicit_node is None:
            explicit_node = parsed_node
            resolved_target = parsed_rest
        elif parsed_node.lower() == explicit_node.lower():
            resolved_target = parsed_rest
        else:
            raise ValueError(
                f"Conflicting target node: target prefix '{parsed_node}:' disagrees with targetNode '{explicit_node}'"
            )
    return explicit_node, resolved_target


def resolve_task(
    conn: sqlite3.Connection,
    target: str,
    *,
    node_id: str | None = None,
) -> sqlite3.Row | None:
    target = target.strip()
    if not target:
        return None
    node_clause = " AND node_id COLLATE NOCASE = ?" if node_id else ""
    node_params: tuple[Any, ...] = (node_id,) if node_id else ()

    # 1. Exact conversation_id match
    row = conn.execute(
        f"SELECT * FROM tasks WHERE conversation_id = ?{node_clause}",
        (target, *node_params),
    ).fetchone()
    if row:
        return row
    # 2. Exact alias match (case-insensitive)
    row = conn.execute(
        f"SELECT * FROM tasks WHERE alias COLLATE NOCASE = ?{node_clause} ORDER BY last_seen_at DESC LIMIT 1",
        (target, *node_params),
    ).fetchone()
    if row:
        return row
    # 3. Unique prefix match on conversation_id (at least 6 chars)
    if len(target) >= 6:
        rows = conn.execute(
            f"SELECT * FROM tasks WHERE conversation_id LIKE ?{node_clause} ORDER BY last_seen_at DESC LIMIT 2",
            (target + "%", *node_params),
        ).fetchall()
        if len(rows) == 1:
            return rows[0]
    return None


def _find_agy_executable() -> str | None:
    custom = os.environ.get("TASK_BUS_AGY_BIN")
    if custom and os.path.isfile(custom):
        return custom
    found = shutil.which("agy")
    if found:
        return found
    candidate = os.path.join(
        os.path.expanduser("~"), "AppData", "Local", "agy", "bin", "agy.exe"
    )
    if os.path.isfile(candidate):
        return candidate
    return None


def _enqueue_app_wake(
    target_conv_id: str,
    *,
    message_id: int | None,
    from_label: str,
    subject: str,
    wait_seconds: float = 3.5,
) -> dict[str, Any]:
    queue_dir = get_app_wake_queue_dir()
    results_dir = get_app_wake_results_dir()
    now_ms = int(time.time() * 1000)
    wake_id = f"{now_ms}_{uuid.uuid4().hex[:8]}"
    wake_text = (
        f"[task-message-bus 唤醒] 收到来自独立任务 {from_label} 的新消息"
        + (f"（主题：{subject}）" if subject else "")
        + "，请读取本次上下文中由钩子自动注入的消息内容并处理。"
    )
    payload = {
        "wakeId": wake_id,
        "targetConversationId": target_conv_id,
        "messageId": message_id,
        "fromLabel": from_label,
        "subject": subject,
        "wakeText": wake_text,
        "createdAt": utc_now_iso(),
        "createdAtMs": now_ms,
    }
    tmp_path = os.path.join(queue_dir, f".{wake_id}.tmp")
    final_path = os.path.join(queue_dir, f"{wake_id}.json")
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    os.replace(tmp_path, final_path)

    result_path = os.path.join(results_dir, f"{wake_id}.json")
    deadline = time.time() + max(0.0, float(wait_seconds or 0.0))
    while time.time() < deadline:
        if os.path.isfile(result_path):
            try:
                with open(result_path, "r", encoding="utf-8") as f:
                    res = json.load(f)
                ok = bool(res.get("ok"))
                return {
                    "attempted": True,
                    "woken": ok,
                    "mode": "app_woken_actively" if ok else "app_wake_failed",
                    "wakeId": wake_id,
                    "bridgeResult": res,
                }
            except Exception as exc:
                log_error("read_app_wake_result", exc)
                break
        time.sleep(0.2)

    return {
        "attempted": True,
        "woken": False,
        "mode": "app_wake_queued",
        "wakeId": wake_id,
        "note": "已写入 App 前端唤醒队列，等待 Antigravity App 前端桥接消费并自动打开目标会话提交唤醒（不修改目标模型/推理强度/审核设置）。",
    }


def _wake_cli_task(
    target_conv_id: str,
    *,
    from_label: str,
    subject: str,
    cwd: str = "",
) -> dict[str, Any]:
    agy_bin = _find_agy_executable()
    if not agy_bin:
        return {"woken": False, "reason": "agy_cli_not_found"}

    wake_prompt = (
        f"[task-message-bus 主动唤醒] 你收到来自独立任务 {from_label} 的新消息"
        + (f"（主题：{subject}）" if subject else "")
        + "。请读取并处理本次上下文中由 task-message-bus 钩子自动注入的消息内容。"
    )
    cmd = [agy_bin, "--conversation", target_conv_id, "-p", wake_prompt]

    creationflags = 0
    if os.name == "nt":
        creationflags = (
            getattr(subprocess, "DETACHED_PROCESS", 0x00000008)
            | getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)
        )

    work_dir = cwd if (cwd and os.path.isdir(cwd)) else None
    try:
        proc = subprocess.Popen(
            cmd,
            cwd=work_dir,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            close_fds=True,
            creationflags=creationflags,
        )
        return {"woken": True, "pid": proc.pid, "command": "agy --conversation <id> -p ..."}
    except Exception as exc:
        log_error("wake_cli_task", exc)
        return {"woken": False, "reason": f"spawn_failed: {exc}"}


def _notify_macos_if_needed(from_label: str, subject: str, target_id: str) -> None:
    if platform.system().lower() != "darwin":
        return
    try:
        title = "Antigravity Task Message Bus"
        body_text = f"收到来自 {from_label} 的跨机消息" + (f"（{subject}）" if subject else "")
        body_text = body_text.replace("\\", "\\\\").replace('"', '\\"')
        script = f'display notification "{body_text}" with title "{title}" subtitle "会话 {target_id[:8]}"'
        subprocess.Popen(
            ["osascript", "-e", script],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            close_fds=True,
        )
    except Exception:
        pass


def _build_model_mismatch(from_model: str, target_model: str) -> dict[str, Any] | None:
    """Return a structured warning dict when sender and target have different model/reasoning settings."""
    f_m = (from_model or "").strip()
    t_m = (target_model or "").strip()
    if not f_m or not t_m:
        return None
    if f_m.lower() == t_m.lower():
        return None
    return {
        "matched": False,
        "fromModel": f_m,
        "targetModel": t_m,
        "warning": f"目标任务的模型/推理强度设置（{t_m}）与当前任务（{f_m}）不一致，请向用户报告。",
    }


def send_message(
    *,
    from_conversation_id: str,
    target: str,
    body: str,
    target_type: str = "task",
    subject: str = "",
    priority: str = "normal",
    metadata: dict[str, Any] | None = None,
    auto_wake: bool = True,
    ttl_seconds: int = DEFAULT_TTL_SECONDS,
    target_node: str | None = None,
) -> dict[str, Any]:
    body = (body or "").strip()
    if not body:
        raise ValueError("body is required")
    target_type = (target_type or "task").strip().lower()
    if target_type not in ("task", "channel", "broadcast"):
        raise ValueError("target_type must be one of: task, channel, broadcast")
    priority = (priority or "normal").strip().lower()
    if priority not in ("normal", "urgent"):
        priority = "normal"

    local_node = get_local_node_id()
    relay_cfg = relay_client.load_relay_config()
    now = time.time()
    now_iso = utc_now_iso()
    expires_at = now + max(60, int(ttl_seconds or DEFAULT_TTL_SECONDS))
    msg_uuid = str(uuid.uuid4())

    wake_action: dict[str, Any] = {"attempted": False, "mode": "queued"}
    if target_type == "task":
        explicit_node, resolved_target_id = _normalize_node_target(target, target_node)
    else:
        explicit_node = (target_node or "").strip() or None
        resolved_target_id = target.strip()

    target_row_dict: dict[str, Any] | None = None
    effective_target_node = explicit_node or local_node
    is_remote_direct = False

    with _connect() as conn:
        conn.execute("BEGIN IMMEDIATE")

        sender_row = conn.execute(
            "SELECT alias, model_name FROM tasks WHERE conversation_id = ?",
            (from_conversation_id,),
        ).fetchone()
        from_alias = (sender_row["alias"] or "") if sender_row else ""
        from_model = (sender_row["model_name"] or "") if sender_row else ""

        target_row: sqlite3.Row | None = None
        if target_type == "task":
            if not resolved_target_id:
                raise ValueError("target is required when target_type='task'")
            target_row = resolve_task(conn, resolved_target_id, node_id=explicit_node)
            if target_row is not None:
                row_node = str(target_row["node_id"] or "") or local_node
                effective_target_node = explicit_node or row_node
                resolved_target_id = target_row["conversation_id"]
                target_row_dict = _task_row_to_dict(target_row)
            elif explicit_node and explicit_node != local_node:
                effective_target_node = explicit_node
            else:
                effective_target_node = local_node
                inferred_src = infer_unregistered_source(resolved_target_id)
                if inferred_src in ("app", "cli"):
                    conn.execute(
                        """
                        INSERT INTO tasks (
                            conversation_id, node_id, alias, source, status, cwd, workspace_paths,
                            model_name, last_user_input, subscriptions, last_event,
                            registered_at, last_seen_at, last_wake_at, updated_at
                        ) VALUES (?, ?, NULL, ?, 'idle', '', '[]', '', '', '[]', 'inferred', ?, 0, 0, ?)
                        """,
                        (resolved_target_id, local_node, inferred_src, now, now_iso),
                    )
                    target_row = conn.execute(
                        "SELECT * FROM tasks WHERE conversation_id = ?",
                        (resolved_target_id,),
                    ).fetchone()
                    if target_row is not None:
                        target_row_dict = _task_row_to_dict(target_row)
            is_remote_direct = effective_target_node != local_node
            target_value = resolved_target_id
        elif target_type == "channel":
            if not resolved_target_id:
                raise ValueError("target (channel name) is required when target_type='channel'")
            target_value = resolved_target_id
            effective_target_node = explicit_node or ("*" if relay_cfg.get("enabled") else local_node)
        else:
            target_value = "*"
            effective_target_node = explicit_node or ("*" if relay_cfg.get("enabled") else local_node)

        should_relay_push = bool(relay_cfg.get("enabled")) and (
            is_remote_direct or (target_type in ("channel", "broadcast") and effective_target_node != local_node)
        )
        initial_relay_status = "pending_push" if should_relay_push else "local"

        cur = conn.execute(
            """
            INSERT INTO messages (
                msg_uuid, from_conversation_id, from_alias, target_type, target_value,
                priority, subject, body, metadata, created_at, created_at_iso,
                expires_at, wake_requested, wake_result,
                from_node, target_node, relay_status, relay_transport
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                msg_uuid,
                from_conversation_id or "external",
                from_alias,
                target_type,
                target_value,
                priority,
                (subject or "").strip(),
                body,
                json.dumps(metadata or {}, ensure_ascii=False),
                now,
                now_iso,
                expires_at,
                1 if auto_wake else 0,
                "",
                local_node,
                effective_target_node,
                initial_relay_status,
                "",
            ),
        )
        msg_id = int(cur.lastrowid)

        if target_type == "task" and not is_remote_direct:
            conn.execute(
                """
                INSERT OR IGNORE INTO deliveries (msg_id, recipient_id, status)
                VALUES (?, ?, 'pending')
                """,
                (msg_id, target_value),
            )

        should_check_wake = False
        target_src = ""
        wake_cwd = ""
        if is_remote_direct:
            wake_action = {
                "attempted": False,
                "mode": "remote_pending_push",
                "targetNode": effective_target_node,
            }
        elif target_type == "task":
            if target_row is None:
                wake_action = {
                    "attempted": False,
                    "mode": "queued_unregistered_target",
                    "note": "目标任务尚未在注册表或本地会话目录中发现；消息已按指定 conversationId 入队，目标活动时会自动收到。",
                }
            else:
                target_src = target_row_dict["source"]
                wake_cwd = target_row["cwd"] or ""
                if target_src in ("cli", "app") and auto_wake:
                    should_check_wake = True
                    wake_action = {
                        "attempted": False,
                        "mode": "pending_delivery_watch",
                        "note": "等待观察窗口确认目标钩子是否已消费消息；若未消费将自动下发唤醒。",
                    }
                elif target_src == "app":
                    wake_action = {
                        "attempted": False,
                        "mode": "queued_app_idle",
                        "note": "目标为 Antigravity App 会话（autoWake=false）；消息已持久化入队。",
                    }
                else:
                    wake_action = {
                        "attempted": False,
                        "mode": "queued_target_idle",
                        "note": f"目标任务消息已入队（source={target_src}），待其活动时自动投递。",
                    }
        else:
            wake_action = {
                "attempted": False,
                "mode": f"queued_{target_type}",
                "note": "广播/频道消息已写入总线，所有匹配的任务将在下一次钩子触发时自动收到。",
            }

        conn.execute("COMMIT")

    from_label = f"{from_alias} ({from_conversation_id[:8]})" if from_alias else (from_conversation_id[:8] or "external")
    if should_check_wake:
        save_ls_endpoint_from_env()
        t_status_now = ""
        t_last_seen_now = 0.0
        with _connect() as conn_st:
            tr_st = conn_st.execute(
                "SELECT status, last_seen_at FROM tasks WHERE conversation_id = ?",
                (target_value,),
            ).fetchone()
            if tr_st is not None:
                t_status_now = str(tr_st["status"] or "")
                t_last_seen_now = float(tr_st["last_seen_at"] or 0.0)
        busy_action, ls_state = _check_target_busy_for_wake(
            target_value,
            target_src,
            task_status=t_status_now,
            task_last_seen_at=t_last_seen_now,
        )
        if busy_action is not None:
            wake_action = busy_action
        else:
            was_delivered = False
            del_info: dict[str, Any] = {}
            if ls_state.get("available") and ls_state.get("runState") == "RUN_STATE_IDLE":
                # Authoritatively idle: no need to wait 3s grace window; check once if already delivered
                del_info = _get_delivery_info(msg_id, target_value)
                was_delivered = del_info.get("status") == "delivered"
            else:
                grace_sec = float(
                    os.environ.get("TASK_BUS_DELIVERY_GRACE_SECONDS", str(DEFAULT_DELIVERY_GRACE_SECONDS))
                )
                was_delivered, del_info = _wait_for_hook_delivery(msg_id, target_value, grace_sec)

            if was_delivered:
                wake_action = {
                    "attempted": False,
                    "woken": False,
                    "mode": "delivered_by_hook_no_wake",
                    "deliveredViaEvent": del_info.get("deliveredViaEvent", ""),
                    "note": f"消息已被目标钩子消费（{del_info.get('deliveredViaEvent', '')}），无需发送唤醒消息。",
                }
            else:
                now_wake = time.time()
                in_cooldown = False
                with _connect() as conn:
                    conn.execute("BEGIN IMMEDIATE")
                    if not _is_delivery_still_pending(msg_id, target_value, conn=conn):
                        conn.execute("COMMIT")
                        was_delivered = True
                    else:
                        t_row = conn.execute(
                            "SELECT last_wake_at FROM tasks WHERE conversation_id = ?",
                            (target_value,),
                        ).fetchone()
                        last_wake_at = float(t_row["last_wake_at"] or 0.0) if t_row else 0.0
                        if now_wake - last_wake_at < WAKE_COOLDOWN_SECONDS:
                            in_cooldown = True
                        else:
                            conn.execute(
                                "UPDATE tasks SET last_wake_at = ? WHERE conversation_id = ?",
                                (now_wake, target_value),
                            )
                        conn.execute("COMMIT")

                if was_delivered:
                    del_info = _get_delivery_info(msg_id, target_value)
                    wake_action = {
                        "attempted": False,
                        "woken": False,
                        "mode": "delivered_by_hook_no_wake",
                        "deliveredViaEvent": del_info.get("deliveredViaEvent", ""),
                        "note": "消息已被目标钩子消费，无需发送唤醒消息。",
                    }
                elif in_cooldown:
                    wake_action = {
                        "attempted": False,
                        "woken": False,
                        "mode": f"{target_src}_wake_cooldown",
                        "note": "目标任务处于唤醒冷却期内；若稍后仍未被消费，后台巡检会自动补发唤醒。",
                    }
                elif target_src == "cli":
                    wake_res = _wake_cli_task(
                        target_value,
                        from_label=from_label,
                        subject=(subject or "").strip(),
                        cwd=wake_cwd,
                    )
                    wake_action = {
                        "attempted": True,
                        "mode": "cli_woken_actively" if wake_res.get("woken") else "cli_wake_failed",
                        **wake_res,
                    }
                elif target_src == "app":
                    wait_sec = float(os.environ.get("TASK_BUS_WAKE_WAIT_SECONDS", "4.0"))
                    wake_action = _enqueue_app_wake(
                        target_value,
                        message_id=msg_id,
                        from_label=from_label,
                        subject=(subject or "").strip(),
                        wait_seconds=wait_sec,
                    )
                    if ls_state.get("available"):
                        wake_action["runState"] = ls_state.get("runState")

        with _connect() as conn:
            conn.execute(
                "UPDATE messages SET wake_result = ? WHERE id = ?",
                (json.dumps(wake_action, ensure_ascii=False), msg_id),
            )
    else:
        with _connect() as conn:
            conn.execute(
                "UPDATE messages SET wake_result = ? WHERE id = ?",
                (json.dumps(wake_action, ensure_ascii=False), msg_id),
            )

    if should_relay_push:
        relay_payload = {
            "msgUuid": msg_uuid,
            "fromNode": local_node,
            "fromConversationId": from_conversation_id or "external",
            "fromAlias": from_alias,
            "targetNode": effective_target_node,
            "targetType": target_type,
            "targetValue": target_value,
            "priority": priority,
            "subject": (subject or "").strip(),
            "body": body,
            "metadata": metadata or {},
            "autoWake": bool(auto_wake),
            "createdAt": now,
            "createdAtIso": now_iso,
            "ttlSeconds": max(60, int(ttl_seconds or DEFAULT_TTL_SECONDS)),
        }
        relay_res = relay_client.deliver_remote_message(relay_payload, relay_cfg)
        if relay_res.get("ok"):
            transport = str(relay_res.get("transport") or "cloudflare")
            remote_delivery = {
                "attempted": True,
                "mode": f"remote_delivered_{transport}",
                "targetNode": effective_target_node,
                "transport": transport,
                "relayResult": relay_res,
            }
            if is_remote_direct:
                wake_action = remote_delivery
            else:
                wake_action["remoteRelay"] = remote_delivery
            with _connect() as conn:
                conn.execute(
                    "UPDATE messages SET relay_status = 'pushed', relay_transport = ?, wake_result = ? WHERE id = ?",
                    (transport, json.dumps(wake_action, ensure_ascii=False), msg_id),
                )
        else:
            remote_delivery = {
                "attempted": True,
                "mode": "remote_queued_retry",
                "targetNode": effective_target_node,
                "error": relay_res.get("reason") or "relay_failed",
                "note": "跨机发送暂时失败，消息已持久化，后台 relay_daemon 会自动重试投递。",
            }
            if is_remote_direct:
                wake_action = remote_delivery
            else:
                wake_action["remoteRelay"] = remote_delivery
            with _connect() as conn:
                conn.execute(
                    "UPDATE messages SET wake_result = ? WHERE id = ?",
                    (json.dumps(wake_action, ensure_ascii=False), msg_id),
                )

    model_mismatch = (
        _build_model_mismatch(from_model, str(target_row_dict.get("modelName") or ""))
        if target_type == "task" and target_row_dict
        else None
    )
    result: dict[str, Any] = {
        "ok": True,
        "messageId": msg_id,
        "messageUuid": msg_uuid,
        "fromNode": local_node,
        "targetNode": effective_target_node,
        "targetType": target_type,
        "target": target_value,
        "targetInfo": target_row_dict,
        "delivery": wake_action,
        "createdAt": now_iso,
    }
    if model_mismatch is not None:
        result["modelMismatch"] = model_mismatch
    return result


def pull_pending_messages(
    conversation_id: str,
    *,
    via_event: str = "manual",
    mark_delivered: bool = True,
    limit: int = 20,
) -> list[dict[str, Any]]:
    if not conversation_id:
        return []
    now = time.time()
    collected: list[dict[str, Any]] = []

    with _connect() as conn:
        conn.execute("BEGIN IMMEDIATE")

        task_row = conn.execute(
            "SELECT subscriptions, registered_at FROM tasks WHERE conversation_id = ?",
            (conversation_id,),
        ).fetchone()
        subscriptions = _normalize_list(task_row["subscriptions"]) if task_row else []
        # Broadcast/channel messages created within 5 minutes before task registration are still visible
        since_ts = float(task_row["registered_at"]) - 300.0 if task_row else (now - 3600.0)

        # 1. Direct task messages
        direct_rows = conn.execute(
            """
            SELECT m.*
            FROM messages m
            JOIN deliveries d ON d.msg_id = m.id
            WHERE d.recipient_id = ?
              AND d.status = 'pending'
              AND m.expires_at > ?
            ORDER BY CASE WHEN m.priority = 'urgent' THEN 0 ELSE 1 END, m.id ASC
            LIMIT ?
            """,
            (conversation_id, now, limit),
        ).fetchall()

        seen_ids: set[int] = set()
        for r in direct_rows:
            seen_ids.add(int(r["id"]))
            collected.append(_msg_row_to_dict(r))

        # 2. Broadcast & subscribed channel messages not yet delivered to this recipient
        remaining = max(0, limit - len(collected))
        if remaining > 0:
            params: list[Any] = [conversation_id, now, since_ts, conversation_id]
            channel_clause = ""
            if subscriptions:
                placeholders = ",".join("?" for _ in subscriptions)
                channel_clause = f" OR (m.target_type = 'channel' AND m.target_value IN ({placeholders}))"
                params.extend(subscriptions)
            params.append(remaining)

            fanout_rows = conn.execute(
                f"""
                SELECT m.*
                FROM messages m
                WHERE m.from_conversation_id != ?
                  AND m.expires_at > ?
                  AND m.created_at >= ?
                  AND NOT EXISTS (
                      SELECT 1 FROM deliveries d
                      WHERE d.msg_id = m.id AND d.recipient_id = ?
                  )
                  AND (m.target_type = 'broadcast'{channel_clause})
                ORDER BY CASE WHEN m.priority = 'urgent' THEN 0 ELSE 1 END, m.id ASC
                LIMIT ?
                """,
                params,
            ).fetchall()

            for r in fanout_rows:
                mid = int(r["id"])
                if mid not in seen_ids:
                    seen_ids.add(mid)
                    collected.append(_msg_row_to_dict(r))

        if mark_delivered and collected:
            for item in collected:
                mid = item["id"]
                conn.execute(
                    """
                    INSERT INTO deliveries (msg_id, recipient_id, status, delivered_at, delivered_via_event)
                    VALUES (?, ?, 'delivered', ?, ?)
                    ON CONFLICT(msg_id, recipient_id) DO UPDATE SET
                        status = 'delivered',
                        delivered_at = excluded.delivered_at,
                        delivered_via_event = excluded.delivered_via_event
                    """,
                    (mid, conversation_id, now, via_event),
                )

        conn.execute("COMMIT")

    if mark_delivered and collected:
        _cancel_pending_app_wakes(conversation_id, via_event=via_event)

    return collected


def _msg_row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
    meta: Any = {}
    try:
        meta = json.loads(row["metadata"] or "{}")
    except Exception:
        meta = {}
    keys = set(row.keys())
    return {
        "id": int(row["id"]),
        "messageUuid": row["msg_uuid"],
        "fromNode": row["from_node"] if "from_node" in keys else "",
        "targetNode": row["target_node"] if "target_node" in keys else "",
        "relayStatus": row["relay_status"] if "relay_status" in keys else "local",
        "relayTransport": row["relay_transport"] if "relay_transport" in keys else "",
        "fromConversationId": row["from_conversation_id"],
        "fromAlias": row["from_alias"] or "",
        "targetType": row["target_type"],
        "targetValue": row["target_value"],
        "priority": row["priority"],
        "subject": row["subject"] or "",
        "body": row["body"],
        "metadata": meta,
        "createdAt": row["created_at_iso"],
    }


def get_message_history(
    *,
    conversation_id: str | None = None,
    limit: int = 30,
) -> list[dict[str, Any]]:
    lim = max(1, min(int(limit or 30), 200))
    with _connect() as conn:
        if conversation_id:
            rows = conn.execute(
                """
                SELECT m.*
                FROM messages m
                LEFT JOIN deliveries d ON d.msg_id = m.id AND d.recipient_id = ?
                WHERE m.from_conversation_id = ?
                   OR (m.target_type = 'task' AND m.target_value = ?)
                   OR d.recipient_id = ?
                GROUP BY m.id
                ORDER BY m.id DESC
                LIMIT ?
                """,
                (conversation_id, conversation_id, conversation_id, conversation_id, lim),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM messages ORDER BY id DESC LIMIT ?", (lim,)
            ).fetchall()

        results: list[dict[str, Any]] = []
        for r in rows:
            item = _msg_row_to_dict(r)
            d_rows = conn.execute(
                "SELECT recipient_id, status, delivered_at, delivered_via_event FROM deliveries WHERE msg_id = ?",
                (r["id"],),
            ).fetchall()
            item["deliveries"] = [
                {
                    "recipientId": dr["recipient_id"],
                    "status": dr["status"],
                    "deliveredViaEvent": dr["delivered_via_event"] or "",
                }
                for dr in d_rows
            ]
            if r["wake_result"]:
                try:
                    item["wakeResult"] = json.loads(r["wake_result"])
                except Exception:
                    item["wakeResult"] = r["wake_result"]
            results.append(item)
        return results


def format_injected_messages(messages: list[dict[str, Any]], via_event: str) -> str:
    if not messages:
        return ""
    local_node = get_local_node_id()
    lines = [
        f"[task-message-bus] 你收到了 {len(messages)} 条来自其他独立任务的主动投递消息（触发时机：{via_event}）："
    ]
    for idx, m in enumerate(messages, 1):
        sender = m["fromConversationId"]
        if m.get("fromAlias"):
            sender = f"{m['fromAlias']} ({sender})"
        from_node = str(m.get("fromNode") or "").strip()
        if from_node and from_node != local_node:
            transport = str(m.get("relayTransport") or "").strip()
            t_tag = f", via {transport}" if transport else ""
            sender = f"[节点 {from_node}{t_tag}] {sender}"
        scope = (
            "点对点"
            if m["targetType"] == "task"
            else (f"频道 #{m['targetValue']}" if m["targetType"] == "channel" else "全员广播")
        )
        prio = " [紧急]" if m.get("priority") == "urgent" else ""
        subj = f" | 主题：{m['subject']}" if m.get("subject") else ""
        lines.append(
            f"\n--- 消息 #{idx} (id={m['id']}, {scope}{prio}{subj}) ---\n"
            f"发件任务: {sender}\n"
            f"发送时间: {m['createdAt']}\n"
            f"内容:\n{m['body']}"
        )
    lines.append(
        "\n请结合当前任务上下文及时处理上述消息；如需回复，可使用 task-message-bus 的 send_task_message 工具（跨机回复可直接填发件任务的 conversationId，或使用 `<节点名>:<别名/ID>` 格式如 `win:...` / `mac:...`）。"
    )
    return "\n".join(lines)


def wake_task(
    *,
    target: str,
    from_conversation_id: str = "manual",
    subject: str = "",
    force: bool = False,
    wait_seconds: float | None = None,
) -> dict[str, Any]:
    explicit_node, target = _normalize_node_target(target)
    if not target:
        raise ValueError("target is required")
    local_node = get_local_node_id()
    now = time.time()
    now_iso = utc_now_iso()

    with _connect() as conn:
        conn.execute("BEGIN IMMEDIATE")
        sender_row = conn.execute(
            "SELECT alias, model_name FROM tasks WHERE conversation_id = ?",
            (from_conversation_id,),
        ).fetchone()
        from_alias = (sender_row["alias"] or "") if sender_row else ""
        from_model = (sender_row["model_name"] or "") if sender_row else ""

        target_row = resolve_task(conn, target, node_id=explicit_node or local_node)
        if target_row is None:
            inferred_src = infer_unregistered_source(target)
            if inferred_src in ("app", "cli"):
                conn.execute(
                    """
                    INSERT INTO tasks (
                        conversation_id, alias, source, status, cwd, workspace_paths,
                        model_name, last_user_input, subscriptions, last_event,
                        registered_at, last_seen_at, last_wake_at, updated_at
                    ) VALUES (?, NULL, ?, 'idle', '', '[]', '', '', '[]', 'inferred', ?, 0, 0, ?)
                    """,
                    (target, inferred_src, now, now_iso),
                )
                target_row = conn.execute(
                    "SELECT * FROM tasks WHERE conversation_id = ?", (target,)
                ).fetchone()

        if target_row is None:
            conn.execute("COMMIT")
            return {"ok": False, "mode": "target_not_found", "target": target}

        target_id = target_row["conversation_id"]
        target_dict = _task_row_to_dict(target_row)
        src = target_dict["source"]
        model_mismatch = _build_model_mismatch(from_model, str(target_dict.get("modelName") or ""))

        def _attach_mismatch(resp: dict[str, Any]) -> dict[str, Any]:
            if model_mismatch is not None:
                resp["modelMismatch"] = model_mismatch
            return resp

        pending_row = conn.execute(
            """
            SELECT m.id, m.subject
            FROM messages m
            JOIN deliveries d ON d.msg_id = m.id
            WHERE d.recipient_id = ? AND d.status = 'pending' AND m.expires_at > ?
            ORDER BY m.id DESC LIMIT 1
            """,
            (target_id, now),
        ).fetchone()

        if not force and pending_row is None:
            conn.execute("COMMIT")
            return _attach_mismatch({
                "ok": True,
                "target": target_id,
                "delivery": {
                    "attempted": False,
                    "mode": "no_pending_messages",
                    "note": "目标任务当前没有待处理的未读消息，无需发送唤醒（如需强制唤醒请传 force=true）。",
                },
            })

        if not force and src == "app":
            ls_state = query_conversation_run_state(target_id)
            if ls_state.get("available") and ls_state.get("runState") in ("RUN_STATE_RUNNING", "RUN_STATE_CANCELLING"):
                conn.execute("COMMIT")
                return _attach_mismatch({
                    "ok": True,
                    "target": target_id,
                    "delivery": {
                        "attempted": False,
                        "mode": "ls_running_no_wake",
                        "runState": ls_state.get("runState"),
                        "note": f"官方 ConversationService 确认目标会话正在运行（{ls_state.get('runState')}），无需唤醒（如需强制唤醒请传 force=true）。",
                    },
                })

        last_wake_at = float(target_row["last_wake_at"] or 0.0)
        if not force and (now - last_wake_at < WAKE_COOLDOWN_SECONDS):
            conn.execute("COMMIT")
            return _attach_mismatch({
                "ok": True,
                "target": target_id,
                "delivery": {
                    "attempted": False,
                    "mode": f"{src}_wake_cooldown",
                    "note": "目标任务处于唤醒冷却期内。",
                },
            })

        latest_msg_id = int(pending_row["id"]) if pending_row else None
        eff_subject = (subject or "").strip() or (
            str(pending_row["subject"] or "") if pending_row else ""
        )
        wake_cwd = target_row["cwd"] or ""
        conn.execute(
            "UPDATE tasks SET last_wake_at = ? WHERE conversation_id = ?",
            (now, target_id),
        )
        conn.execute("COMMIT")

    from_label = f"{from_alias} ({from_conversation_id[:8]})" if from_alias else (from_conversation_id[:8] or "manual")
    if src == "cli":
        res = _wake_cli_task(target_id, from_label=from_label, subject=eff_subject, cwd=wake_cwd)
        delivery = {
            "attempted": True,
            "mode": "cli_woken_actively" if res.get("woken") else "cli_wake_failed",
            **res,
        }
    elif src == "app":
        wsec = float(
            os.environ.get("TASK_BUS_WAKE_WAIT_SECONDS", "4.0")
            if wait_seconds is None
            else wait_seconds
        )
        delivery = _enqueue_app_wake(
            target_id,
            message_id=latest_msg_id,
            from_label=from_label,
            subject=eff_subject,
            wait_seconds=wsec,
        )
    else:
        delivery = {"attempted": False, "mode": "unsupported_source", "source": src}

    if latest_msg_id is not None:
        with _connect() as conn:
            conn.execute(
                "UPDATE messages SET wake_result = ? WHERE id = ?",
                (json.dumps(delivery, ensure_ascii=False), latest_msg_id),
            )

    return _attach_mismatch({"ok": True, "target": target_id, "messageId": latest_msg_id, "delivery": delivery})


def ingest_remote_message(
    remote_msg: dict[str, Any],
    *,
    via_transport: str = "cloudflare",
) -> dict[str, Any]:
    """Ingest a message received from a peer node (via LAN direct or Cloudflare relay)."""
    msg_uuid = str(remote_msg.get("msgUuid") or remote_msg.get("messageUuid") or "").strip()
    if not msg_uuid:
        msg_uuid = str(uuid.uuid4())
    from_node = str(remote_msg.get("fromNode") or "remote").strip()
    from_conv_id = str(remote_msg.get("fromConversationId") or "external").strip()
    from_alias = str(remote_msg.get("fromAlias") or "").strip()
    target_type = str(remote_msg.get("targetType") or "task").strip().lower()
    if target_type not in ("task", "channel", "broadcast"):
        target_type = "task"
    raw_target = str(remote_msg.get("targetValue") or remote_msg.get("target") or "").strip()
    priority = "urgent" if str(remote_msg.get("priority") or "").lower() == "urgent" else "normal"
    subject = str(remote_msg.get("subject") or "").strip()
    body = str(remote_msg.get("body") or "").strip()
    if not body:
        return {"ok": False, "error": "empty_body"}

    metadata = remote_msg.get("metadata")
    if not isinstance(metadata, dict):
        metadata = {}
    auto_wake = bool(remote_msg.get("autoWake", True))
    now = time.time()
    created_at = float(remote_msg.get("createdAt") or now)
    created_at_iso = str(remote_msg.get("createdAtIso") or utc_now_iso())
    ttl = max(60, int(remote_msg.get("ttlSeconds") or DEFAULT_TTL_SECONDS))
    expires_at = now + ttl
    local_node = get_local_node_id()

    should_wake_cli = False
    should_wake_app = False
    wake_cwd = ""
    wake_action: dict[str, Any] = {"attempted": False, "mode": "remote_ingested"}
    resolved_target_id = raw_target

    with _connect() as conn:
        conn.execute("BEGIN IMMEDIATE")

        existing = conn.execute(
            "SELECT id, wake_result FROM messages WHERE msg_uuid = ?", (msg_uuid,)
        ).fetchone()
        if existing is not None:
            conn.execute("COMMIT")
            return {
                "ok": True,
                "duplicate": True,
                "messageId": int(existing["id"]),
                "msgUuid": msg_uuid,
            }

        target_row: sqlite3.Row | None = None
        if target_type == "task":
            # Strip optional "<local_node>:" prefix if present
            p_node, p_rest = _split_node_target(resolved_target_id)
            if p_node and p_node.lower() == local_node.lower():
                resolved_target_id = p_rest

            target_row = resolve_task(conn, resolved_target_id, node_id=local_node)
            if target_row is None:
                inferred_src = infer_unregistered_source(resolved_target_id)
                if inferred_src in ("app", "cli"):
                    conn.execute(
                        """
                        INSERT INTO tasks (
                            conversation_id, node_id, alias, source, status, cwd, workspace_paths,
                            model_name, last_user_input, subscriptions, last_event,
                            registered_at, last_seen_at, last_wake_at, updated_at
                        ) VALUES (?, ?, NULL, ?, 'idle', '', '[]', '', '', '[]', 'inferred', ?, 0, 0, ?)
                        """,
                        (resolved_target_id, local_node, inferred_src, now, utc_now_iso()),
                    )
                    target_row = conn.execute(
                        "SELECT * FROM tasks WHERE conversation_id = ?",
                        (resolved_target_id,),
                    ).fetchone()
            if target_row is not None:
                resolved_target_id = target_row["conversation_id"]
            target_value = resolved_target_id
        elif target_type == "channel":
            target_value = raw_target or "general"
        else:
            target_value = "*"

        cur = conn.execute(
            """
            INSERT INTO messages (
                msg_uuid, from_conversation_id, from_alias, target_type, target_value,
                priority, subject, body, metadata, created_at, created_at_iso,
                expires_at, wake_requested, wake_result,
                from_node, target_node, relay_status, relay_transport
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                msg_uuid,
                from_conv_id,
                from_alias,
                target_type,
                target_value,
                priority,
                subject,
                body,
                json.dumps(metadata, ensure_ascii=False),
                created_at,
                created_at_iso,
                expires_at,
                1 if auto_wake else 0,
                "",
                from_node,
                local_node,
                "remote_received",
                via_transport,
            ),
        )
        msg_id = int(cur.lastrowid)

        if target_type == "task":
            conn.execute(
                """
                INSERT OR IGNORE INTO deliveries (msg_id, recipient_id, status)
                VALUES (?, ?, 'pending')
                """,
                (msg_id, target_value),
            )
            if target_row is None:
                wake_action = {
                    "attempted": False,
                    "mode": "queued_unregistered_target",
                }
            else:
                target_dict = _task_row_to_dict(target_row)
                src = target_dict["source"]
                wake_cwd = target_row["cwd"] or ""
                if src in ("cli", "app") and auto_wake:
                    should_wake_cli = src == "cli"
                    should_wake_app = src == "app"
                    wake_action = {
                        "attempted": False,
                        "mode": "pending_delivery_watch",
                        "note": "将在短观察窗口后核验消息是否被钩子消费，若未消费则自动唤醒。",
                    }
                else:
                    wake_action = {"attempted": False, "mode": f"queued_{src}_idle"}
        else:
            wake_action = {"attempted": False, "mode": f"queued_{target_type}"}

        conn.execute("COMMIT")

    from_label = f"{from_node}:{from_alias or from_conv_id[:8]}"
    with _connect() as conn:
        conn.execute(
            "UPDATE messages SET wake_result = ? WHERE id = ?",
            (json.dumps(wake_action, ensure_ascii=False), msg_id),
        )

    if should_wake_cli or should_wake_app:
        target_src_async = "cli" if should_wake_cli else "app"
        grace_sec = float(
            os.environ.get("TASK_BUS_DELIVERY_GRACE_SECONDS", str(DEFAULT_DELIVERY_GRACE_SECONDS))
        )

        def _deferred_remote_wake() -> None:
            try:
                t_status_now = ""
                t_last_seen_now = 0.0
                with _connect() as c_st:
                    tr_st = c_st.execute(
                        "SELECT status, last_seen_at FROM tasks WHERE conversation_id = ?",
                        (target_value,),
                    ).fetchone()
                    if tr_st is not None:
                        t_status_now = str(tr_st["status"] or "")
                        t_last_seen_now = float(tr_st["last_seen_at"] or 0.0)
                busy_action, ls_state = _check_target_busy_for_wake(
                    target_value,
                    target_src_async,
                    task_status=t_status_now,
                    task_last_seen_at=t_last_seen_now,
                )
                if busy_action is not None:
                    res_obj: dict[str, Any] = busy_action
                else:
                    if ls_state.get("available") and ls_state.get("runState") == "RUN_STATE_IDLE":
                        del_info = _get_delivery_info(msg_id, target_value)
                        was_delivered = del_info.get("status") == "delivered"
                    else:
                        was_delivered, del_info = _wait_for_hook_delivery(msg_id, target_value, grace_sec)
                    if was_delivered:
                        res_obj = {
                            "attempted": False,
                            "woken": False,
                            "mode": "delivered_by_hook_no_wake",
                            "deliveredViaEvent": del_info.get("deliveredViaEvent", ""),
                        }
                    else:
                        now_w = time.time()
                        in_cd = False
                        with _connect() as c2:
                            c2.execute("BEGIN IMMEDIATE")
                            if not _is_delivery_still_pending(msg_id, target_value, conn=c2):
                                c2.execute("COMMIT")
                                was_delivered = True
                            else:
                                tr = c2.execute(
                                    "SELECT last_wake_at FROM tasks WHERE conversation_id = ?",
                                    (target_value,),
                                ).fetchone()
                                last_w = float(tr["last_wake_at"] or 0.0) if tr else 0.0
                                if now_w - last_w < WAKE_COOLDOWN_SECONDS:
                                    in_cd = True
                                else:
                                    c2.execute(
                                        "UPDATE tasks SET last_wake_at = ? WHERE conversation_id = ?",
                                        (now_w, target_value),
                                    )
                                c2.execute("COMMIT")
                        if was_delivered:
                            del_info = _get_delivery_info(msg_id, target_value)
                            res_obj = {
                                "attempted": False,
                                "woken": False,
                                "mode": "delivered_by_hook_no_wake",
                                "deliveredViaEvent": del_info.get("deliveredViaEvent", ""),
                            }
                        elif in_cd:
                            res_obj = {"attempted": False, "woken": False, "mode": f"{target_src_async}_wake_cooldown"}
                        elif target_src_async == "cli":
                            wres = _wake_cli_task(target_value, from_label=from_label, subject=subject, cwd=wake_cwd)
                            res_obj = {
                                "attempted": True,
                                "mode": "cli_woken_actively" if wres.get("woken") else "cli_wake_failed",
                                **wres,
                            }
                        else:
                            res_obj = _enqueue_app_wake(
                                target_value,
                                message_id=msg_id,
                                from_label=from_label,
                                subject=subject,
                                wait_seconds=0.0,
                            )
                            if ls_state.get("available"):
                                res_obj["runState"] = ls_state.get("runState")
                            if not res_obj.get("woken"):
                                _notify_macos_if_needed(from_label, subject, target_value)

                with _connect() as c3:
                    c3.execute(
                        "UPDATE messages SET wake_result = ? WHERE id = ?",
                        (json.dumps(res_obj, ensure_ascii=False), msg_id),
                    )
            except Exception as exc:
                log_error("deferred_remote_wake", exc)

        threading.Thread(target=_deferred_remote_wake, daemon=True).start()

    return {
        "ok": True,
        "duplicate": False,
        "messageId": msg_id,
        "msgUuid": msg_uuid,
        "target": target_value,
        "transport": via_transport,
        "wake": wake_action,
    }


def flush_pending_relay_pushes(limit: int = 30) -> int:
    """Retry any local outbound cross-node messages that previously failed to push."""
    cfg = relay_client.load_relay_config()
    if not cfg.get("enabled"):
        return 0
    now = time.time()
    with _connect() as conn:
        rows = conn.execute(
            """
            SELECT * FROM messages
            WHERE relay_status = 'pending_push'
              AND expires_at > ?
            ORDER BY id ASC
            LIMIT ?
            """,
            (now, limit),
        ).fetchall()

    pushed = 0
    for r in rows:
        meta: Any = {}
        try:
            meta = json.loads(r["metadata"] or "{}")
        except Exception:
            meta = {}
        payload = {
            "msgUuid": r["msg_uuid"],
            "fromNode": r["from_node"] or cfg["nodeId"],
            "fromConversationId": r["from_conversation_id"],
            "fromAlias": r["from_alias"] or "",
            "targetNode": r["target_node"],
            "targetType": r["target_type"],
            "targetValue": r["target_value"],
            "priority": r["priority"],
            "subject": r["subject"] or "",
            "body": r["body"],
            "metadata": meta,
            "autoWake": bool(r["wake_requested"]),
            "createdAt": float(r["created_at"] or now),
            "createdAtIso": r["created_at_iso"],
            "ttlSeconds": max(60, int(float(r["expires_at"] or now + 3600) - now)),
        }
        res = relay_client.deliver_remote_message(payload, cfg)
        if res.get("ok"):
            transport = str(res.get("transport") or "cloudflare")
            with _connect() as conn:
                conn.execute(
                    "UPDATE messages SET relay_status = 'pushed', relay_transport = ?, wake_result = ? WHERE id = ?",
                    (transport, json.dumps(res, ensure_ascii=False), r["id"]),
                )
            pushed += 1
    return pushed


def sweep_undelivered_wakes(*, limit: int = 20) -> list[dict[str, Any]]:
    """Actively inspect local pending direct messages that have not been consumed by hooks
    after the delivery grace window, and dispatch wake-ups without relying on fragile status guesses.
    """
    now = time.time()
    grace_sec = float(
        os.environ.get("TASK_BUS_DELIVERY_GRACE_SECONDS", str(DEFAULT_DELIVERY_GRACE_SECONDS))
    )
    cooldown_sec = float(
        os.environ.get("TASK_BUS_SWEEP_COOLDOWN_SECONDS", str(SWEEP_WAKE_COOLDOWN_SECONDS))
    )
    cutoff = now - max(0.0, grace_sec)
    local_node = get_local_node_id()

    with _connect() as conn:
        rows = conn.execute(
            """
            SELECT m.id, m.from_node, m.from_conversation_id, m.from_alias,
                   m.subject, m.created_at, m.wake_result, d.recipient_id
            FROM deliveries d
            JOIN messages m ON m.id = d.msg_id
            WHERE d.status = 'pending'
              AND m.target_type = 'task'
              AND m.wake_requested = 1
              AND m.expires_at > ?
              AND m.created_at <= ?
              AND (m.target_node = '' OR m.target_node = ?)
            ORDER BY m.id DESC
            LIMIT ?
            """,
            (now, cutoff, local_node, max(1, min(limit * 3, 100))),
        ).fetchall()

    # Deduplicate by recipient_id (keep newest pending message per recipient)
    by_recipient: dict[str, sqlite3.Row] = {}
    for r in rows:
        rid = str(r["recipient_id"] or "").strip()
        if rid and rid not in by_recipient:
            by_recipient[rid] = r

    triggered: list[dict[str, Any]] = []
    for recipient_id, r in list(by_recipient.items())[:limit]:
        msg_id = int(r["id"])
        prev_wake: dict[str, Any] = {}
        if r["wake_result"]:
            try:
                parsed = json.loads(r["wake_result"])
                if isinstance(parsed, dict):
                    prev_wake = parsed
            except Exception:
                pass

        attempts = int(prev_wake.get("sweepAttempts") or 0)
        if attempts >= MAX_SWEEP_WAKE_ATTEMPTS:
            continue
        prev_mode = str(prev_wake.get("mode") or "")
        # Never spam duplicate wakes for a message that has already dispatched an active wake
        if prev_wake.get("attempted") is True and prev_mode in (
            "app_woken_actively",
            "app_wake_queued",
            "cli_woken_actively",
        ):
            continue
        bridge_res = prev_wake.get("bridgeResult") if isinstance(prev_wake.get("bridgeResult"), dict) else {}
        if not bridge_res and prev_wake.get("wakeId"):
            bridge_res = _read_app_wake_result(str(prev_wake.get("wakeId") or ""))
        bridge_reason = str(bridge_res.get("reason") or "")
        if bridge_reason in (
            "target_conversation_not_found_or_not_activated",
            "wake_entered_queue_and_removed",
            "target_waiting_background_task",
            "submitted_via_hidden_pane",
            "submitted_via_app_ui_fallback",
        ):
            continue
        if _has_pending_app_wake_file(recipient_id):
            continue

        # Check authoritative runState AND background-task waiting state before waking
        t_src_hint = "app"
        t_status_hint = ""
        t_last_seen_hint = 0.0
        with _connect() as conn_hint:
            tr_h = conn_hint.execute(
                "SELECT source, status, last_seen_at FROM tasks WHERE conversation_id = ?",
                (recipient_id,),
            ).fetchone()
            if tr_h is not None:
                t_src_hint = str(tr_h["source"] or "app")
                t_status_hint = str(tr_h["status"] or "")
                t_last_seen_hint = float(tr_h["last_seen_at"] or 0.0)
        busy_action, _ls_state = _check_target_busy_for_wake(
            recipient_id,
            t_src_hint,
            task_status=t_status_hint,
            task_last_seen_at=t_last_seen_hint,
        )
        if busy_action is not None:
            continue

        target_src = ""
        wake_cwd = ""
        with _connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            if not _is_delivery_still_pending(msg_id, recipient_id, conn=conn):
                conn.execute("COMMIT")
                continue
            t_row = conn.execute(
                "SELECT * FROM tasks WHERE conversation_id = ?", (recipient_id,)
            ).fetchone()
            if t_row is None:
                inferred = infer_unregistered_source(recipient_id)
                if inferred not in ("app", "cli"):
                    conn.execute("COMMIT")
                    continue
                conn.execute(
                    """
                    INSERT INTO tasks (
                        conversation_id, node_id, alias, source, status, cwd, workspace_paths,
                        model_name, last_user_input, subscriptions, last_event,
                        registered_at, last_seen_at, last_wake_at, updated_at
                    ) VALUES (?, ?, NULL, ?, 'idle', '', '[]', '', '', '[]', 'inferred', ?, 0, 0, ?)
                    """,
                    (recipient_id, local_node, inferred, now, utc_now_iso()),
                )
                t_row = conn.execute(
                    "SELECT * FROM tasks WHERE conversation_id = ?", (recipient_id,)
                ).fetchone()

            target_src = str(t_row["source"] or "")
            if target_src not in ("app", "cli"):
                conn.execute("COMMIT")
                continue
            last_wake_at = float(t_row["last_wake_at"] or 0.0)
            if now - last_wake_at < cooldown_sec:
                conn.execute("COMMIT")
                continue
            wake_cwd = str(t_row["cwd"] or "")
            conn.execute(
                "UPDATE tasks SET last_wake_at = ? WHERE conversation_id = ?",
                (now, recipient_id),
            )
            conn.execute("COMMIT")

        from_node = str(r["from_node"] or local_node)
        from_alias = str(r["from_alias"] or "")
        from_cid = str(r["from_conversation_id"] or "external")
        from_label = f"{from_node}:{from_alias or from_cid[:8]}" if from_node != local_node else (
            f"{from_alias} ({from_cid[:8]})" if from_alias else from_cid[:8]
        )
        subj = str(r["subject"] or "").strip()

        if target_src == "cli":
            wres = _wake_cli_task(recipient_id, from_label=from_label, subject=subj, cwd=wake_cwd)
            wake_res: dict[str, Any] = {
                "attempted": True,
                "mode": "cli_woken_actively" if wres.get("woken") else "cli_wake_failed",
                "viaSweep": True,
                "sweepAttempts": attempts + 1,
                **wres,
            }
        else:
            wake_res = _enqueue_app_wake(
                recipient_id,
                message_id=msg_id,
                from_label=from_label,
                subject=subj,
                wait_seconds=0.0,
            )
            wake_res["viaSweep"] = True
            wake_res["sweepAttempts"] = attempts + 1
            if not wake_res.get("woken"):
                _notify_macos_if_needed(from_label, subj, recipient_id)

        with _connect() as conn:
            conn.execute(
                "UPDATE messages SET wake_result = ? WHERE id = ?",
                (json.dumps(wake_res, ensure_ascii=False), msg_id),
            )
        triggered.append({"messageId": msg_id, "recipientId": recipient_id, "wake": wake_res})

    return triggered


def create_local_conversation(
    *,
    title: str = "",
    prompt: str = "",
    model: str = "",
    project_id: str = "",
    environment_id: str = "",
    tags: list[str] | None = None,
    alias: str | None = None,
    subscriptions: list[str] | None = None,
    timeout: float = 10.0,
) -> dict[str, Any]:
    """Create a new local Antigravity App conversation via official
    product.v1.ConversationService/CreateConversation and register it on the local bus.
    """
    clean_title = str(title or "").strip()
    clean_prompt = str(prompt or "").strip()
    clean_model = str(model or "").strip()
    clean_project = str(project_id or "").strip()
    clean_env = str(environment_id or "").strip()
    clean_tags = _normalize_list(tags)
    clean_alias = str(alias or "").strip() or None
    clean_subs = _normalize_list(subscriptions)

    if clean_env and not clean_project:
        return {
            "ok": False,
            "error": "projectId is required when environmentId is set",
            "nodeId": get_local_node_id(),
            "transport": "local",
        }

    addr, token = load_ls_endpoint()
    if not addr or not token:
        return {
            "ok": False,
            "error": "missing_ls_endpoint (ANTIGRAVITY_LS_ADDRESS / ANTIGRAVITY_CSRF_TOKEN unavailable)",
            "nodeId": get_local_node_id(),
            "transport": "local",
        }

    req_body: dict[str, Any] = {}
    if clean_title:
        req_body["title"] = clean_title
    if clean_model:
        req_body["model"] = clean_model
    if clean_project:
        req_body["projectId"] = clean_project
    if clean_env:
        req_body["environmentId"] = clean_env
    if clean_tags:
        req_body["tags"] = clean_tags
    if clean_prompt:
        req_body["prompt"] = [{"text": clean_prompt}]

    url = f"http://{addr}/product.v1.ConversationService/CreateConversation"
    body_bytes = json.dumps(req_body, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body_bytes,
        headers={
            "Content-Type": "application/json",
            "Connect-Protocol-Version": "1",
            "x-antigravity-csrf-token": token,
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=max(2.0, float(timeout or 10.0))) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            data = json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        err_body = ""
        try:
            err_body = exc.read().decode("utf-8", errors="replace")[:300]
        except Exception:
            pass
        return {
            "ok": False,
            "error": f"CreateConversation HTTP {exc.code}: {err_body or exc.reason}",
            "nodeId": get_local_node_id(),
            "transport": "local",
        }
    except Exception as exc:
        return {
            "ok": False,
            "error": f"CreateConversation failed: {type(exc).__name__}: {exc}",
            "nodeId": get_local_node_id(),
            "transport": "local",
        }

    conversation = data.get("conversation") if isinstance(data, dict) else None
    if not isinstance(conversation, dict):
        conversation = data if isinstance(data, dict) else {}
    cid = str(conversation.get("id") or "").strip()
    if not cid:
        return {
            "ok": False,
            "error": "CreateConversation returned no conversation.id",
            "rawResponse": data,
            "nodeId": get_local_node_id(),
            "transport": "local",
        }

    local_node = get_local_node_id()
    now = time.time()
    now_iso = utc_now_iso()
    initial_status = "running" if clean_prompt else "idle"
    summary_input = (clean_prompt or clean_title)[:240]

    # Insert or update local tasks table with source='app' and optional alias/subscriptions
    with _connect() as conn:
        conn.execute("BEGIN IMMEDIATE")
        if clean_alias:
            conn.execute(
                "UPDATE tasks SET alias = NULL WHERE alias = ? AND conversation_id != ?",
                (clean_alias, cid),
            )
        existing = conn.execute(
            "SELECT * FROM tasks WHERE conversation_id = ?", (cid,)
        ).fetchone()
        if existing is None:
            conn.execute(
                """
                INSERT INTO tasks (
                    conversation_id, node_id, alias, source, status, cwd, workspace_paths,
                    model_name, last_user_input, subscriptions, last_event,
                    registered_at, last_seen_at, last_wake_at, updated_at
                ) VALUES (?, ?, ?, 'app', ?, '', '[]', ?, ?, ?, 'create_task', ?, ?, 0, ?)
                """,
                (
                    cid,
                    local_node,
                    clean_alias,
                    initial_status,
                    clean_model,
                    summary_input,
                    json.dumps(clean_subs, ensure_ascii=False),
                    now,
                    now,
                    now_iso,
                ),
            )
        else:
            conn.execute(
                """
                UPDATE tasks
                SET node_id = ?, alias = COALESCE(?, alias), source = 'app', status = ?,
                    model_name = CASE WHEN ? != '' THEN ? ELSE model_name END,
                    last_user_input = CASE WHEN ? != '' THEN ? ELSE last_user_input END,
                    subscriptions = ?, last_event = 'create_task', last_seen_at = ?, updated_at = ?
                WHERE conversation_id = ?
                """,
                (
                    local_node,
                    clean_alias,
                    initial_status,
                    clean_model,
                    clean_model,
                    summary_input,
                    summary_input,
                    json.dumps(clean_subs, ensure_ascii=False),
                    now,
                    now_iso,
                    cid,
                ),
            )
        row = conn.execute("SELECT * FROM tasks WHERE conversation_id = ?", (cid,)).fetchone()
        conn.execute("COMMIT")

    task_dict = _task_row_to_dict(row) if row is not None else {
        "conversationId": cid,
        "nodeId": local_node,
        "alias": clean_alias or "",
        "source": "app",
        "status": initial_status,
        "cwd": "",
        "modelName": clean_model,
        "lastUserInput": summary_input,
        "subscriptions": clean_subs,
        "updatedAt": now_iso,
    }
    remote_task_entry = {
        "nodeId": local_node,
        "conversationId": cid,
        "alias": task_dict.get("alias") or "",
        "source": "app",
        "status": task_dict.get("status") or initial_status,
        "cwd": task_dict.get("cwd") or "",
        "modelName": task_dict.get("modelName") or clean_model,
        "lastUserInput": task_dict.get("lastUserInput") or summary_input,
        "subscriptions": task_dict.get("subscriptions") or clean_subs,
        "lastSeenAt": now,
        "updatedAt": now_iso,
    }

    return {
        "ok": True,
        "nodeId": local_node,
        "conversationId": cid,
        "alias": remote_task_entry["alias"],
        "subscriptions": remote_task_entry["subscriptions"],
        "task": remote_task_entry,
        "conversation": conversation,
        "transport": "local",
    }


def create_task(
    *,
    target_node: str | None = None,
    title: str = "",
    prompt: str = "",
    model: str = "",
    project_id: str = "",
    environment_id: str = "",
    tags: list[str] | None = None,
    alias: str | None = None,
    subscriptions: list[str] | None = None,
    wait_timeout: float = 20.0,
) -> dict[str, Any]:
    """Create a new Antigravity App conversation locally or on a remote node (LAN-first + Cloudflare fallback)."""
    local_node = get_local_node_id()
    tn = str(target_node or "").strip()

    if not tn or tn == local_node:
        return create_local_conversation(
            title=title,
            prompt=prompt,
            model=model,
            project_id=project_id,
            environment_id=environment_id,
            tags=tags,
            alias=alias,
            subscriptions=subscriptions,
        )

    payload: dict[str, Any] = {}
    if title:
        payload["title"] = str(title)
    if prompt:
        payload["prompt"] = str(prompt)
    if model:
        payload["model"] = str(model)
    if project_id:
        payload["projectId"] = str(project_id)
    if environment_id:
        payload["environmentId"] = str(environment_id)
    if tags:
        payload["tags"] = _normalize_list(tags)
    if alias:
        payload["alias"] = str(alias).strip()
    if subscriptions:
        payload["subscriptions"] = _normalize_list(subscriptions)

    remote_res = relay_client.create_remote_task(
        tn,
        payload,
        wait_timeout=max(2.0, min(float(wait_timeout or 20.0), 60.0)),
    )
    if not remote_res.get("ok"):
        return {
            "ok": False,
            "targetNode": tn,
            "transport": remote_res.get("transport", ""),
            "error": remote_res.get("reason") or "remote_create_task_failed",
            "relayResult": remote_res,
        }

    if remote_res.get("pending"):
        return {
            "ok": True,
            "pending": True,
            "targetNode": tn,
            "transport": remote_res.get("transport", "cloudflare"),
            "cmdUuid": remote_res.get("cmdUuid", ""),
            "note": "命令已提交至云端中继，等待目标节点下一次同步执行。",
            "lanFallbackReason": remote_res.get("lanFallbackReason", ""),
        }

    resp_data = remote_res.get("response") if isinstance(remote_res.get("response"), dict) else {}
    if resp_data.get("ok") is False:
        return {
            "ok": False,
            "targetNode": tn,
            "transport": remote_res.get("transport", ""),
            "error": resp_data.get("error") or "remote_create_task_failed",
            "relayResult": remote_res,
        }

    # Immediately cache the newly created remote task in local SQLite so send_task_message works right away
    task_entry = resp_data.get("task") if isinstance(resp_data.get("task"), dict) else None
    cid = str(resp_data.get("conversationId") or (task_entry or {}).get("conversationId") or "").strip()
    if task_entry is None and cid:
        task_entry = {
            "nodeId": tn,
            "conversationId": cid,
            "alias": str(resp_data.get("alias") or payload.get("alias") or "").strip(),
            "source": "app",
            "status": "running" if prompt else "idle",
            "cwd": "",
            "modelName": str(model or "").strip(),
            "lastUserInput": str(prompt or title or "")[:240],
            "subscriptions": _normalize_list(resp_data.get("subscriptions") or subscriptions),
            "lastSeenAt": time.time(),
            "updatedAt": utc_now_iso(),
        }
    if task_entry:
        task_entry.setdefault("nodeId", tn)
        try:
            upsert_remote_tasks([task_entry])
        except Exception as exc:
            log_error("create_task.upsert_remote_tasks", exc)

    out: dict[str, Any] = {
        "ok": True,
        "nodeId": str(resp_data.get("nodeId") or tn),
        "conversationId": cid,
        "alias": str(resp_data.get("alias") or (task_entry or {}).get("alias") or ""),
        "subscriptions": resp_data.get("subscriptions") or (task_entry or {}).get("subscriptions") or [],
        "transport": remote_res.get("transport", ""),
        "conversation": resp_data.get("conversation"),
    }
    if remote_res.get("cmdUuid"):
        out["cmdUuid"] = remote_res["cmdUuid"]
    if remote_res.get("lanFallbackReason"):
        out["lanFallbackReason"] = remote_res["lanFallbackReason"]
    return out




