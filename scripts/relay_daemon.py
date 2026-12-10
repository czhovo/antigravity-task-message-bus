"""Hybrid LAN + Cloudflare Relay Daemon for task-message-bus (low-cost v2.1).

Optimizations to stay well within Cloudflare Free tier (< 5% daily quota):
1. Combined 4-in-1 POST /api/sync endpoint (1 request instead of 4).
2. Local task list SHA-256 dirty check: only upload tasks when changed (near-zero SQLite writes).
3. Adaptive cloud sync interval: 60s when peer LAN is reachable, 15s when WAN-only,
   plus immediate sync whenever local tasks change or outbound retries are pending.
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import signal
import sys
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

import bus_core
import relay_client


def _log_path() -> str:
    d = relay_client.get_data_dir()
    os.makedirs(d, exist_ok=True)
    return os.path.join(d, "relay_daemon.log")


def _pid_path() -> str:
    d = relay_client.get_data_dir()
    os.makedirs(d, exist_ok=True)
    return os.path.join(d, "relay_daemon.pid")


def log(msg: str) -> None:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    line = f"[{ts}] {msg}"
    try:
        with open(_log_path(), "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass
    try:
        print(line, flush=True)
    except Exception:
        pass


def _extract_bearer(headers: Any) -> str:
    auth = str(headers.get("Authorization") or "")
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    return str(headers.get("X-Relay-Token") or "").strip()


def _compute_tasks_digest(tasks: list[dict[str, Any]]) -> str:
    """Stable digest of meaningful task fields (excludes fast-changing timestamps)."""
    normalized = [
        (
            t.get("conversationId", ""),
            t.get("alias", ""),
            t.get("source", ""),
            t.get("status", ""),
            t.get("cwd", ""),
            t.get("modelName", ""),
            tuple(t.get("subscriptions") or []),
            (t.get("lastUserInput") or "")[:120],
        )
        for t in tasks
    ]
    raw = json.dumps(normalized, ensure_ascii=False, sort_keys=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


class LanRelayHandler(BaseHTTPRequestHandler):
    server_version = "TaskBusLanRelay/2.1"

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send_json(self, code: int, obj: dict[str, Any]) -> None:
        raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _check_auth(self) -> tuple[bool, dict[str, Any]]:
        cfg = relay_client.load_relay_config()
        expected = cfg.get("token") or ""
        provided = _extract_bearer(self.headers)
        if not expected or not provided or not hmac.compare_digest(expected, provided):
            self._send_json(401, {"ok": False, "error": "Unauthorized"})
            return False, cfg
        return True, cfg

    def do_GET(self) -> None:
        if self.path == "/local/health":
            cfg = relay_client.load_relay_config()
            self._send_json(
                200,
                {
                    "ok": True,
                    "nodeId": cfg["nodeId"],
                    "lanPort": cfg["lanPort"],
                    "time": bus_core.utc_now_iso(),
                },
            )
            return

        if self.path == "/local/tasks":
            ok, cfg = self._check_auth()
            if not ok:
                return
            tasks = bus_core.export_local_tasks(limit=80)
            self._send_json(200, {"ok": True, "nodeId": cfg["nodeId"], "tasks": tasks})
            return

        self._send_json(404, {"ok": False, "error": "Not found"})

    def do_POST(self) -> None:
        if self.path not in ("/local/receive", "/local/create-task"):
            self._send_json(404, {"ok": False, "error": "Not found"})
            return

        ok, _cfg = self._check_auth()
        if not ok:
            return

        try:
            length = int(self.headers.get("Content-Length") or "0")
            raw = self.rfile.read(min(length, 4 * 1024 * 1024)).decode("utf-8", errors="replace")
            payload = json.loads(raw) if raw else {}
            if not isinstance(payload, dict):
                self._send_json(400, {"ok": False, "error": "JSON object expected"})
                return
        except Exception as exc:
            self._send_json(400, {"ok": False, "error": f"Invalid JSON: {exc}"})
            return

        if self.path == "/local/create-task":
            try:
                res = bus_core.create_local_conversation(
                    title=str(payload.get("title") or ""),
                    prompt=str(payload.get("prompt") or ""),
                    model=str(payload.get("model") or ""),
                    project_id=str(payload.get("projectId") or ""),
                    environment_id=str(payload.get("environmentId") or ""),
                    tags=payload.get("tags") if isinstance(payload.get("tags"), list) else None,
                    alias=payload.get("alias"),
                    subscriptions=payload.get("subscriptions") if isinstance(payload.get("subscriptions"), list) else None,
                )
                res["transport"] = "lan"
                log(
                    f"LAN create-task ok={res.get('ok')} cid={str(res.get('conversationId') or '')[:8]} "
                    f"alias={res.get('alias') or ''} err={res.get('error') or ''}"
                )
                self._send_json(200 if res.get("ok") else 500, res)
            except Exception as exc:
                bus_core.log_error("relay_daemon.lan_create_task", exc)
                self._send_json(500, {"ok": False, "error": f"{type(exc).__name__}: {exc}"})
            return

        try:
            res = bus_core.ingest_remote_message(payload, via_transport="lan")
            log(
                f"LAN received msgUuid={res.get('msgUuid')} from={payload.get('fromNode')} "
                f"target={res.get('target')} dup={res.get('duplicate')} wake={res.get('wake', {}).get('mode', '')}"
            )
            self._send_json(200, res)
        except Exception as exc:
            bus_core.log_error("relay_daemon.lan_receive", exc)
            self._send_json(500, {"ok": False, "error": f"{type(exc).__name__}: {exc}"})


class SyncState:
    def __init__(self) -> None:
        self.last_tasks_digest: str = ""
        self.last_tasks_version: int = 0
        self.last_cloud_sync_at: float = 0.0
        self.lan_peer_reachable: bool = False


def sync_once(
    *,
    state: SyncState | None = None,
    force_upload_tasks: bool = False,
    verbose: bool = False,
) -> dict[str, Any]:
    cfg = relay_client.load_relay_config()
    if not cfg.get("enabled"):
        return {"ok": False, "reason": "relay_not_enabled", "configPath": cfg["configPath"]}

    st = state or SyncState()
    local_tasks = bus_core.export_local_tasks(limit=80)
    digest = _compute_tasks_digest(local_tasks)
    should_upload = force_upload_tasks or (digest != st.last_tasks_digest)

    res = relay_client.sync_all_cloud(
        cfg,
        tasks=local_tasks if should_upload else None,
        last_tasks_version=st.last_tasks_version,
        pull_limit=50,
    )

    summary: dict[str, Any] = {
        "ok": bool(res.get("ok")),
        "nodeId": cfg["nodeId"],
        "lanUrls": relay_client.get_local_lan_urls(cfg["lanPort"]),
        "tasksUploaded": len(local_tasks) if (should_upload and res.get("ok")) else 0,
        "nodesCount": 0,
        "peerTasksSynced": 0,
        "cloudMessagesPulled": 0,
        "cloudCommandsExecuted": 0,
        "pendingPushesFlushed": 0,
        "lanPeerReachable": False,
    }

    if res.get("ok"):
        st.last_cloud_sync_at = time.time()
        if should_upload:
            st.last_tasks_digest = digest
        if isinstance(res.get("tasksVersion"), int):
            st.last_tasks_version = int(res["tasksVersion"])
        nodes = res.get("nodes") or []
        summary["nodesCount"] = len(nodes)

        peer_tasks = res.get("peerTasks")
        if isinstance(peer_tasks, list):
            summary["peerTasksSynced"] = bus_core.upsert_remote_tasks(peer_tasks)

        incoming = res.get("messages") or []
        acks: list[dict[str, Any]] = []
        for msg in incoming:
            try:
                ing = bus_core.ingest_remote_message(msg, via_transport="cloudflare")
                if ing.get("ok"):
                    acks.append(
                        {
                            "msgUuid": msg.get("msgUuid") or ing.get("msgUuid"),
                            "wakeResult": ing.get("wake") or {"duplicate": bool(ing.get("duplicate"))},
                        }
                    )
                    if not ing.get("duplicate"):
                        log(
                            f"CLOUD pulled msgUuid={ing.get('msgUuid')} from={msg.get('fromNode')} "
                            f"target={ing.get('target')} wake={ing.get('wake', {}).get('mode', '')}"
                        )
            except Exception as exc:
                bus_core.log_error("relay_daemon.ingest_cloud", exc)

        if acks:
            relay_client.ack_messages_cloud(acks, cfg)
        summary["cloudMessagesPulled"] = len(acks)

        commands = res.get("commands") or []
        cmd_done = 0
        for cmd in commands:
            cmd_uuid = str(cmd.get("cmdUuid") or "").strip()
            action = str(cmd.get("action") or "").strip()
            cmd_payload = cmd.get("payload") if isinstance(cmd.get("payload"), dict) else {}
            if not cmd_uuid:
                continue
            try:
                if action == "create_task":
                    exec_res = bus_core.create_local_conversation(
                        title=str(cmd_payload.get("title") or ""),
                        prompt=str(cmd_payload.get("prompt") or ""),
                        model=str(cmd_payload.get("model") or ""),
                        project_id=str(cmd_payload.get("projectId") or ""),
                        environment_id=str(cmd_payload.get("environmentId") or ""),
                        tags=cmd_payload.get("tags") if isinstance(cmd_payload.get("tags"), list) else None,
                        alias=cmd_payload.get("alias"),
                        subscriptions=cmd_payload.get("subscriptions")
                        if isinstance(cmd_payload.get("subscriptions"), list)
                        else None,
                    )
                    exec_res["transport"] = "cloudflare"
                    relay_client.report_command_result_cloud(
                        cmd_uuid,
                        ok=bool(exec_res.get("ok")),
                        result=exec_res,
                        error=str(exec_res.get("error") or ""),
                        cfg=cfg,
                    )
                    log(
                        f"CLOUD command action={action} cmdUuid={cmd_uuid[:8]} from={cmd.get('fromNode')} "
                        f"ok={exec_res.get('ok')} cid={str(exec_res.get('conversationId') or '')[:8]}"
                    )
                    if exec_res.get("ok"):
                        st.last_tasks_digest = ""
                    cmd_done += 1
                else:
                    relay_client.report_command_result_cloud(
                        cmd_uuid,
                        ok=False,
                        error=f"unsupported_action:{action}",
                        cfg=cfg,
                    )
            except Exception as exc:
                bus_core.log_error("relay_daemon.exec_cloud_command", exc)
                relay_client.report_command_result_cloud(
                    cmd_uuid,
                    ok=False,
                    error=f"{type(exc).__name__}: {exc}",
                    cfg=cfg,
                )
        summary["cloudCommandsExecuted"] = cmd_done

    summary["pendingPushesFlushed"] = bus_core.flush_pending_relay_pushes(limit=30)
    st.lan_peer_reachable = relay_client.probe_any_peer_lan(cfg)
    summary["lanPeerReachable"] = st.lan_peer_reachable

    if verbose:
        log(f"sync_once: {json.dumps(summary, ensure_ascii=False)}")
    return summary


def run_daemon() -> int:
    cfg = relay_client.load_relay_config()
    if not cfg.get("enabled"):
        log(f"Relay is disabled or not configured at {cfg['configPath']}. Exiting.")
        return 1

    try:
        with open(_pid_path(), "w", encoding="utf-8") as f:
            f.write(str(os.getpid()))
    except Exception:
        pass

    stop_event = threading.Event()

    def _handle_sig(_signum: int, _frame: Any) -> None:
        stop_event.set()

    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                signal.signal(sig, _handle_sig)
            except Exception:
                pass

    lan_port = int(cfg["lanPort"])
    httpd: ThreadingHTTPServer | None = None
    try:
        ThreadingHTTPServer.allow_reuse_address = True
        httpd = ThreadingHTTPServer(("0.0.0.0", lan_port), LanRelayHandler)
        t_http = threading.Thread(target=httpd.serve_forever, daemon=True)
        t_http.start()
        log(
            f"Started task-message-bus relay daemon v2.1: nodeId={cfg['nodeId']} "
            f"lanPort={lan_port} lanUrls={relay_client.get_local_lan_urls(lan_port)} "
            f"lanSync={cfg['lanSyncIntervalSeconds']}s wanSync={cfg['wanSyncIntervalSeconds']}s"
        )
    except Exception as exc:
        log(f"WARNING: Failed to bind LAN server on port {lan_port}: {exc} (continuing with Cloudflare relay only)")

    state = SyncState()
    local_check_interval = 5.0
    first = True
    try:
        while not stop_event.is_set():
            try:
                cur_cfg = relay_client.load_relay_config()
                now = time.time()
                target_interval = (
                    float(cur_cfg["lanSyncIntervalSeconds"])
                    if state.lan_peer_reachable
                    else float(cur_cfg["wanSyncIntervalSeconds"])
                )
                # Fast local-only dirty check: trigger early sync if local tasks changed
                local_tasks = bus_core.export_local_tasks(limit=80)
                cur_digest = _compute_tasks_digest(local_tasks)
                tasks_dirty = cur_digest != state.last_tasks_digest

                if first or tasks_dirty or (now - state.last_cloud_sync_at >= target_interval):
                    sync_once(state=state, force_upload_tasks=first, verbose=first)
                    first = False
                else:
                    # Only flush any pending outbound retries without hitting cloud when idle
                    bus_core.flush_pending_relay_pushes(limit=30)

                # Actively check for any local pending direct messages not yet consumed by hooks
                swept = bus_core.sweep_undelivered_wakes(limit=20)
                for item in swept:
                    log(
                        f"SWEEP_WAKE msgId={item.get('messageId')} target={str(item.get('recipientId', ''))[:8]} "
                        f"mode={item.get('wake', {}).get('mode', '')} attempt={item.get('wake', {}).get('sweepAttempts', 1)}"
                    )
            except Exception as exc:
                bus_core.log_error("relay_daemon.sync_loop", exc)
                log(f"sync loop error: {type(exc).__name__}: {exc}")
            stop_event.wait(local_check_interval)
    finally:
        if httpd is not None:
            try:
                httpd.shutdown()
                httpd.server_close()
            except Exception:
                pass
        log("Relay daemon stopped.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Hybrid LAN + Cloudflare Relay Daemon")
    parser.add_argument("--once", action="store_true", help="Run one sync cycle and exit")
    args = parser.parse_args()
    if args.once:
        res = sync_once(force_upload_tasks=True, verbose=True)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1
    return run_daemon()


if __name__ == "__main__":
    raise SystemExit(main())
