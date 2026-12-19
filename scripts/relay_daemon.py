"""Hybrid LAN + Cloudflare Relay Daemon for task-message-bus (ultra-low-cost v2.3).

Optimizations to keep Cloudflare Durable Objects rows_written < 500/day (< 0.5% Free quota):
1. LAN-first peer task sync: when LAN peer is reachable, pull tasks via GET /local/tasks
   directly (0 Cloudflare reads/writes) and skip uploading/reading remote_tasks on Cloudflare.
2. Per-task stable signature diff: compute field-level SHA-256 per conversationId (order-independent)
   and upload ONLY the specific tasks whose meaningful fields changed (never re-upload all 80).
3. Strict debounce + adaptive cloud sync interval: 120s lightweight keepalive on LAN, 15s on WAN,
   with >=30s minimum interval between cloud task diff uploads (no 5s dirty-loop thrashing).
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


def _task_signature(t: dict[str, Any]) -> str:
    """Stable per-task field signature (excludes volatile timestamps and list ordering)."""
    fields = (
        str(t.get("conversationId") or ""),
        str(t.get("alias") or ""),
        str(t.get("source") or ""),
        str(t.get("status") or ""),
        str(t.get("cwd") or ""),
        str(t.get("modelName") or ""),
        sorted(str(s) for s in (t.get("subscriptions") or [])),
        str(t.get("lastUserInput") or "")[:120],
    )
    raw = json.dumps(fields, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _compute_tasks_digest(tasks: list[dict[str, Any]]) -> str:
    """Order-independent digest of local tasks (sorted by conversationId)."""
    pairs = sorted(
        (str(t.get("conversationId") or ""), _task_signature(t))
        for t in tasks
        if t.get("conversationId")
    )
    raw = json.dumps(pairs, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


class LanRelayHandler(BaseHTTPRequestHandler):
    server_version = "TaskBusLanRelay/2.3"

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
        self.uploaded_task_sigs: dict[str, str] = {}
        self.last_tasks_version: int = 0
        self.last_cloud_sync_at: float = 0.0
        self.last_cloud_task_upload_at: float = 0.0
        self.last_lan_task_sync_at: float = 0.0
        self.lan_peer_reachable: bool = False


def sync_lan_tasks_once(state: SyncState, cfg: dict[str, Any]) -> tuple[bool, int]:
    """Pull peer tasks directly over LAN (zero Cloudflare requests/writes)."""
    reachable, peer_tasks = relay_client.fetch_peer_tasks_lan(cfg)
    state.lan_peer_reachable = reachable
    state.last_lan_task_sync_at = time.time()
    synced = 0
    if reachable and peer_tasks:
        synced = bus_core.upsert_remote_tasks(peer_tasks)
    return reachable, synced


def _diff_changed_tasks(
    local_tasks: list[dict[str, Any]],
    uploaded_sigs: dict[str, str],
    *,
    force_all: bool = False,
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """Return only tasks whose meaningful fields changed since last cloud upload."""
    changed: list[dict[str, Any]] = []
    cur_sigs: dict[str, str] = {}
    for t in local_tasks:
        cid = str(t.get("conversationId") or "").strip()
        if not cid:
            continue
        sig = _task_signature(t)
        cur_sigs[cid] = sig
        if force_all or uploaded_sigs.get(cid) != sig:
            changed.append(t)
    return changed, cur_sigs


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
    now = time.time()

    # 1. Try direct LAN peer task sync first (0 Cloudflare writes)
    lan_reachable, lan_peer_tasks_synced = sync_lan_tasks_once(st, cfg)

    # 2. Decide whether to upload task diffs to Cloudflare:
    #    - When LAN peer is reachable (and not forced): skip uploading tasks to Cloudflare completely (0 rows_written!)
    #    - When WAN-only (or forced): upload ONLY changed tasks (per-task diff) with debounce
    tasks_to_upload: list[dict[str, Any]] | None = None
    cur_sigs: dict[str, str] = {}
    upload_min_gap = float(cfg.get("cloudTaskUploadMinIntervalSeconds") or 30.0)
    allow_task_upload = force_upload_tasks or (
        (not lan_reachable) and (now - st.last_cloud_task_upload_at >= upload_min_gap)
    )
    if allow_task_upload:
        local_tasks = bus_core.export_local_tasks(limit=80)
        changed, cur_sigs = _diff_changed_tasks(
            local_tasks,
            st.uploaded_task_sigs,
            force_all=force_upload_tasks and not st.uploaded_task_sigs,
        )
        if changed:
            tasks_to_upload = changed

    res = relay_client.sync_all_cloud(
        cfg,
        tasks=tasks_to_upload,
        last_tasks_version=st.last_tasks_version,
        skip_peer_tasks=lan_reachable,
        pull_limit=50,
    )

    summary: dict[str, Any] = {
        "ok": bool(res.get("ok")),
        "nodeId": cfg["nodeId"],
        "lanUrls": relay_client.get_local_lan_urls(cfg["lanPort"]),
        "tasksUploaded": len(tasks_to_upload) if (tasks_to_upload and res.get("ok")) else 0,
        "tasksWrittenCloud": int(res.get("writtenCount") or 0) if res.get("ok") else 0,
        "nodesCount": 0,
        "lanPeerTasksSynced": lan_peer_tasks_synced,
        "peerTasksSynced": 0,
        "cloudMessagesPulled": 0,
        "cloudCommandsExecuted": 0,
        "pendingPushesFlushed": 0,
        "lanPeerReachable": lan_reachable,
    }

    if res.get("ok"):
        st.last_cloud_sync_at = time.time()
        if tasks_to_upload is not None:
            st.uploaded_task_sigs.update(cur_sigs)
            st.last_cloud_task_upload_at = st.last_cloud_sync_at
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

        # If peer LAN wasn't known before cloud sync, retry LAN immediately after peer cache refresh
        if not lan_reachable and nodes:
            lan_reachable2, lan_synced2 = sync_lan_tasks_once(st, cfg)
            summary["lanPeerReachable"] = lan_reachable2
            summary["lanPeerTasksSynced"] = lan_synced2

    summary["pendingPushesFlushed"] = bus_core.flush_pending_relay_pushes(limit=30)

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
            f"Started task-message-bus relay daemon v2.3: nodeId={cfg['nodeId']} "
            f"lanPort={lan_port} lanUrls={relay_client.get_local_lan_urls(lan_port)} "
            f"lanSync={cfg['lanSyncIntervalSeconds']}s wanSync={cfg['wanSyncIntervalSeconds']}s "
            f"lanTaskSync={cfg['lanTaskSyncIntervalSeconds']}s"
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
                cloud_interval = (
                    float(cur_cfg["lanSyncIntervalSeconds"])
                    if state.lan_peer_reachable
                    else float(cur_cfg["wanSyncIntervalSeconds"])
                )
                lan_task_interval = float(cur_cfg["lanTaskSyncIntervalSeconds"])

                if first or (now - state.last_cloud_sync_at >= cloud_interval):
                    # On initial start, never force full cloud task upload if LAN peer is already reachable
                    sync_once(state=state, force_upload_tasks=False, verbose=first)
                    first = False
                else:
                    # Periodic direct LAN task sync (zero Cloudflare traffic/writes)
                    if now - state.last_lan_task_sync_at >= lan_task_interval:
                        prev_lan = state.lan_peer_reachable
                        now_lan, _ = sync_lan_tasks_once(state, cur_cfg)
                        # If we just lost LAN reachability, trigger an earlier WAN sync next tick
                        if prev_lan and not now_lan:
                            state.last_cloud_sync_at = 0.0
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
        res = sync_once(force_upload_tasks=False, verbose=True)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1
    return run_daemon()


if __name__ == "__main__":
    raise SystemExit(main())
