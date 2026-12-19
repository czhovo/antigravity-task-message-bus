"""Zero-dependency HTTP client for hybrid LAN-first + Cloudflare Workers relay.

Transport priority:
1. Direct LAN HTTP to peer's local relay_daemon (fast timeout, ~1.2s, zero WAN hops)
2. Automatic fallback to Cloudflare Workers + Durable Object relay over HTTPS
"""

from __future__ import annotations

import json
import os
import platform
import socket
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

DEFAULT_LAN_PORT = 18765
DEFAULT_LAN_TIMEOUT = 1.2
DEFAULT_CLOUD_TIMEOUT = 6.0
DEFAULT_POLL_INTERVAL = 5.0
DEFAULT_LAN_SYNC_INTERVAL = 120.0
DEFAULT_WAN_SYNC_INTERVAL = 15.0
DEFAULT_LAN_TASK_SYNC_INTERVAL = 15.0
DEFAULT_CLOUD_TASK_UPLOAD_MIN_INTERVAL = 30.0


def get_data_dir() -> str:
    env_dir = os.environ.get("TASK_BUS_DATA_DIR")
    if env_dir:
        return os.path.abspath(env_dir)
    return os.path.join(os.path.expanduser("~"), ".gemini", "antigravity", "task_bus")


def get_relay_config_path() -> str:
    custom = os.environ.get("TASK_BUS_RELAY_CONFIG")
    if custom:
        return os.path.abspath(custom)
    return os.path.join(get_data_dir(), "relay.json")


def get_peer_cache_path() -> str:
    return os.path.join(get_data_dir(), "peer_lan_cache.json")


def load_relay_config() -> dict[str, Any]:
    path = get_relay_config_path()
    cfg: dict[str, Any] = {}
    if os.path.isfile(path):
        try:
            with open(path, "r", encoding="utf-8-sig") as f:
                loaded = json.load(f)
            if isinstance(loaded, dict):
                cfg = loaded
        except Exception:
            cfg = {}

    enabled = bool(cfg.get("enabled", False))
    node_id = (
        os.environ.get("TASK_BUS_NODE_ID")
        or str(cfg.get("nodeId") or "")
        or _default_node_id()
    ).strip()
    relay_url = str(cfg.get("relayUrl") or "").strip().rstrip("/")
    token = str(cfg.get("token") or "").strip()
    lan_port = int(cfg.get("lanPort") or DEFAULT_LAN_PORT)
    lan_timeout = float(cfg.get("lanTimeoutSeconds") or DEFAULT_LAN_TIMEOUT)
    cloud_timeout = float(cfg.get("cloudTimeoutSeconds") or DEFAULT_CLOUD_TIMEOUT)
    poll_interval = float(cfg.get("pollIntervalSeconds") or DEFAULT_POLL_INTERVAL)
    lan_sync_interval = float(cfg.get("lanSyncIntervalSeconds") or DEFAULT_LAN_SYNC_INTERVAL)
    wan_sync_interval = float(cfg.get("wanSyncIntervalSeconds") or DEFAULT_WAN_SYNC_INTERVAL)
    lan_task_sync_interval = float(cfg.get("lanTaskSyncIntervalSeconds") or DEFAULT_LAN_TASK_SYNC_INTERVAL)
    cloud_task_upload_min = float(
        cfg.get("cloudTaskUploadMinIntervalSeconds") or DEFAULT_CLOUD_TASK_UPLOAD_MIN_INTERVAL
    )
    peer_lan_urls = cfg.get("peerLanUrls")
    if not isinstance(peer_lan_urls, dict):
        peer_lan_urls = {}

    return {
        "enabled": enabled and bool(token) and (bool(relay_url) or bool(peer_lan_urls)),
        "nodeId": node_id,
        "relayUrl": relay_url,
        "token": token,
        "lanPort": lan_port,
        "lanTimeoutSeconds": max(0.3, min(lan_timeout, 10.0)),
        "cloudTimeoutSeconds": max(1.0, min(cloud_timeout, 30.0)),
        "pollIntervalSeconds": max(1.0, min(poll_interval, 60.0)),
        "lanSyncIntervalSeconds": max(30.0, min(lan_sync_interval, 600.0)),
        "wanSyncIntervalSeconds": max(5.0, min(wan_sync_interval, 120.0)),
        "lanTaskSyncIntervalSeconds": max(5.0, min(lan_task_sync_interval, 120.0)),
        "cloudTaskUploadMinIntervalSeconds": max(10.0, min(cloud_task_upload_min, 300.0)),
        "peerLanUrls": peer_lan_urls,
        "configPath": path,
    }


def _default_node_id() -> str:
    sys_name = platform.system().lower()
    if sys_name == "darwin":
        return "mac"
    if sys_name == "windows":
        return "win"
    return (socket.gethostname() or "node").split(".")[0].lower()


def get_local_lan_ips() -> list[str]:
    ips: list[str] = []
    seen: set[str] = set()

    def _add(ip: str) -> None:
        s = (ip or "").strip()
        if not s or s in seen:
            return
        if (
            s.startswith("127.")
            or s.startswith("169.254.")
            or s.startswith("198.18.")
            or s.startswith("198.19.")
            or s == "0.0.0.0"
        ):
            return
        if ":" in s:
            return
        seen.add(s)
        ips.append(s)

    # 1. Preferred outbound local IP via UDP socket (no packets actually sent)
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(0.5)
        try:
            sock.connect(("8.8.8.8", 80))
            _add(sock.getsockname()[0])
        finally:
            sock.close()
    except Exception:
        pass

    # 2. All IPv4 addresses bound to hostname
    try:
        host = socket.gethostname()
        for info in socket.getaddrinfo(host, None, socket.AF_INET):
            _add(str(info[4][0]))
    except Exception:
        pass

    return ips


def get_local_lan_urls(lan_port: int) -> list[str]:
    return [f"http://{ip}:{lan_port}" for ip in get_local_lan_ips()]


def load_peer_lan_cache() -> dict[str, Any]:
    path = get_peer_cache_path()
    if not os.path.isfile(path):
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def save_peer_lan_cache(cache: dict[str, Any]) -> None:
    path = get_peer_cache_path()
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(cache, f, ensure_ascii=False, indent=2)
        os.replace(tmp, path)
    except Exception:
        pass


def update_peer_lan_cache_from_nodes(nodes: list[dict[str, Any]], self_node_id: str) -> None:
    cache = load_peer_lan_cache()
    changed = False
    for n in nodes:
        nid = str(n.get("nodeId") or "").strip()
        if not nid or nid == self_node_id:
            continue
        meta = n.get("meta")
        if not isinstance(meta, dict):
            continue
        lan_urls = meta.get("lanUrls")
        if not isinstance(lan_urls, list):
            continue
        cleaned = [str(u).strip().rstrip("/") for u in lan_urls if str(u).strip()]
        entry = cache.get(nid) if isinstance(cache.get(nid), dict) else {}
        if entry.get("urls") != cleaned:
            entry["urls"] = cleaned
            entry["updatedAt"] = time.time()
            cache[nid] = entry
            changed = True
    if changed:
        save_peer_lan_cache(cache)


def _record_preferred_lan_url(target_node: str, url: str) -> None:
    cache = load_peer_lan_cache()
    entry = cache.get(target_node) if isinstance(cache.get(target_node), dict) else {}
    if entry.get("preferred") != url:
        entry["preferred"] = url
        entry["lastSuccessAt"] = time.time()
        cache[target_node] = entry
        save_peer_lan_cache(cache)


def _get_candidate_lan_urls(target_node: str, cfg: dict[str, Any]) -> list[str]:
    urls: list[str] = []
    seen: set[str] = set()

    def _add(u: str) -> None:
        s = (u or "").strip().rstrip("/")
        if s and s not in seen:
            seen.add(s)
            urls.append(s)

    cache = load_peer_lan_cache()
    entry = cache.get(target_node) if isinstance(cache.get(target_node), dict) else {}
    if entry.get("preferred"):
        _add(str(entry["preferred"]))

    static_map = cfg.get("peerLanUrls") or {}
    static_val = static_map.get(target_node)
    if isinstance(static_val, str):
        _add(static_val)
    elif isinstance(static_val, list):
        for u in static_val:
            _add(str(u))

    for u in entry.get("urls") or []:
        _add(str(u))

    return urls


def _http_json(
    url: str,
    *,
    method: str = "GET",
    token: str = "",
    payload: dict[str, Any] | None = None,
    timeout: float = 5.0,
) -> tuple[bool, int, Any, str]:
    headers = {
        "Accept": "application/json",
        "User-Agent": "task-message-bus/2.0",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"

    data_bytes: bytes | None = None
    if payload is not None:
        data_bytes = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json; charset=utf-8"

    req = urllib.request.Request(url, data=data_bytes, headers=headers, method=method)
    ctx = ssl.create_default_context() if url.lower().startswith("https://") else None
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            try:
                parsed = json.loads(raw) if raw else {}
            except Exception:
                parsed = {"raw": raw}
            return True, int(resp.status), parsed, ""
    except urllib.error.HTTPError as e:
        raw = ""
        try:
            raw = e.read().decode("utf-8", errors="replace")
        except Exception:
            pass
        return False, int(e.code), raw, f"HTTP {e.code}: {raw[:200]}"
    except Exception as exc:
        return False, 0, None, f"{type(exc).__name__}: {exc}"


def send_via_lan(
    target_node: str,
    payload: dict[str, Any],
    cfg: dict[str, Any],
) -> dict[str, Any]:
    candidates = _get_candidate_lan_urls(target_node, cfg)
    if not candidates:
        return {"ok": False, "transport": "lan", "reason": "no_lan_candidates"}

    errors: list[str] = []
    for base_url in candidates:
        ok, status, data, err = _http_json(
            f"{base_url}/local/receive",
            method="POST",
            token=cfg["token"],
            payload=payload,
            timeout=cfg["lanTimeoutSeconds"],
        )
        if ok and isinstance(data, dict) and data.get("ok"):
            _record_preferred_lan_url(target_node, base_url)
            return {
                "ok": True,
                "transport": "lan",
                "url": base_url,
                "response": data,
            }
        errors.append(f"{base_url} -> {err or f'status={status}'}")

    return {
        "ok": False,
        "transport": "lan",
        "reason": "; ".join(errors[:3]),
    }


def send_via_cloud(
    payload: dict[str, Any],
    cfg: dict[str, Any],
) -> dict[str, Any]:
    relay_url = cfg.get("relayUrl") or ""
    if not relay_url:
        return {"ok": False, "transport": "cloudflare", "reason": "relayUrl_not_configured"}

    ok, status, data, err = _http_json(
        f"{relay_url}/api/messages/send",
        method="POST",
        token=cfg["token"],
        payload=payload,
        timeout=cfg["cloudTimeoutSeconds"],
    )
    if ok and isinstance(data, dict) and data.get("ok"):
        return {
            "ok": True,
            "transport": "cloudflare",
            "response": data,
        }
    return {
        "ok": False,
        "transport": "cloudflare",
        "status": status,
        "reason": err or "cloud_send_failed",
    }


def deliver_remote_message(
    payload: dict[str, Any],
    cfg: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Send message to a remote node: try LAN direct first, fallback to Cloudflare."""
    cfg = cfg or load_relay_config()
    if not cfg.get("enabled"):
        return {"ok": False, "transport": "disabled", "reason": "relay_not_enabled"}

    target_node = str(payload.get("targetNode") or "").strip()
    lan_fallback_reason = ""

    # 1. Prefer direct LAN when targeting a specific node
    if target_node and target_node != "*":
        lan_res = send_via_lan(target_node, payload, cfg)
        if lan_res.get("ok"):
            return lan_res
        lan_fallback_reason = str(lan_res.get("reason") or "lan_unreachable")

    # 2. Automatic fallback to Cloudflare Workers relay
    cloud_res = send_via_cloud(payload, cfg)
    if lan_fallback_reason:
        cloud_res["lanFallbackReason"] = lan_fallback_reason
    return cloud_res


def heartbeat_cloud(cfg: dict[str, Any]) -> dict[str, Any]:
    relay_url = cfg.get("relayUrl") or ""
    if not relay_url:
        return {"ok": False, "reason": "relayUrl_not_configured"}
    lan_urls = get_local_lan_urls(int(cfg.get("lanPort") or DEFAULT_LAN_PORT))
    payload = {
        "nodeId": cfg["nodeId"],
        "platform": platform.system().lower(),
        "hostname": socket.gethostname(),
        "meta": {
            "lanPort": int(cfg.get("lanPort") or DEFAULT_LAN_PORT),
            "lanUrls": lan_urls,
        },
    }
    ok, status, data, err = _http_json(
        f"{relay_url}/api/nodes/heartbeat",
        method="POST",
        token=cfg["token"],
        payload=payload,
        timeout=cfg["cloudTimeoutSeconds"],
    )
    return data if ok and isinstance(data, dict) else {"ok": False, "status": status, "error": err}


def fetch_nodes_cloud(cfg: dict[str, Any]) -> list[dict[str, Any]]:
    relay_url = cfg.get("relayUrl") or ""
    if not relay_url:
        return []
    ok, _, data, _ = _http_json(
        f"{relay_url}/api/nodes",
        method="GET",
        token=cfg["token"],
        timeout=cfg["cloudTimeoutSeconds"],
    )
    if ok and isinstance(data, dict) and isinstance(data.get("nodes"), list):
        update_peer_lan_cache_from_nodes(data["nodes"], cfg["nodeId"])
        return data["nodes"]
    return []


def sync_tasks_cloud(local_tasks: list[dict[str, Any]], cfg: dict[str, Any]) -> dict[str, Any]:
    relay_url = cfg.get("relayUrl") or ""
    if not relay_url:
        return {"ok": False, "peerTasks": []}
    payload = {
        "nodeId": cfg["nodeId"],
        "platform": platform.system().lower(),
        "hostname": socket.gethostname(),
        "tasks": local_tasks,
    }
    ok, status, data, err = _http_json(
        f"{relay_url}/api/tasks/sync",
        method="POST",
        token=cfg["token"],
        payload=payload,
        timeout=cfg["cloudTimeoutSeconds"],
    )
    if ok and isinstance(data, dict) and data.get("ok"):
        return data
    return {"ok": False, "status": status, "error": err, "peerTasks": []}


def pull_messages_cloud(cfg: dict[str, Any], limit: int = 50) -> list[dict[str, Any]]:
    relay_url = cfg.get("relayUrl") or ""
    if not relay_url:
        return []
    q = urllib.parse.urlencode({"node": cfg["nodeId"], "limit": str(limit)})
    ok, _, data, _ = _http_json(
        f"{relay_url}/api/messages/pull?{q}",
        method="GET",
        token=cfg["token"],
        timeout=cfg["cloudTimeoutSeconds"],
    )
    if ok and isinstance(data, dict) and isinstance(data.get("messages"), list):
        return data["messages"]
    return []


def ack_messages_cloud(acks: list[dict[str, Any]], cfg: dict[str, Any]) -> dict[str, Any]:
    relay_url = cfg.get("relayUrl") or ""
    if not relay_url or not acks:
        return {"ok": False, "acked": 0}
    ok, status, data, err = _http_json(
        f"{relay_url}/api/messages/ack",
        method="POST",
        token=cfg["token"],
        payload={"nodeId": cfg["nodeId"], "acks": acks},
        timeout=cfg["cloudTimeoutSeconds"],
    )
    if ok and isinstance(data, dict):
        return data
    return {"ok": False, "status": status, "error": err}


def sync_all_cloud(
    cfg: dict[str, Any],
    *,
    tasks: list[dict[str, Any]] | None = None,
    last_tasks_version: int = 0,
    skip_peer_tasks: bool = False,
    pull_limit: int = 50,
) -> dict[str, Any]:
    """Combined 4-in-1 sync endpoint: heartbeat + nodes + changed tasks + pull messages."""
    relay_url = cfg.get("relayUrl") or ""
    if not relay_url:
        return {"ok": False, "reason": "relayUrl_not_configured"}

    lan_port = int(cfg.get("lanPort") or DEFAULT_LAN_PORT)
    payload: dict[str, Any] = {
        "nodeId": cfg["nodeId"],
        "platform": platform.system().lower(),
        "hostname": socket.gethostname(),
        "meta": {
            "lanPort": lan_port,
            "lanUrls": get_local_lan_urls(lan_port),
        },
        "lastTasksVersion": int(last_tasks_version or 0),
        "skipPeerTasks": bool(skip_peer_tasks),
        "pullLimit": int(pull_limit or 50),
    }
    if tasks is not None:
        payload["tasks"] = tasks

    ok, status, data, err = _http_json(
        f"{relay_url}/api/sync",
        method="POST",
        token=cfg["token"],
        payload=payload,
        timeout=cfg["cloudTimeoutSeconds"],
    )
    if ok and isinstance(data, dict) and data.get("ok"):
        nodes = data.get("nodes")
        if isinstance(nodes, list):
            update_peer_lan_cache_from_nodes(nodes, cfg["nodeId"])
        return data
    return {"ok": False, "status": status, "error": err}


def fetch_peer_tasks_lan(cfg: dict[str, Any], timeout: float = 1.5) -> tuple[bool, list[dict[str, Any]]]:
    """Pull task lists directly from reachable LAN peers (0 Cloudflare reads/writes).
    Returns (any_peer_reachable, aggregated_peer_tasks).
    """
    cache = load_peer_lan_cache()
    peers: set[str] = set(cache.keys())
    static_map = cfg.get("peerLanUrls") or {}
    if isinstance(static_map, dict):
        peers.update(str(k) for k in static_map.keys())
    self_node = str(cfg.get("nodeId") or "")
    peers.discard(self_node)

    any_reachable = False
    collected: list[dict[str, Any]] = []
    for peer in peers:
        for base_url in _get_candidate_lan_urls(peer, cfg):
            ok, _, data, _ = _http_json(
                f"{base_url}/local/tasks",
                method="GET",
                token=cfg["token"],
                timeout=timeout,
            )
            if ok and isinstance(data, dict) and data.get("ok"):
                _record_preferred_lan_url(peer, base_url)
                any_reachable = True
                peer_node_id = str(data.get("nodeId") or peer).strip()
                raw_tasks = data.get("tasks") or []
                if isinstance(raw_tasks, list):
                    for t in raw_tasks:
                        if isinstance(t, dict):
                            item = dict(t)
                            item["nodeId"] = peer_node_id
                            collected.append(item)
                break
    return any_reachable, collected


def probe_any_peer_lan(cfg: dict[str, Any], timeout: float = 0.8) -> bool:
    """Return True if at least one known peer node responds on its LAN health endpoint."""
    cache = load_peer_lan_cache()
    peers: set[str] = set(cache.keys())
    static_map = cfg.get("peerLanUrls") or {}
    if isinstance(static_map, dict):
        peers.update(str(k) for k in static_map.keys())
    peers.discard(cfg.get("nodeId", ""))

    for peer in peers:
        for base_url in _get_candidate_lan_urls(peer, cfg):
            ok, _, data, _ = _http_json(
                f"{base_url}/local/health",
                method="GET",
                timeout=timeout,
            )
            if ok and isinstance(data, dict) and data.get("ok"):
                _record_preferred_lan_url(peer, base_url)
                return True
    return False


def create_remote_task_via_lan(
    target_node: str,
    payload: dict[str, Any],
    cfg: dict[str, Any],
    *,
    timeout: float = 12.0,
) -> dict[str, Any]:
    """Create a conversation on a remote node over direct LAN HTTP.
    Probes /local/health with short lanTimeoutSeconds first so WAN callers fail over quickly.
    """
    candidates = _get_candidate_lan_urls(target_node, cfg)
    if not candidates:
        return {"ok": False, "transport": "lan", "reason": "no_lan_candidates"}

    probe_timeout = float(cfg.get("lanTimeoutSeconds") or DEFAULT_LAN_TIMEOUT)
    req_timeout = max(5.0, float(timeout or 12.0))
    errors: list[str] = []

    for base_url in candidates:
        ok_h, _, health_data, err_h = _http_json(
            f"{base_url}/local/health",
            method="GET",
            timeout=probe_timeout,
        )
        if not (ok_h and isinstance(health_data, dict) and health_data.get("ok")):
            errors.append(f"{base_url}/local/health -> {err_h or 'unhealthy'}")
            continue

        _record_preferred_lan_url(target_node, base_url)
        ok, status, data, err = _http_json(
            f"{base_url}/local/create-task",
            method="POST",
            token=cfg["token"],
            payload=payload,
            timeout=req_timeout,
        )
        if ok and isinstance(data, dict) and data.get("ok"):
            return {
                "ok": True,
                "transport": "lan",
                "url": base_url,
                "response": data,
            }
        # Peer was reachable over LAN and explicitly returned an application/HTTP error:
        # do not fallback to cloud to avoid duplicate conversation creation.
        if status >= 400 and status != 404:
            detail = ""
            if isinstance(data, dict):
                detail = str(data.get("error") or data)
            elif isinstance(data, str) and data:
                detail = data[:300]
            return {
                "ok": False,
                "transport": "lan",
                "remoteError": True,
                "status": status,
                "url": base_url,
                "reason": detail or err or f"HTTP {status}",
            }
        errors.append(f"{base_url}/local/create-task -> {err or f'status={status}'}")

    return {
        "ok": False,
        "transport": "lan",
        "reason": "; ".join(errors[:3]),
    }


def submit_command_cloud(
    target_node: str,
    action: str,
    payload: dict[str, Any],
    cfg: dict[str, Any],
    *,
    cmd_uuid: str = "",
    ttl_seconds: int = 300,
) -> dict[str, Any]:
    relay_url = cfg.get("relayUrl") or ""
    if not relay_url:
        return {"ok": False, "transport": "cloudflare", "reason": "relayUrl_not_configured"}
    req_body: dict[str, Any] = {
        "fromNode": cfg["nodeId"],
        "targetNode": target_node,
        "action": action,
        "payload": payload,
        "ttlSeconds": int(ttl_seconds),
    }
    if cmd_uuid:
        req_body["cmdUuid"] = cmd_uuid
    ok, status, data, err = _http_json(
        f"{relay_url}/api/commands/create",
        method="POST",
        token=cfg["token"],
        payload=req_body,
        timeout=cfg["cloudTimeoutSeconds"],
    )
    if ok and isinstance(data, dict) and data.get("ok"):
        return {"ok": True, "transport": "cloudflare", "response": data}
    return {"ok": False, "transport": "cloudflare", "status": status, "reason": err or "cloud_command_create_failed"}


def get_command_status_cloud(cmd_uuid: str, cfg: dict[str, Any]) -> dict[str, Any]:
    relay_url = cfg.get("relayUrl") or ""
    if not relay_url:
        return {"ok": False, "reason": "relayUrl_not_configured"}
    q = urllib.parse.urlencode({"cmdUuid": cmd_uuid})
    ok, status, data, err = _http_json(
        f"{relay_url}/api/commands/status?{q}",
        method="GET",
        token=cfg["token"],
        timeout=cfg["cloudTimeoutSeconds"],
    )
    if ok and isinstance(data, dict) and data.get("ok"):
        return data
    return {"ok": False, "status": status, "reason": err or "cloud_command_status_failed"}


def report_command_result_cloud(
    cmd_uuid: str,
    *,
    ok: bool,
    result: Any = None,
    error: str = "",
    cfg: dict[str, Any] | None = None,
) -> dict[str, Any]:
    cfg = cfg or load_relay_config()
    relay_url = cfg.get("relayUrl") or ""
    if not relay_url:
        return {"ok": False, "reason": "relayUrl_not_configured"}
    req_body = {
        "nodeId": cfg["nodeId"],
        "cmdUuid": cmd_uuid,
        "ok": bool(ok),
        "result": result,
        "error": error,
    }
    http_ok, status, data, err = _http_json(
        f"{relay_url}/api/commands/result",
        method="POST",
        token=cfg["token"],
        payload=req_body,
        timeout=cfg["cloudTimeoutSeconds"],
    )
    if http_ok and isinstance(data, dict):
        return data
    return {"ok": False, "status": status, "reason": err or "cloud_command_result_failed"}


def create_remote_task_via_cloud(
    target_node: str,
    payload: dict[str, Any],
    cfg: dict[str, Any],
    *,
    wait_timeout: float = 20.0,
    poll_interval: float = 1.5,
) -> dict[str, Any]:
    sub = submit_command_cloud(target_node, "create_task", payload, cfg)
    if not sub.get("ok"):
        return sub
    cmd_uuid = str((sub.get("response") or {}).get("cmdUuid") or "").strip()
    if not cmd_uuid:
        return {"ok": False, "transport": "cloudflare", "reason": "missing_cmd_uuid"}

    deadline = time.time() + max(0.0, float(wait_timeout or 0.0))
    while True:
        st = get_command_status_cloud(cmd_uuid, cfg)
        if st.get("ok"):
            status_val = str(st.get("status") or "")
            if status_val == "done":
                return {
                    "ok": True,
                    "transport": "cloudflare",
                    "cmdUuid": cmd_uuid,
                    "response": st.get("result") if isinstance(st.get("result"), dict) else {"result": st.get("result")},
                }
            if status_val == "error":
                return {
                    "ok": False,
                    "transport": "cloudflare",
                    "cmdUuid": cmd_uuid,
                    "reason": str(st.get("error") or "remote_create_task_failed"),
                    "response": st.get("result"),
                }
        remaining = deadline - time.time()
        if remaining <= 0:
            break
        time.sleep(min(max(0.3, float(poll_interval)), remaining))

    return {
        "ok": True,
        "pending": True,
        "transport": "cloudflare",
        "cmdUuid": cmd_uuid,
        "reason": "waiting_peer_sync",
    }


def create_remote_task(
    target_node: str,
    payload: dict[str, Any],
    cfg: dict[str, Any] | None = None,
    *,
    wait_timeout: float = 20.0,
) -> dict[str, Any]:
    """Create a conversation on a remote node: try LAN direct first, fallback to Cloudflare Workers."""
    cfg = cfg or load_relay_config()
    if not cfg.get("enabled"):
        return {"ok": False, "transport": "disabled", "reason": "relay_not_enabled"}

    lan_res = create_remote_task_via_lan(target_node, payload, cfg)
    if lan_res.get("ok") or lan_res.get("remoteError"):
        return lan_res

    cloud_res = create_remote_task_via_cloud(target_node, payload, cfg, wait_timeout=wait_timeout)
    if lan_res.get("reason"):
        cloud_res["lanFallbackReason"] = str(lan_res["reason"])
    return cloud_res
