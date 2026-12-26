"""Zero-dependency stdio MCP Server for task-message-bus plugin."""

from __future__ import annotations

import json
import os
import sys
from typing import Any

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

import bus_core

SERVER_INFO = {
    "name": "task-message-bus",
    "version": "1.0.0",
}

TOOLS: list[dict[str, Any]] = [
    {
        "name": "list_tasks",
        "description": (
            "列出所有已知的独立 Antigravity 任务（由生命周期钩子自动登记），"
            "包含 conversationId、别名 alias、来源（app/cli/ide）、运行状态（running/idle）、工作目录、订阅频道与任务摘要。"
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "onlyRunning": {
                    "type": "boolean",
                    "description": "为 true 时仅返回当前处于 running 状态的任务，默认 false。",
                },
                "source": {
                    "type": "string",
                    "enum": ["app", "cli", "ide", "unknown"],
                    "description": "按任务来源筛选（可选）。",
                },
                "node": {
                    "type": "string",
                    "description": "按节点筛选（例如 win、mac，可选）。",
                },
                "limit": {
                    "type": "integer",
                    "description": "最多返回的任务数量（默认 30，最大 200）。",
                },
            },
        },
    },
    {
        "name": "register_task",
        "description": (
            "为当前或指定独立任务注册易记别名（alias）或管理订阅频道（subscriptions），"
            "方便其他独立任务按别名或频道定向投递消息。"
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "conversationId": {
                    "type": "string",
                    "description": "当前（或目标）任务的完整 Conversation ID。",
                },
                "alias": {
                    "type": "string",
                    "description": "为该任务设置的唯一易记别名（例如 backend、reviewer、worker-a）。",
                },
                "subscriptions": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "覆盖设置该任务订阅的频道列表（可选）。",
                },
                "addSubscriptions": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "增量追加订阅的频道列表（可选）。",
                },
                "removeSubscriptions": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "取消订阅的频道列表（可选）。",
                },
            },
            "required": ["conversationId"],
        },
    },
    {
        "name": "send_task_message",
        "description": (
            "向另一个独立任务（支持 conversationId、前 6+ 位前缀或 alias）、频道或全部活跃任务主动投递消息。"
            "默认开启 autoWake=true（空闲 CLI 或 Antigravity App 目标会自动唤醒）。"
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "fromConversationId": {
                    "type": "string",
                    "description": "发件方当前任务的 Conversation ID。",
                },
                "target": {
                    "type": "string",
                    "description": "目标任务的 conversationId / 别名（点对点时推荐直接写 <node>:<id或别名>，如 mac:mac-coord / win:win-coord，且不再重复填 targetNode）；或频道名（targetType='channel' 时）；broadcast 时留空或填 '*'。",
                },
                "targetNode": {
                    "type": "string",
                    "description": "可选：仅当 target 不带 <node>: 前缀时用于显式指定目标机器节点名（例如 mac、win）；严禁与 target 中的 <node>: 前缀重复填写。",
                },
                "body": {
                    "type": "string",
                    "description": "要投递的消息正文内容。",
                },
                "targetType": {
                    "type": "string",
                    "enum": ["task", "channel", "broadcast"],
                    "description": "投递范围：task（点对点，默认）、channel（频道组播）、broadcast（全员广播）。",
                },
                "subject": {
                    "type": "string",
                    "description": "可选的消息主题摘要。",
                },
                "priority": {
                    "type": "string",
                    "enum": ["normal", "urgent"],
                    "description": "消息模式：normal（默认，普通模式——目标等待外部/后台任务时不发唤醒，待外部任务结束后由钩子自动处理；空闲目标正常唤醒）或 urgent（紧急模式——置顶投递，目标等待外部/后台任务时立即发送插队唤醒消息 Alt+Enter/Steer 立即处理）。",
                },
                "autoWake": {
                    "type": "boolean",
                    "description": "当目标会话（App 或 CLI）空闲时是否自动唤醒（默认 true；除非用户明确要求静默入队，否则请保持开启）。",
                },
                "metadata": {
                    "type": "object",
                    "description": "可选的结构化附加字段。",
                },
            },
            "required": ["fromConversationId", "body"],
        },
    },
    {
        "name": "check_messages",
        "description": (
            "手动立即拉取当前任务的未读消息（通常钩子会自动注入，此工具用于需要显式检查或预览未读队列的场景）。"
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "conversationId": {
                    "type": "string",
                    "description": "当前任务的 Conversation ID。",
                },
                "markDelivered": {
                    "type": "boolean",
                    "description": "拉取后是否标记为已读（默认 true）。",
                },
                "limit": {
                    "type": "integer",
                    "description": "最多拉取条数（默认 20）。",
                },
            },
            "required": ["conversationId"],
        },
    },
    {
        "name": "get_message_history",
        "description": (
            "查询近期收发的消息记录及其投递状态（pending/delivered、经由哪个钩子投递、是否触发了 CLI 主动唤醒）。"
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "conversationId": {
                    "type": "string",
                    "description": "可选：按特定任务筛选相关收发消息；省略时返回全局最近消息。",
                },
                "limit": {
                    "type": "integer",
                    "description": "返回条数上限（默认 20，最大 200）。",
                },
            },
        },
    },
    {
        "name": "wake_task",
        "description": (
            "对已有未读消息的空闲独立任务（CLI 会话或 Antigravity App 桌面会话）补发一次主动唤醒，不修改目标任务的模型、推理强度或审核设置。"
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "target": {
                    "type": "string",
                    "description": "目标任务的 conversationId、前 6+ 位前缀或别名。",
                },
                "fromConversationId": {
                    "type": "string",
                    "description": "发起唤醒的当前任务 Conversation ID（可选）。",
                },
                "subject": {
                    "type": "string",
                    "description": "可选的主题说明。",
                },
                "force": {
                    "type": "boolean",
                    "description": "为 true 时忽略唤醒冷却期（默认 false）。",
                },
            },
            "required": ["target"],
        },
    },
    {
        "name": "create_task",
        "description": (
            "基于 Antigravity 原生 ConversationService/CreateConversation 接口在本机或远程节点（如 mac / win）"
            "创建一个新的独立 Antigravity App 会话（可选附带初始 prompt、标题、模型、标签、总线别名 alias 与频道订阅），"
            "跨机时优先局域网直连，不在同一局域网自动回退 Cloudflare Workers 中继。"
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "targetNode": {
                    "type": "string",
                    "description": "可选：目标节点名（例如 mac、win）；省略或等于本机节点时在本机创建。",
                },
                "title": {
                    "type": "string",
                    "description": "可选：新会话的可见标题。",
                },
                "prompt": {
                    "type": "string",
                    "description": "可选：创建后立即发送的初始用户提示词；省略时创建为空闲空会话。",
                },
                "model": {
                    "type": "string",
                    "description": "可选：模型档位别名（flash_lite / flash / pro）或模型 ID，官方默认 flash。",
                },
                "projectId": {
                    "type": "string",
                    "description": "可选：所属项目 ID（设置 environmentId 时必填）。",
                },
                "environmentId": {
                    "type": "string",
                    "description": "可选：项目内的执行环境 ID。",
                },
                "tags": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "可选：原生会话标签列表。",
                },
                "alias": {
                    "type": "string",
                    "description": "可选：创建成功后自动在目标节点总线注册的唯一易记别名。",
                },
                "subscriptions": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "可选：创建成功后自动订阅的频道列表。",
                },
                "waitTimeoutSeconds": {
                    "type": "number",
                    "description": "可选：经 Cloudflare Workers 跨网回退时等待对端返回结果的超时秒数（默认 20）。",
                },
            },
        },
    },
]


def _execute_tool(name: str, args: dict[str, Any]) -> dict[str, Any]:
    if name == "list_tasks":
        tasks = bus_core.list_tasks(
            only_running=bool(args.get("onlyRunning", False)),
            source=args.get("source"),
            node=args.get("node"),
            limit=int(args.get("limit", 30) or 30),
        )
        return {"localNode": bus_core.get_local_node_id(), "count": len(tasks), "tasks": tasks}

    if name == "register_task":
        conv_id = str(args.get("conversationId") or "").strip()
        task = bus_core.register_task(
            conv_id,
            alias=args.get("alias"),
            subscriptions=args.get("subscriptions"),
            add_subscriptions=args.get("addSubscriptions"),
            remove_subscriptions=args.get("removeSubscriptions"),
        )
        return {"ok": True, "task": task}

    if name == "send_task_message":
        from_id = str(args.get("fromConversationId") or "").strip()
        target_type = str(args.get("targetType") or "task").strip().lower()
        target = str(args.get("target") or ("*" if target_type == "broadcast" else "")).strip()
        body = str(args.get("body") or "")
        return bus_core.send_message(
            from_conversation_id=from_id,
            target=target,
            body=body,
            target_type=target_type,
            subject=str(args.get("subject") or ""),
            priority=str(args.get("priority") or "normal"),
            metadata=args.get("metadata") if isinstance(args.get("metadata"), dict) else None,
            auto_wake=bool(args.get("autoWake", True)),
            target_node=args.get("targetNode"),
        )

    if name == "check_messages":
        conv_id = str(args.get("conversationId") or "").strip()
        msgs = bus_core.pull_pending_messages(
            conv_id,
            via_event="manual_mcp",
            mark_delivered=bool(args.get("markDelivered", True)),
            limit=int(args.get("limit", 20) or 20),
        )
        return {"count": len(msgs), "messages": msgs}

    if name == "get_message_history":
        conv_id = args.get("conversationId")
        if conv_id is not None:
            conv_id = str(conv_id).strip() or None
        hist = bus_core.get_message_history(
            conversation_id=conv_id,
            limit=int(args.get("limit", 20) or 20),
        )
        return {"count": len(hist), "messages": hist}

    if name == "wake_task":
        return bus_core.wake_task(
            target=str(args.get("target") or "").strip(),
            from_conversation_id=str(args.get("fromConversationId") or "manual").strip(),
            subject=str(args.get("subject") or ""),
            force=bool(args.get("force", False)),
        )

    if name == "create_task":
        return bus_core.create_task(
            target_node=args.get("targetNode"),
            title=str(args.get("title") or ""),
            prompt=str(args.get("prompt") or ""),
            model=str(args.get("model") or ""),
            project_id=str(args.get("projectId") or ""),
            environment_id=str(args.get("environmentId") or ""),
            tags=args.get("tags") if isinstance(args.get("tags"), list) else None,
            alias=args.get("alias"),
            subscriptions=args.get("subscriptions") if isinstance(args.get("subscriptions"), list) else None,
            wait_timeout=float(args.get("waitTimeoutSeconds", 20.0) or 20.0),
        )

    raise ValueError(f"Unknown tool: {name}")


def _read_message(stdin_buf) -> tuple[dict[str, Any] | None, str]:
    """Read one JSON-RPC message. Supports both NDJSON lines and Content-Length framing."""
    while True:
        line = stdin_buf.readline()
        if not line:
            return None, "ndjson"
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.startswith(b"{"):
            return json.loads(stripped.decode("utf-8")), "ndjson"
        # Header-framed (Content-Length)
        headers: dict[str, str] = {}
        cur = line
        while cur and cur.strip():
            text = cur.decode("ascii", errors="ignore")
            if ":" in text:
                k, v = text.split(":", 1)
                headers[k.strip().lower()] = v.strip()
            cur = stdin_buf.readline()
        length = int(headers.get("content-length", "0"))
        if length <= 0:
            continue
        payload = stdin_buf.read(length)
        if not payload:
            return None, "framed"
        return json.loads(payload.decode("utf-8")), "framed"


def _write_message(stdout_buf, msg: dict[str, Any], mode: str) -> None:
    encoded = json.dumps(msg, ensure_ascii=False).encode("utf-8")
    if mode == "framed":
        header = f"Content-Length: {len(encoded)}\r\n\r\n".encode("ascii")
        stdout_buf.write(header + encoded)
    else:
        stdout_buf.write(encoded + b"\n")
    stdout_buf.flush()


def handle_request(req: dict[str, Any]) -> dict[str, Any] | None:
    req_id = req.get("id")
    method = req.get("method", "")
    params = req.get("params") or {}

    # Notifications have no id and expect no response
    if req_id is None and method.startswith("notifications/"):
        return None

    if method == "initialize":
        client_ver = params.get("protocolVersion") or "2024-11-05"
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": client_ver,
                "capabilities": {"tools": {}},
                "serverInfo": SERVER_INFO,
            },
        }

    if method == "ping":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}

    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS}}

    if method == "tools/call":
        tool_name = str(params.get("name") or "")
        tool_args = params.get("arguments") or {}
        try:
            data = _execute_tool(tool_name, tool_args if isinstance(tool_args, dict) else {})
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [
                        {
                            "type": "text",
                            "text": json.dumps(data, ensure_ascii=False, indent=2),
                        }
                    ],
                    "isError": False,
                },
            }
        except Exception as exc:
            bus_core.log_error(f"mcp.tools/call.{tool_name}", exc)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [
                        {
                            "type": "text",
                            "text": json.dumps(
                                {"ok": False, "error": f"{type(exc).__name__}: {exc}"},
                                ensure_ascii=False,
                            ),
                        }
                    ],
                    "isError": True,
                },
            }

    if req_id is None:
        return None

    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "error": {"code": -32601, "message": f"Method not found: {method}"},
    }


def main() -> None:
    stdin_buf = sys.stdin.buffer
    stdout_buf = sys.stdout.buffer
    while True:
        try:
            req, mode = _read_message(stdin_buf)
            if req is None:
                break
            resp = handle_request(req)
            if resp is not None:
                _write_message(stdout_buf, resp, mode)
        except Exception as exc:
            bus_core.log_error("mcp_server.loop", exc)
            break


if __name__ == "__main__":
    main()
