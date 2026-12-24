---
name: task-message-bus
description: Use when sending proactive messages between independent Antigravity tasks/conversations, registering task aliases or channels, listing known sessions, or auditing cross-task delivery and CLI wake-up status.
---

# Task Message Bus

`task-message-bus` 通过 Antigravity 生命周期钩子（`SessionStart` / `PreInvocation` / `PostInvocation` / `Stop`）、共享 SQLite WAL 消息总线以及跨机双通道守护进程（`relay_daemon.py`），实现**本机与跨机（Windows `win` ↔ Mac `mac`）**完全独立任务之间的主动消息投递与唤醒。

## 工作机制

1. **自动登记与跨机同步**：所有启用本插件的独立任务在生命周期钩子触发时，会自动将自身 `conversationId`、`nodeId`、来源（`app` / `cli` / `ide`）、运行状态（`running` / `idle`）、工作目录与最近输入登记到共享总线（`~/.gemini/antigravity/task_bus/bus.sqlite3`）。开启 `relay.json` 后，`relay_daemon.py` 会定期同步各节点的任务列表与最新局域网 IP。
2. **双通道跨机路由（LAN 优先 + Cloudflare 自动回退）**：
   - 发往远端节点（如 `mac:<alias或id>`、`win:<alias或id>`，或直接填已同步的远端任务 `conversationId` / 唯一 `alias`）时，优先以短超时（~1.2s）直连对端局域网 HTTP 端口（默认 `18765`，Bearer Token 鉴权），实现毫秒级直达；
   - 不在同一局域网或对端局域网不可达时，自动无缝回退至私有 Cloudflare Workers + Durable Object 中继（`https://task-bus-relay.<your-subdomain>.workers.dev`），待对端上线后自动拉取并按 `msg_uuid` 幂等去重。
3. **运行中任务实时主动投递**：
   - `SessionStart` / `PreInvocation`：模型调用前自动拉取未读消息并通过 `injectSteps` 注入上下文。
   - `PostInvocation`：工具执行完毕后自动拉取未读消息，并以 `terminationBehavior: "force_continue"` 确保立即处理。
   - `Stop`：任务准备结束时若恰好收到新消息，钩子返回 `decision: "continue"` 拦截停止并把消息作为指令注入。
4. **空闲目标主动唤醒策略**：
   - **目标为 CLI（`agy`）独立会话且空闲**：发件方（或对端 `relay_daemon.py`）会自动后台拉起 `agy --conversation <target_id> -p ...` 主动唤醒目标会话（内置 10 秒唤醒冷却防抖）。
   - **目标为 Antigravity App 桌面会话且空闲**：自动写入 `~/.gemini/antigravity/task_bus/app_wake_queue/` 唤醒队列；由桌面端前端桥接自动切入目标会话、提交简短唤醒语并自动切回原会话，不修改目标任务的任何模型、推理强度或审核设置（macOS 端在前端桥接未消费时额外补发原生系统通知）。
   - **补发唤醒**：若本机目标已有未读消息但未唤醒，可直接调用 `wake_task` 工具（无需重复发消息正文）。

## MCP 工具（推荐优先使用）

- `list_tasks`：查看本机及远端已知独立任务（`nodeId`、`isRemote`、`conversationId`、`alias`、`source`、`status`、`subscriptions`、`lastUserInput`），支持按 `node`（如 `mac` / `win`）、`source`、`onlyRunning` 筛选。
- `register_task`：为当前任务设置唯一别名（`alias`）或增删订阅频道（`subscriptions` / `addSubscriptions` / `removeSubscriptions`）。
- `send_task_message`：投递本机或跨机消息。
  - `targetType: "task"`：点对点投递，**节点标签只写一处、严禁在 `target` 和 `targetNode` 重复填写**——推荐直接填 `target: "<nodeId>:<alias或id>"`（如 `mac:mac-coord`、`win:win-coord`）且**不传 `targetNode`**；或传不带前缀的 `target: "<alias或id>"` 配合 `targetNode: "mac" | "win"`。
  - `autoWake`：默认 `true`（自动唤醒空闲 App / CLI 目标）；除非用户明确要求静默入队，否则保持默认开启。
  - **模型与推理强度核对**：点对点发送或调用 `wake_task` 时，插件会自动比对发件任务与目标任务的 `modelName`（含模型与推理强度）；若不一致会在返回体中附带 `modelMismatch` 告警，收到后必须向用户报告。
  - `targetType: "channel"`：向订阅了 `target` 频道的所有节点独立任务组播。
  - `targetType: "broadcast"`：向全部节点其他活跃任务广播。
  - `priority`: `"normal"` 或 `"urgent"`（置顶优先投递）。
- `create_task`：基于 Antigravity 原生 `product.v1.ConversationService/CreateConversation` 接口在本机或远端节点（`targetNode: "mac" | "win"`）创建新的独立 Antigravity App 会话（可选 `title`、`prompt`、`model`、`projectId`、`environmentId`、`tags`、`alias`、`subscriptions`），自动写入目标总线并即时同步到发件端本地缓存（跨机 LAN 优先，不在局域网自动回退 Cloudflare Workers 命令中继）。
- `check_messages`：手动立即拉取当前任务的未读消息（日常无需调用，钩子会自动注入）。
- `get_message_history`：查看近期收发记录、跨机传输通道（`lan` / `cloudflare`）、投递状态及唤醒结果。

## 命令行调试入口（可选）

```bash
python3 ~/.gemini/config/plugins/task-message-bus/scripts/bus_cli.py list --node mac
python3 ~/.gemini/config/plugins/task-message-bus/scripts/bus_cli.py register --id <cid> --alias win-coord --subscribe deploy
python3 ~/.gemini/config/plugins/task-message-bus/scripts/bus_cli.py send --from <cid_a> --to mac:mac-coord --subject "联调" --body "接口已就绪"
python3 ~/.gemini/config/plugins/task-message-bus/scripts/bus_cli.py create --node mac --title "远程构建" --prompt "请拉取最新代码并跑单测" --alias mac-builder
python3 ~/.gemini/config/plugins/task-message-bus/scripts/bus_cli.py history --limit 10
python3 ~/.gemini/config/plugins/task-message-bus/scripts/relay_daemon.py --once
```
