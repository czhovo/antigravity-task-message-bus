# Antigravity Task Message Bus (v2.2)

基于 **Antigravity 生命周期钩子（`hooks.json`）**、**零外部依赖本地 MCP Server** 以及 **局域网直连优先 + Cloudflare Workers 自动回退** 的单机与跨机（Windows ↔ macOS / Linux）主动消息总线插件。

让完全独立的 Antigravity 会话（跨窗口、跨工作区、跨 Antigravity App 与 `agy` CLI、甚至跨多台计算机）无需依赖浏览器 Remote Control 网页，即可像团队成员一样主动发消息、订阅频道、全员广播，并在目标任务空闲时自动唤醒。

---

## 跨机架构（LAN 优先 + Cloudflare 自动回退）

```mermaid
flowchart LR
    subgraph NODE_A["节点 A (例: nodeId = win)"]
        A_AGY["Antigravity App / CLI<br/>Hooks + MCP Server"]
        A_DB[("bus.sqlite3<br/>app_wake_queue/")]
        A_DAEMON["relay_daemon.py<br/>LAN HTTP :18765"]
        A_AGY <--> A_DB
        A_DB <--> A_DAEMON
    end

    subgraph NODE_B["节点 B (例: nodeId = mac)"]
        B_AGY["Antigravity App / CLI<br/>Hooks + MCP Server"]
        B_DB[("bus.sqlite3<br/>app_wake_queue/")]
        B_DAEMON["relay_daemon.py<br/>LAN HTTP :18765"]
        B_AGY <--> B_DB
        B_DB <--> B_DAEMON
    end

    subgraph CF["私有 Cloudflare Workers 中继 (relay/)"]
        DO["Durable Object: TaskBusRelay<br/>SQLite 存储 + Bearer 鉴权"]
    end

    A_DAEMON <-->|"1. 同局域网优先直连 (HTTP :18765, ~1.2s 超时)"| B_DAEMON
    A_DAEMON <-->|"2. 跨网自动回退 / 交换局域网 IP & 任务表"| DO
    B_DAEMON <-->|"2. 跨网自动回退 / 交换局域网 IP & 任务表"| DO
```

## 核心特性

- **零轮询自动收信（Lifecycle Hooks）**：
  - `SessionStart` / `PreInvocation`：模型调用前自动拉取未读消息并通过 `injectSteps` 注入上下文。
  - `PostInvocation`：工具调用完成后若有新消息到达，自动注入并返回 `terminationBehavior: "force_continue"`。
  - `Stop`：任务准备结束瞬间若恰好收到新消息，返回 `decision: "continue"` 拦截停止并立即交给模型处理。
- **跨机双通道协作（v2.1 新增）**：
  - **局域网直连优先**：两端守护进程通过私有中继自动交换最新局域网 IP（自动过滤 `198.18/19.*` 代理 TUN 虚拟网段），同一局域网下以短超时（~1.2s）直连对端 `18765` 端口，毫秒级送达。
  - **Cloudflare 自动回退**：离开局域网、换 Wi-Fi、开热点或对端离线时，自动无缝回退到私有 Cloudflare Workers + SQLite Durable Object 中继；对端上线后自动拉取并按 `msg_uuid` 严格幂等去重。
  - **极低云端用量（Free 计划稳稳 \$0/月）**：4 合 1 合并接口 `POST /api/sync` + 本地任务列表 SHA-256 脏检查（无变更零写入）+ 节点心跳 5 分钟写节流 + 局域网 60s / 跨网 15s 自适应频率，双机 24 小时开机仅消耗 Cloudflare Free 免费日额度的 ~3%。
- **跨机原生创建会话（v2.2 新增 `create_task`）**：
  - 基于 Antigravity App 原生 `product.v1.ConversationService/CreateConversation` 接口，支持在本机或远程节点（如 `targetNode: "mac"` / `"win"`）直接创建新的独立会话（可选 `title`、`prompt`、`model`、`projectId`、`environmentId`、`tags`、`alias`、`subscriptions`），并自动登记到目标节点总线、即时回写发件端本地缓存。
  - **LAN 短探活直连 + Cloudflare 跨网命令通道**：先以 `1.2s` 短超时探活 `/local/health`，可达则直连 `POST /local/create-task`（已到达但返回业务错误时不再重复回退云端）；不在局域网则秒切 Cloudflare Workers 跨网命令队列（`/api/commands/create` + `/api/sync` 下发 + `/api/commands/result` 回传 + `/api/commands/status` 短轮询）。
  - **权威状态查询与防死端口覆写加固**：自动缓存 `ANTIGRAVITY_LS_ADDRESS` / `ANTIGRAVITY_CSRF_TOKEN` 至 `ls_endpoint.json`（自动将 `localhost:` 规范为 `127.0.0.1:` 并在写入/读取前执行 TCP 探活，防止重启后旧 hook 进程覆写死端口），唤醒前优先查询官方 `GetConversation` 获取权威 `state.runState`，并由 `relay_daemon.py` 每 5 秒兜底巡检未消费消息。
- **零依赖原生 MCP 工具（Python 3.10+ 标准库）**：
  - 提供 `list_tasks`、`register_task`、`send_task_message`、`create_task`、`check_messages`、`get_message_history`、`wake_task` 七个 MCP 工具，支持 `node` 筛选与 `<nodeId>:<alias或id>` 跨机寻址。
- **并发安全存储（SQLite WAL）**：
  - 共享总线存储在 `~/.gemini/antigravity/task_bus/bus.sqlite3`（可通过环境变量 `TASK_BUS_DATA_DIR` 覆盖），支持多进程原子事务与跨版本自动 Schema 迁移。
- **空闲目标主动唤醒**：
  - **CLI（`agy`）独立会话**：自动后台拉起 `agy --conversation <id> -p ...` 唤醒目标会话（含 10 秒冷却防抖）。
  - **Antigravity App 桌面会话**：写入 `~/.gemini/antigravity/task_bus/app_wake_queue/` 原子队列；配合可选的 [App 前端唤醒桥接](./app-wake-bridge/README.md) 可自动切入目标会话提交唤醒并切回原会话，**不修改目标任务的模型、推理强度或审核设置**（macOS 端若前端桥接未消费，额外补发原生系统通知）。

---

## 目录结构

```text
antigravity-task-message-bus/
├── plugin.json                  # Antigravity 插件清单
├── hooks.json                   # SessionStart / PreInvocation / PostInvocation / Stop 钩子
├── mcp_config.json              # MCP Server 配置模板
├── install.ps1                  # Windows 一键安装脚本
├── install.sh                   # macOS / Linux 一键安装脚本
├── rules/
│   └── AGENTS.md                # 全局规则（自动识别 [task-message-bus] 注入消息与跨机路由）
├── skills/
│   └── task-message-bus/
│       └── SKILL.md             # 技能使用说明
├── scripts/
│   ├── bus_core.py              # SQLite WAL 消息总线核心、多节点路由与唤醒调度
│   ├── relay_client.py          # 零依赖 HTTP 客户端（LAN 优先 + Cloudflare 回退 + 4 合 1 同步）
│   ├── relay_daemon.py          # 零依赖双向同步守护进程（LAN :18765 + 自适应云端同步）
│   ├── hook_handler.py          # 生命周期钩子处理器
│   ├── mcp_server.py            # 零依赖 stdio MCP Server
│   └── bus_cli.py               # 命令行调试与脚本调用入口
├── relay/
│   ├── README.md                # Cloudflare Workers 中继部署指南
│   ├── relay.example.json       # 客户端 relay.json 脱敏配置模板
│   ├── wrangler.jsonc           # Wrangler + SQLite Durable Object 配置
│   ├── package.json
│   ├── tsconfig.json
│   └── src/index.ts             # Cloudflare Worker + TaskBusRelay Durable Object 源码
├── app-wake-bridge/
│   └── README.md                # 可选：空闲 Antigravity App 会话主动唤醒桥接说明
└── tests/
    └── test_task_bus.py         # 端到端自动化测试
```

---

## 快速安装

### 1. 安装单机插件（开箱即用）

**Windows (PowerShell)：**
```powershell
git clone https://github.com/czhovo/antigravity-task-message-bus.git
cd antigravity-task-message-bus
powershell -ExecutionPolicy Bypass -File .\install.ps1
```

**macOS / Linux：**
```bash
git clone https://github.com/czhovo/antigravity-task-message-bus.git
cd antigravity-task-message-bus
bash ./install.sh
```

安装脚本会将插件复制到 `~/.gemini/config/plugins/task-message-bus/` 并自动生成匹配当前环境的 `mcp_config.json`。

### 2. 开启跨机协作（可选）

1. 按 [relay/README.md](./relay/README.md) 部署你自己的私有 Cloudflare Worker，并设置高强度随机 `RELAY_TOKEN` Secret。
2. 复制 [relay/relay.example.json](./relay/relay.example.json) 到每台机器的 `~/.gemini/antigravity/task_bus/relay.json`，填入相同的 `relayUrl` 与 `token`，并设置各自的 `nodeId`（如 `"win"` / `"mac"`）。
3. 启动守护进程 `scripts/relay_daemon.py`（Windows 可放 Startup VBS 静默自启，macOS 可配置 `LaunchAgent` 开机自启）。

---

## 运行测试

```bash
python tests/test_task_bus.py
```

测试使用独立临时目录（`TASK_BUS_DATA_DIR`）隔离运行，覆盖：
- `SessionStart` / `PreInvocation` / `PostInvocation` / `Stop` 拦截与放行
- 别名路由、频道组播与防重复投递
- MCP stdio 协议握手与工具调用
- 空闲 CLI 会话主动唤醒与冷却防抖
- 空闲 App 会话唤醒队列与桥接回传

## License

MIT
