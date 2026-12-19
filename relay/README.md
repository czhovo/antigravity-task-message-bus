# Task Bus Relay (Cloudflare Workers + SQLite Durable Object)

为 `antigravity-task-message-bus` 提供跨机发现、任务表同步与跨网消息中继的私有服务端，采用 **Workers + SQLite-backed Durable Object**，免费额度下即可长期 **\$0 / 月** 运行。

## 部署步骤

### 1. 安装依赖并部署到 Cloudflare Workers

```bash
cd relay
npm install
npx wrangler login
npx wrangler deploy
```

部署成功后会输出你的 Worker 地址，例如：
`https://task-bus-relay.<your-subdomain>.workers.dev`

### 2. 配置私有鉴权密钥（`RELAY_TOKEN`）

生成一个 256-bit 随机密钥并写入 Worker Secret：

```bash
# macOS / Linux
openssl rand -hex 32

# Windows PowerShell
-join ((1..32 | ForEach-Object { '{0:x2}' -f (Get-Random -Maximum 256) }))
```

上传 Secret：

```bash
npx wrangler secret put RELAY_TOKEN
```

### 3. 在各台机器上配置 `relay.json`

复制 `relay.example.json` 到每台机器的 `~/.gemini/antigravity/task_bus/relay.json`（macOS/Linux 建议 `chmod 600`）：
- 填入相同的 `relayUrl` 与 `token`；
- 为每台机器设置不同的 `nodeId`（例如 Windows 设为 `"win"`，macOS 设为 `"mac"`）。

### 4. 启动守护进程

```bash
# 手动测试单次同步
python3 ~/.gemini/config/plugins/task-message-bus/scripts/relay_daemon.py --once

# 常驻运行（建议配合 Windows Startup VBS 或 macOS LaunchAgent 开机自启）
python3 ~/.gemini/config/plugins/task-message-bus/scripts/relay_daemon.py
```

## 低用量设计（v2.3）

- **4 合 1 `POST /api/sync`**：单次请求完成节点心跳、局域网 IP 交换、增量任务同步、待拉取消息与待执行远程命令（`commands`）下发。
- **跨网命令转发（v2.2 新增）**：新增 `relay_commands` 表与 `POST /api/commands/create`、`GET /api/commands/status`、`POST /api/commands/result` 路由，支持跨网回退执行远程 `create_task` 等控制指令并同步等待结果。
- **同局域网任务直拉（v2.3 新增，0 云端任务写入）**：检测到对端 `:18765` 可达时，直接通过 `GET /local/tasks` 每 `15s` 拉取对端任务表，并向 Cloudflare 传 `skipPeerTasks: true` 且不上传任务列表；Cloudflare 仅每 `120s` 做一次轻量保活。
- **逐条 Diff 增量上传 + DO 侧 `WHERE` 跳写（v2.3 新增）**：跨网模式下按 `conversationId` 计算字段级签名，仅上传真正发生变更的 1~2 条任务（带 `30s` 上传防抖）；DO 侧 `ON CONFLICT DO UPDATE ... WHERE ...` 与节点 10 分钟写节流确保未变更字段零 SQLite 行写，双机 24 小时局域网开机每天仅约 **~300 行 `rows_written`**（占 Cloudflare Free 10 万行日限额的 **0.3%**）。
