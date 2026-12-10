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

## 低用量设计

- **4 合 1 `POST /api/sync`**：单次请求完成节点心跳、局域网 IP 交换、增量任务同步、待拉取消息与待执行远程命令（`commands`）下发。
- **跨网命令转发（v2.2 新增）**：新增 `relay_commands` 表与 `POST /api/commands/create`、`GET /api/commands/status`、`POST /api/commands/result` 路由，支持跨网回退执行远程 `create_task` 等控制指令并同步等待结果。
- **节点写入节流 + 任务哈希脏检查**：无变更时跳过 SQLite 写入，闲置期几乎零写入。
- **自适应同步间隔**：局域网直连可达时默认 `60s` 同步一次 Cloudflare（跨网自动切 `15s`），双机 24 小时开机仅消耗 Cloudflare Free 日额度的 ~3%。
