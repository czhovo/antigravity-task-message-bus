import { DurableObject } from "cloudflare:workers";

export interface Env {
  TASK_BUS_RELAY: DurableObjectNamespace<TaskBusRelay>;
  RELAY_TOKEN: string;
}

interface SyncTaskItem {
  conversationId: string;
  alias?: string;
  source?: string;
  status?: string;
  cwd?: string;
  modelName?: string;
  lastUserInput?: string;
  subscriptions?: string[];
  lastSeenAt?: number;
  updatedAt?: string;
}

interface SendMessagePayload {
  msgUuid?: string;
  fromNode: string;
  fromConversationId: string;
  fromAlias?: string;
  targetNode: string; // specific nodeId or "*" for all other nodes
  targetType: "task" | "channel" | "broadcast";
  targetValue: string;
  priority?: "normal" | "urgent";
  subject?: string;
  body: string;
  metadata?: Record<string, unknown>;
  autoWake?: boolean;
  createdAt?: number;
  createdAtIso?: string;
  ttlSeconds?: number;
}

const DEFAULT_TTL_SECONDS = 7 * 24 * 3600;
const STALE_TASK_SECONDS = 30 * 24 * 3600;

function timingSafeEqual(a: string, b: string): boolean {
  const enc = new TextEncoder();
  const ab = enc.encode(a);
  const bb = enc.encode(b);
  if (ab.length !== bb.length) {
    // Still run a dummy loop to avoid early-return leaks
    let diff = 1;
    const len = Math.max(ab.length, bb.length);
    for (let i = 0; i < len; i++) {
      diff |= (ab[i % Math.max(1, ab.length)] ?? 0) ^ (bb[i % Math.max(1, bb.length)] ?? 0);
    }
    return diff === 0 && false;
  }
  let diff = 0;
  for (let i = 0; i < ab.length; i++) {
    diff |= ab[i] ^ bb[i];
  }
  return diff === 0;
}

function extractToken(request: Request, url: URL): string {
  const auth = request.headers.get("Authorization") || "";
  if (auth.toLowerCase().startsWith("bearer ")) {
    return auth.slice(7).trim();
  }
  const headerToken = request.headers.get("X-Relay-Token");
  if (headerToken) return headerToken.trim();
  return (url.searchParams.get("token") || "").trim();
}

export class TaskBusRelay extends DurableObject<Env> {
  private tasksVersion = 1;
  private lastNodeWriteMs = new Map<string, number>();

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    ctx.blockConcurrencyWhile(async () => {
      this.ctx.storage.sql.exec(`
        CREATE TABLE IF NOT EXISTS nodes (
          node_id TEXT PRIMARY KEY,
          platform TEXT NOT NULL DEFAULT '',
          hostname TEXT NOT NULL DEFAULT '',
          last_seen_at INTEGER NOT NULL,
          meta TEXT NOT NULL DEFAULT '{}'
        );

        CREATE TABLE IF NOT EXISTS remote_tasks (
          node_id TEXT NOT NULL,
          conversation_id TEXT NOT NULL,
          alias TEXT NOT NULL DEFAULT '',
          source TEXT NOT NULL DEFAULT 'unknown',
          status TEXT NOT NULL DEFAULT 'idle',
          cwd TEXT NOT NULL DEFAULT '',
          model_name TEXT NOT NULL DEFAULT '',
          last_user_input TEXT NOT NULL DEFAULT '',
          subscriptions TEXT NOT NULL DEFAULT '[]',
          last_seen_at REAL NOT NULL DEFAULT 0,
          updated_at TEXT NOT NULL DEFAULT '',
          synced_at INTEGER NOT NULL,
          PRIMARY KEY (node_id, conversation_id)
        );

        CREATE INDEX IF NOT EXISTS idx_remote_tasks_node ON remote_tasks(node_id);
        CREATE INDEX IF NOT EXISTS idx_remote_tasks_last_seen ON remote_tasks(last_seen_at DESC);

        CREATE TABLE IF NOT EXISTS relay_messages (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          msg_uuid TEXT UNIQUE NOT NULL,
          from_node TEXT NOT NULL,
          from_conversation_id TEXT NOT NULL,
          from_alias TEXT NOT NULL DEFAULT '',
          target_node TEXT NOT NULL,
          target_type TEXT NOT NULL,
          target_value TEXT NOT NULL,
          priority TEXT NOT NULL DEFAULT 'normal',
          subject TEXT NOT NULL DEFAULT '',
          body TEXT NOT NULL,
          metadata TEXT NOT NULL DEFAULT '{}',
          auto_wake INTEGER NOT NULL DEFAULT 1,
          created_at REAL NOT NULL,
          created_at_iso TEXT NOT NULL,
          expires_at REAL NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_relay_messages_uuid ON relay_messages(msg_uuid);

        CREATE TABLE IF NOT EXISTS relay_deliveries (
          msg_id INTEGER NOT NULL,
          target_node TEXT NOT NULL,
          status TEXT NOT NULL DEFAULT 'pending',
          pushed_at INTEGER NOT NULL DEFAULT 0,
          acked_at INTEGER NOT NULL DEFAULT 0,
          wake_result TEXT NOT NULL DEFAULT '',
          PRIMARY KEY (msg_id, target_node)
        );

        CREATE INDEX IF NOT EXISTS idx_relay_deliveries_node_status
          ON relay_deliveries(target_node, status);

        CREATE TABLE IF NOT EXISTS relay_commands (
          cmd_uuid TEXT PRIMARY KEY,
          from_node TEXT NOT NULL,
          target_node TEXT NOT NULL,
          action TEXT NOT NULL,
          payload TEXT NOT NULL DEFAULT '{}',
          status TEXT NOT NULL DEFAULT 'pending',
          result TEXT NOT NULL DEFAULT '',
          error TEXT NOT NULL DEFAULT '',
          created_at REAL NOT NULL,
          completed_at REAL NOT NULL DEFAULT 0,
          expires_at REAL NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_relay_commands_target_status
          ON relay_commands(target_node, status);
      `);
    });
  }

  private touchNode(
    nodeId: string,
    platform = "",
    hostname = "",
    meta?: Record<string, unknown>,
    forceWrite = false
  ): void {
    const clean = nodeId.trim();
    if (!clean) return;
    const nowMs = Date.now();
    const existing = this.ctx.storage.sql
      .exec<{ platform: string; hostname: string; meta: string; last_seen_at: number }>(
        "SELECT platform, hostname, meta, last_seen_at FROM nodes WHERE node_id = ?",
        clean
      )
      .toArray()[0];

    const finalPlatform = platform || existing?.platform || "";
    const finalHostname = hostname || existing?.hostname || "";
    const finalMeta = meta ? JSON.stringify(meta) : existing?.meta || "{}";

    // Throttle redundant SQLite writes when metadata is unchanged and written within 10 minutes
    if (
      !forceWrite &&
      existing &&
      existing.platform === finalPlatform &&
      existing.hostname === finalHostname &&
      existing.meta === finalMeta
    ) {
      const lastWritten = this.lastNodeWriteMs.get(clean) ?? existing.last_seen_at;
      if (nowMs - lastWritten < 600_000) {
        return;
      }
    }

    this.ctx.storage.sql.exec(
      `INSERT INTO nodes (node_id, platform, hostname, last_seen_at, meta)
       VALUES (?, ?, ?, ?, ?)
       ON CONFLICT(node_id) DO UPDATE SET
         platform = excluded.platform,
         hostname = excluded.hostname,
         last_seen_at = excluded.last_seen_at,
         meta = excluded.meta`,
      clean,
      finalPlatform,
      finalHostname,
      nowMs,
      finalMeta
    );
    this.lastNodeWriteMs.set(clean, nowMs);
  }

  private getPendingMessagesForNode(nodeId: string, limit = 50): Record<string, unknown>[] {
    const nowSec = Date.now() / 1000;
    const lim = Math.max(1, Math.min(limit, 100));
    const rows = this.ctx.storage.sql
      .exec<{
        id: number;
        msg_uuid: string;
        from_node: string;
        from_conversation_id: string;
        from_alias: string;
        target_node: string;
        target_type: string;
        target_value: string;
        priority: string;
        subject: string;
        body: string;
        metadata: string;
        auto_wake: number;
        created_at: number;
        created_at_iso: string;
      }>(
        `SELECT m.*
         FROM relay_messages m
         JOIN relay_deliveries d ON d.msg_id = m.id
         WHERE d.target_node = ?
           AND d.status = 'pending'
           AND m.expires_at > ?
         ORDER BY CASE WHEN m.priority = 'urgent' THEN 0 ELSE 1 END, m.id ASC
         LIMIT ?`,
        nodeId,
        nowSec,
        lim
      )
      .toArray();

    return rows.map((r) => {
      let parsedMeta: unknown = {};
      try {
        parsedMeta = JSON.parse(r.metadata || "{}");
      } catch {
        parsedMeta = {};
      }
      return {
        relayId: r.id,
        msgUuid: r.msg_uuid,
        fromNode: r.from_node,
        fromConversationId: r.from_conversation_id,
        fromAlias: r.from_alias,
        targetNode: r.target_node,
        targetType: r.target_type,
        targetValue: r.target_value,
        priority: r.priority,
        subject: r.subject,
        body: r.body,
        metadata: parsedMeta,
        autoWake: Boolean(r.auto_wake),
        createdAt: r.created_at,
        createdAtIso: r.created_at_iso,
      };
    });
  }

  private pushPendingToNodeSockets(nodeId: string): number {
    const sockets = this.ctx.getWebSockets(nodeId);
    if (!sockets.length) return 0;
    const pending = this.getPendingMessagesForNode(nodeId, 50);
    if (!pending.length) return 0;

    const nowMs = Date.now();
    const payload = JSON.stringify({
      type: "messages",
      nodeId,
      messages: pending,
    });

    let sentSockets = 0;
    for (const ws of sockets) {
      try {
        ws.send(payload);
        sentSockets++;
      } catch {
        // Ignore broken sockets; hibernation will clean them up
      }
    }

    if (sentSockets > 0) {
      for (const msg of pending) {
        this.ctx.storage.sql.exec(
          "UPDATE relay_deliveries SET pushed_at = ? WHERE msg_id = ? AND target_node = ?",
          nowMs,
          msg.relayId as number,
          nodeId
        );
      }
    }
    return sentSockets;
  }

  private ackMessages(nodeId: string, items: Array<{ msgUuid: string; wakeResult?: unknown }>): number {
    const nowMs = Date.now();
    let count = 0;
    for (const item of items) {
      const uuid = (item.msgUuid || "").trim();
      if (!uuid) continue;
      const msgRow = this.ctx.storage.sql
        .exec<{ id: number }>("SELECT id FROM relay_messages WHERE msg_uuid = ?", uuid)
        .toArray()[0];
      if (!msgRow) continue;
      const wakeJson = item.wakeResult !== undefined ? JSON.stringify(item.wakeResult) : "";
      this.ctx.storage.sql.exec(
        `UPDATE relay_deliveries
         SET status = 'acked', acked_at = ?, wake_result = CASE WHEN ? != '' THEN ? ELSE wake_result END
         WHERE msg_id = ? AND target_node = ?`,
        nowMs,
        wakeJson,
        wakeJson,
        msgRow.id,
        nodeId
      );
      count++;
    }
    return count;
  }

  private getPendingCommandsForNode(nodeId: string, limit = 20): Record<string, unknown>[] {
    const nowSec = Date.now() / 1000;
    const lim = Math.max(1, Math.min(limit, 50));
    const rows = this.ctx.storage.sql
      .exec<{
        cmd_uuid: string;
        from_node: string;
        target_node: string;
        action: string;
        payload: string;
        created_at: number;
      }>(
        `SELECT cmd_uuid, from_node, target_node, action, payload, created_at
         FROM relay_commands
         WHERE target_node = ?
           AND status = 'pending'
           AND expires_at > ?
         ORDER BY created_at ASC
         LIMIT ?`,
        nodeId,
        nowSec,
        lim
      )
      .toArray();

    return rows.map((r) => {
      let parsedPayload: unknown = {};
      try {
        parsedPayload = JSON.parse(r.payload || "{}");
      } catch {
        parsedPayload = {};
      }
      return {
        cmdUuid: r.cmd_uuid,
        fromNode: r.from_node,
        targetNode: r.target_node,
        action: r.action,
        payload: parsedPayload,
        createdAt: r.created_at,
      };
    });
  }

  private cleanupExpired(): void {
    const nowSec = Date.now() / 1000;
    this.ctx.storage.sql.exec(
      "DELETE FROM relay_deliveries WHERE msg_id IN (SELECT id FROM relay_messages WHERE expires_at <= ?)",
      nowSec
    );
    this.ctx.storage.sql.exec("DELETE FROM relay_messages WHERE expires_at <= ?", nowSec);
    this.ctx.storage.sql.exec("DELETE FROM relay_commands WHERE expires_at <= ?", nowSec);
    const staleCutoff = Date.now() - STALE_TASK_SECONDS * 1000;
    this.ctx.storage.sql.exec("DELETE FROM remote_tasks WHERE synced_at < ?", staleCutoff);
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const path = url.pathname;

    // WebSocket endpoint for live push
    if (path === "/ws") {
      const upgrade = request.headers.get("Upgrade") || "";
      if (upgrade.toLowerCase() !== "websocket") {
        return Response.json({ ok: false, error: "Expected WebSocket upgrade" }, { status: 426 });
      }
      const nodeId = (url.searchParams.get("node") || "").trim();
      if (!nodeId) {
        return Response.json({ ok: false, error: "Query param 'node' is required" }, { status: 400 });
      }
      const platform = (url.searchParams.get("platform") || "").trim();
      const hostname = (url.searchParams.get("hostname") || "").trim();
      this.touchNode(nodeId, platform, hostname);

      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      this.ctx.acceptWebSocket(server, [nodeId]);

      // Send hello + any queued messages immediately
      const pending = this.getPendingMessagesForNode(nodeId, 50);
      try {
        server.send(
          JSON.stringify({
            type: "hello",
            nodeId,
            serverTime: new Date().toISOString(),
            pendingCount: pending.length,
          })
        );
        if (pending.length > 0) {
          server.send(JSON.stringify({ type: "messages", nodeId, messages: pending }));
          const nowMs = Date.now();
          for (const m of pending) {
            this.ctx.storage.sql.exec(
              "UPDATE relay_deliveries SET pushed_at = ? WHERE msg_id = ? AND target_node = ?",
              nowMs,
              m.relayId as number,
              nodeId
            );
          }
        }
      } catch {
        // ignore
      }

      return new Response(null, { status: 101, webSocket: client });
    }

    if (path === "/api/sync" && request.method === "POST") {
      const body = (await request.json()) as {
        nodeId?: string;
        platform?: string;
        hostname?: string;
        meta?: Record<string, unknown>;
        tasks?: SyncTaskItem[];
        lastTasksVersion?: number;
        skipPeerTasks?: boolean;
        pullLimit?: number;
      };
      const nodeId = (body.nodeId || "").trim();
      if (!nodeId) {
        return Response.json({ ok: false, error: "nodeId is required" }, { status: 400 });
      }

      this.touchNode(nodeId, body.platform || "", body.hostname || "", body.meta, false);
      const nowMs = Date.now();

      // 1. Only write tasks whose meaningful fields actually changed (WHERE guard avoids redundant rows_written)
      let syncedCount = 0;
      let writtenCount = 0;
      if (Array.isArray(body.tasks) && body.tasks.length > 0) {
        for (const t of body.tasks) {
          const cid = (t.conversationId || "").trim();
          if (!cid) continue;
          const cursor = this.ctx.storage.sql.exec(
            `INSERT INTO remote_tasks (
              node_id, conversation_id, alias, source, status, cwd, model_name,
              last_user_input, subscriptions, last_seen_at, updated_at, synced_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(node_id, conversation_id) DO UPDATE SET
              alias = excluded.alias,
              source = excluded.source,
              status = excluded.status,
              cwd = excluded.cwd,
              model_name = excluded.model_name,
              last_user_input = excluded.last_user_input,
              subscriptions = excluded.subscriptions,
              last_seen_at = excluded.last_seen_at,
              updated_at = excluded.updated_at,
              synced_at = excluded.synced_at
            WHERE remote_tasks.alias != excluded.alias
               OR remote_tasks.source != excluded.source
               OR remote_tasks.status != excluded.status
               OR remote_tasks.cwd != excluded.cwd
               OR remote_tasks.model_name != excluded.model_name
               OR remote_tasks.last_user_input != excluded.last_user_input
               OR remote_tasks.subscriptions != excluded.subscriptions`,
            nodeId,
            cid,
            (t.alias || "").trim(),
            (t.source || "unknown").trim(),
            (t.status || "idle").trim(),
            (t.cwd || "").trim(),
            (t.modelName || "").trim(),
            (t.lastUserInput || "").slice(0, 240),
            JSON.stringify(Array.isArray(t.subscriptions) ? t.subscriptions : []),
            Number(t.lastSeenAt || nowMs / 1000),
            t.updatedAt || new Date(nowMs).toISOString(),
            nowMs
          );
          syncedCount++;
          if (cursor.rowsWritten > 0) {
            writtenCount++;
          }
        }
        if (writtenCount > 0) {
          this.tasksVersion++;
        }
      }

      // 2. Return peer nodes
      const nodeRows = this.ctx.storage.sql
        .exec<{
          node_id: string;
          platform: string;
          hostname: string;
          last_seen_at: number;
          meta: string;
        }>("SELECT * FROM nodes ORDER BY last_seen_at DESC")
        .toArray();
      const nodes = nodeRows.map((r) => {
        let meta: unknown = {};
        try {
          meta = JSON.parse(r.meta || "{}");
        } catch {
          meta = {};
        }
        return {
          nodeId: r.node_id,
          platform: r.platform,
          hostname: r.hostname,
          lastSeenSecondsAgo: Math.round(Math.max(0, (nowMs - r.last_seen_at) / 1000)),
          lastSeenAt: new Date(r.last_seen_at).toISOString(),
          meta,
        };
      });

      // 3. Return peer tasks only if not skipped and version changed (or caller hasn't synced yet)
      const clientVer = Number(body.lastTasksVersion || 0);
      let peerTasks: Record<string, unknown>[] | null = null;
      if (!body.skipPeerTasks && clientVer !== this.tasksVersion) {
        const otherRows = this.ctx.storage.sql
          .exec<{
            node_id: string;
            conversation_id: string;
            alias: string;
            source: string;
            status: string;
            cwd: string;
            model_name: string;
            last_user_input: string;
            subscriptions: string;
            last_seen_at: number;
            updated_at: string;
          }>("SELECT * FROM remote_tasks WHERE node_id != ? ORDER BY last_seen_at DESC LIMIT 200", nodeId)
          .toArray();
        peerTasks = otherRows.map((r) => {
          let subs: string[] = [];
          try {
            subs = JSON.parse(r.subscriptions || "[]");
          } catch {
            subs = [];
          }
          return {
            nodeId: r.node_id,
            conversationId: r.conversation_id,
            alias: r.alias,
            source: r.source,
            status: r.status,
            cwd: r.cwd,
            modelName: r.model_name,
            lastUserInput: r.last_user_input,
            subscriptions: subs,
            lastSeenAt: r.last_seen_at,
            updatedAt: r.updated_at,
          };
        });
      }

      // 4. Pull pending cloud messages & commands for this node
      const pullLimit = Number(body.pullLimit || 50);
      const messages = this.getPendingMessagesForNode(nodeId, pullLimit);
      const commands = this.getPendingCommandsForNode(nodeId, 20);

      return Response.json({
        ok: true,
        syncedCount,
        writtenCount,
        tasksVersion: this.tasksVersion,
        nodes,
        peerTasks,
        messages,
        commands,
      });
    }

    if (path === "/api/nodes/heartbeat" && request.method === "POST") {
      const body = (await request.json()) as {
        nodeId?: string;
        platform?: string;
        hostname?: string;
        meta?: Record<string, unknown>;
      };
      const nodeId = (body.nodeId || "").trim();
      if (!nodeId) {
        return Response.json({ ok: false, error: "nodeId is required" }, { status: 400 });
      }
      this.touchNode(nodeId, body.platform || "", body.hostname || "", body.meta);
      return Response.json({ ok: true, nodeId, serverTime: new Date().toISOString() });
    }

    if (path === "/api/nodes" && request.method === "GET") {
      const rows = this.ctx.storage.sql
        .exec<{
          node_id: string;
          platform: string;
          hostname: string;
          last_seen_at: number;
          meta: string;
        }>("SELECT * FROM nodes ORDER BY last_seen_at DESC")
        .toArray();
      const nowMs = Date.now();
      const nodes = rows.map((r) => {
        const wsCount = this.ctx.getWebSockets(r.node_id).length;
        let meta: unknown = {};
        try {
          meta = JSON.parse(r.meta || "{}");
        } catch {
          meta = {};
        }
        return {
          nodeId: r.node_id,
          platform: r.platform,
          hostname: r.hostname,
          wsConnected: wsCount > 0,
          wsCount,
          lastSeenSecondsAgo: Math.round(Math.max(0, (nowMs - r.last_seen_at) / 1000)),
          lastSeenAt: new Date(r.last_seen_at).toISOString(),
          meta,
        };
      });
      return Response.json({ ok: true, nodes });
    }

    if (path === "/api/tasks/sync" && request.method === "POST") {
      const body = (await request.json()) as {
        nodeId?: string;
        platform?: string;
        hostname?: string;
        tasks?: SyncTaskItem[];
      };
      const nodeId = (body.nodeId || "").trim();
      if (!nodeId) {
        return Response.json({ ok: false, error: "nodeId is required" }, { status: 400 });
      }
      this.touchNode(nodeId, body.platform || "", body.hostname || "");
      const nowMs = Date.now();
      const tasks = Array.isArray(body.tasks) ? body.tasks : [];

      for (const t of tasks) {
        const cid = (t.conversationId || "").trim();
        if (!cid) continue;
        this.ctx.storage.sql.exec(
          `INSERT INTO remote_tasks (
            node_id, conversation_id, alias, source, status, cwd, model_name,
            last_user_input, subscriptions, last_seen_at, updated_at, synced_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(node_id, conversation_id) DO UPDATE SET
            alias = excluded.alias,
            source = excluded.source,
            status = excluded.status,
            cwd = excluded.cwd,
            model_name = excluded.model_name,
            last_user_input = excluded.last_user_input,
            subscriptions = excluded.subscriptions,
            last_seen_at = excluded.last_seen_at,
            updated_at = excluded.updated_at,
            synced_at = excluded.synced_at
          WHERE remote_tasks.alias != excluded.alias
             OR remote_tasks.source != excluded.source
             OR remote_tasks.status != excluded.status
             OR remote_tasks.cwd != excluded.cwd
             OR remote_tasks.model_name != excluded.model_name
             OR remote_tasks.last_user_input != excluded.last_user_input
             OR remote_tasks.subscriptions != excluded.subscriptions`,
          nodeId,
          cid,
          (t.alias || "").trim(),
          (t.source || "unknown").trim(),
          (t.status || "idle").trim(),
          (t.cwd || "").trim(),
          (t.modelName || "").trim(),
          (t.lastUserInput || "").slice(0, 240),
          JSON.stringify(Array.isArray(t.subscriptions) ? t.subscriptions : []),
          Number(t.lastSeenAt || nowMs / 1000),
          t.updatedAt || new Date(nowMs).toISOString(),
          nowMs
        );
      }

      this.cleanupExpired();

      const otherRows = this.ctx.storage.sql
        .exec<{
          node_id: string;
          conversation_id: string;
          alias: string;
          source: string;
          status: string;
          cwd: string;
          model_name: string;
          last_user_input: string;
          subscriptions: string;
          last_seen_at: number;
          updated_at: string;
        }>("SELECT * FROM remote_tasks WHERE node_id != ? ORDER BY last_seen_at DESC LIMIT 200", nodeId)
        .toArray();

      const peerTasks = otherRows.map((r) => {
        let subs: string[] = [];
        try {
          subs = JSON.parse(r.subscriptions || "[]");
        } catch {
          subs = [];
        }
        return {
          nodeId: r.node_id,
          conversationId: r.conversation_id,
          alias: r.alias,
          source: r.source,
          status: r.status,
          cwd: r.cwd,
          modelName: r.model_name,
          lastUserInput: r.last_user_input,
          subscriptions: subs,
          lastSeenAt: r.last_seen_at,
          updatedAt: r.updated_at,
        };
      });

      return Response.json({
        ok: true,
        syncedCount: tasks.length,
        peerTasks,
      });
    }

    if (path === "/api/tasks" && request.method === "GET") {
      const excludeNode = (url.searchParams.get("excludeNode") || "").trim();
      const filterNode = (url.searchParams.get("node") || "").trim();
      let rows;
      if (filterNode) {
        rows = this.ctx.storage.sql
          .exec<{
            node_id: string;
            conversation_id: string;
            alias: string;
            source: string;
            status: string;
            cwd: string;
            model_name: string;
            last_user_input: string;
            subscriptions: string;
            last_seen_at: number;
            updated_at: string;
          }>("SELECT * FROM remote_tasks WHERE node_id = ? ORDER BY last_seen_at DESC LIMIT 200", filterNode)
          .toArray();
      } else if (excludeNode) {
        rows = this.ctx.storage.sql
          .exec<{
            node_id: string;
            conversation_id: string;
            alias: string;
            source: string;
            status: string;
            cwd: string;
            model_name: string;
            last_user_input: string;
            subscriptions: string;
            last_seen_at: number;
            updated_at: string;
          }>("SELECT * FROM remote_tasks WHERE node_id != ? ORDER BY last_seen_at DESC LIMIT 200", excludeNode)
          .toArray();
      } else {
        rows = this.ctx.storage.sql
          .exec<{
            node_id: string;
            conversation_id: string;
            alias: string;
            source: string;
            status: string;
            cwd: string;
            model_name: string;
            last_user_input: string;
            subscriptions: string;
            last_seen_at: number;
            updated_at: string;
          }>("SELECT * FROM remote_tasks ORDER BY last_seen_at DESC LIMIT 200")
          .toArray();
      }

      const tasks = rows.map((r) => {
        let subs: string[] = [];
        try {
          subs = JSON.parse(r.subscriptions || "[]");
        } catch {
          subs = [];
        }
        return {
          nodeId: r.node_id,
          conversationId: r.conversation_id,
          alias: r.alias,
          source: r.source,
          status: r.status,
          cwd: r.cwd,
          modelName: r.model_name,
          lastUserInput: r.last_user_input,
          subscriptions: subs,
          lastSeenAt: r.last_seen_at,
          updatedAt: r.updated_at,
        };
      });
      return Response.json({ ok: true, count: tasks.length, tasks });
    }

    if (path === "/api/messages/send" && request.method === "POST") {
      const payload = (await request.json()) as SendMessagePayload;
      const fromNode = (payload.fromNode || "").trim();
      const targetNode = (payload.targetNode || "").trim();
      const body = (payload.body || "").trim();
      if (!fromNode || !targetNode || !body) {
        return Response.json(
          { ok: false, error: "fromNode, targetNode, and body are required" },
          { status: 400 }
        );
      }

      this.touchNode(fromNode);

      const nowSec = Date.now() / 1000;
      const msgUuid = (payload.msgUuid || crypto.randomUUID()).trim();
      const targetType = payload.targetType || "task";
      const targetValue = (payload.targetValue || "").trim() || "*";
      const priority = payload.priority === "urgent" ? "urgent" : "normal";
      const createdAt = Number(payload.createdAt || nowSec);
      const createdAtIso = payload.createdAtIso || new Date(createdAt * 1000).toISOString();
      const ttl = Math.max(60, Number(payload.ttlSeconds || DEFAULT_TTL_SECONDS));
      const expiresAt = nowSec + ttl;

      // Idempotent insert by msg_uuid
      let msgId: number;
      const existing = this.ctx.storage.sql
        .exec<{ id: number }>("SELECT id FROM relay_messages WHERE msg_uuid = ?", msgUuid)
        .toArray()[0];

      if (existing) {
        msgId = existing.id;
      } else {
        const inserted = this.ctx.storage.sql
          .exec<{ id: number }>(
            `INSERT INTO relay_messages (
              msg_uuid, from_node, from_conversation_id, from_alias,
              target_node, target_type, target_value, priority, subject,
              body, metadata, auto_wake, created_at, created_at_iso, expires_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            RETURNING id`,
            msgUuid,
            fromNode,
            (payload.fromConversationId || "external").trim(),
            (payload.fromAlias || "").trim(),
            targetNode,
            targetType,
            targetValue,
            priority,
            (payload.subject || "").trim(),
            body,
            JSON.stringify(payload.metadata || {}),
            payload.autoWake === false ? 0 : 1,
            createdAt,
            createdAtIso,
            expiresAt
          )
          .one();
        msgId = inserted.id;
      }

      // Determine recipient node(s)
      let targetNodes: string[] = [];
      if (targetNode === "*") {
        const known = this.ctx.storage.sql
          .exec<{ node_id: string }>("SELECT node_id FROM nodes WHERE node_id != ?", fromNode)
          .toArray();
        targetNodes = known.map((k) => k.node_id);
      } else {
        targetNodes = [targetNode];
      }

      const pushResults: Record<string, number> = {};
      for (const tn of targetNodes) {
        this.ctx.storage.sql.exec(
          `INSERT OR IGNORE INTO relay_deliveries (msg_id, target_node, status)
           VALUES (?, ?, 'pending')`,
          msgId,
          tn
        );
        pushResults[tn] = this.pushPendingToNodeSockets(tn);
      }

      return Response.json({
        ok: true,
        relayId: msgId,
        msgUuid,
        targetNodes,
        pushedSockets: pushResults,
      });
    }

    if (path === "/api/messages/pull" && request.method === "GET") {
      const nodeId = (url.searchParams.get("node") || "").trim();
      if (!nodeId) {
        return Response.json({ ok: false, error: "Query param 'node' is required" }, { status: 400 });
      }
      this.touchNode(nodeId);
      const limit = Number(url.searchParams.get("limit") || "50");
      const messages = this.getPendingMessagesForNode(nodeId, limit);
      return Response.json({ ok: true, nodeId, count: messages.length, messages });
    }

    if (path === "/api/messages/ack" && request.method === "POST") {
      const body = (await request.json()) as {
        nodeId?: string;
        acks?: Array<{ msgUuid: string; wakeResult?: unknown }>;
        msgUuid?: string;
        wakeResult?: unknown;
      };
      const nodeId = (body.nodeId || "").trim();
      if (!nodeId) {
        return Response.json({ ok: false, error: "nodeId is required" }, { status: 400 });
      }
      const items = Array.isArray(body.acks)
        ? body.acks
        : body.msgUuid
          ? [{ msgUuid: body.msgUuid, wakeResult: body.wakeResult }]
          : [];
      const acked = this.ackMessages(nodeId, items);
      return Response.json({ ok: true, acked });
    }

    if (path === "/api/messages/status" && request.method === "GET") {
      const msgUuid = (url.searchParams.get("msgUuid") || "").trim();
      if (!msgUuid) {
        return Response.json({ ok: false, error: "msgUuid is required" }, { status: 400 });
      }
      const msg = this.ctx.storage.sql
        .exec<{ id: number; msg_uuid: string; created_at_iso: string }>(
          "SELECT id, msg_uuid, created_at_iso FROM relay_messages WHERE msg_uuid = ?",
          msgUuid
        )
        .toArray()[0];
      if (!msg) {
        return Response.json({ ok: false, error: "not_found" }, { status: 404 });
      }
      const deliveries = this.ctx.storage.sql
        .exec<{
          target_node: string;
          status: string;
          pushed_at: number;
          acked_at: number;
          wake_result: string;
        }>("SELECT target_node, status, pushed_at, acked_at, wake_result FROM relay_deliveries WHERE msg_id = ?", msg.id)
        .toArray()
        .map((d) => {
          let wakeResult: unknown = d.wake_result || "";
          if (d.wake_result) {
            try {
              wakeResult = JSON.parse(d.wake_result);
            } catch {
              // keep raw string
            }
          }
          return {
            targetNode: d.target_node,
            status: d.status,
            pushedAt: d.pushed_at ? new Date(d.pushed_at).toISOString() : "",
            ackedAt: d.acked_at ? new Date(d.acked_at).toISOString() : "",
            wakeResult,
          };
        });
      return Response.json({ ok: true, msgUuid: msg.msg_uuid, createdAt: msg.created_at_iso, deliveries });
    }

    if (path === "/api/commands/create" && request.method === "POST") {
      const body = (await request.json()) as {
        cmdUuid?: string;
        fromNode?: string;
        targetNode?: string;
        action?: string;
        payload?: Record<string, unknown>;
        ttlSeconds?: number;
      };
      const fromNode = (body.fromNode || "").trim();
      const targetNode = (body.targetNode || "").trim();
      const action = (body.action || "").trim();
      if (!fromNode || !targetNode || !action) {
        return Response.json(
          { ok: false, error: "fromNode, targetNode, and action are required" },
          { status: 400 }
        );
      }

      this.touchNode(fromNode);
      const nowSec = Date.now() / 1000;
      const cmdUuid = (body.cmdUuid || crypto.randomUUID()).trim();
      const ttl = Math.max(30, Math.min(Number(body.ttlSeconds || 300), 3600));
      const expiresAt = nowSec + ttl;

      const existing = this.ctx.storage.sql
        .exec<{ status: string }>("SELECT status FROM relay_commands WHERE cmd_uuid = ?", cmdUuid)
        .toArray()[0];

      if (!existing) {
        this.ctx.storage.sql.exec(
          `INSERT INTO relay_commands (
            cmd_uuid, from_node, target_node, action, payload, status, created_at, expires_at
          ) VALUES (?, ?, ?, ?, ?, 'pending', ?, ?)`,
          cmdUuid,
          fromNode,
          targetNode,
          action,
          JSON.stringify(body.payload || {}),
          nowSec,
          expiresAt
        );
      }

      return Response.json({
        ok: true,
        cmdUuid,
        targetNode,
        action,
        status: existing ? existing.status : "pending",
      });
    }

    if (path === "/api/commands/status" && request.method === "GET") {
      const cmdUuid = (url.searchParams.get("cmdUuid") || "").trim();
      if (!cmdUuid) {
        return Response.json({ ok: false, error: "cmdUuid is required" }, { status: 400 });
      }
      const row = this.ctx.storage.sql
        .exec<{
          cmd_uuid: string;
          from_node: string;
          target_node: string;
          action: string;
          status: string;
          result: string;
          error: string;
          created_at: number;
          completed_at: number;
        }>("SELECT * FROM relay_commands WHERE cmd_uuid = ?", cmdUuid)
        .toArray()[0];
      if (!row) {
        return Response.json({ ok: false, error: "not_found" }, { status: 404 });
      }
      let parsedResult: unknown = null;
      if (row.result) {
        try {
          parsedResult = JSON.parse(row.result);
        } catch {
          parsedResult = row.result;
        }
      }
      return Response.json({
        ok: true,
        cmdUuid: row.cmd_uuid,
        fromNode: row.from_node,
        targetNode: row.target_node,
        action: row.action,
        status: row.status,
        result: parsedResult,
        error: row.error,
        createdAt: row.created_at,
        completedAt: row.completed_at,
      });
    }

    if (path === "/api/commands/result" && request.method === "POST") {
      const body = (await request.json()) as {
        nodeId?: string;
        cmdUuid?: string;
        ok?: boolean;
        result?: unknown;
        error?: string;
      };
      const nodeId = (body.nodeId || "").trim();
      const cmdUuid = (body.cmdUuid || "").trim();
      if (!nodeId || !cmdUuid) {
        return Response.json({ ok: false, error: "nodeId and cmdUuid are required" }, { status: 400 });
      }
      const status = body.ok === false ? "error" : "done";
      const resultJson = body.result !== undefined ? JSON.stringify(body.result) : "";
      const errMsg = String(body.error || "").slice(0, 500);
      const nowSec = Date.now() / 1000;
      this.ctx.storage.sql.exec(
        `UPDATE relay_commands
         SET status = ?, result = ?, error = ?, completed_at = ?
         WHERE cmd_uuid = ? AND target_node = ?`,
        status,
        resultJson,
        errMsg,
        nowSec,
        cmdUuid,
        nodeId
      );
      return Response.json({ ok: true, cmdUuid, status });
    }

    return Response.json(
      { ok: false, error: "Not found", path, method: request.method, ver: "2.3" },
      { status: 404 }
    );
  }

  async webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void> {
    const tags = this.ctx.getTags(ws);
    const nodeId = tags[0] || "";
    if (!nodeId) return;
    this.touchNode(nodeId);

    const text = typeof message === "string" ? message : new TextDecoder().decode(message);
    let data: Record<string, unknown>;
    try {
      data = JSON.parse(text);
    } catch {
      return;
    }

    const type = String(data.type || "");
    if (type === "ping") {
      ws.send(JSON.stringify({ type: "pong", ts: Date.now() }));
      return;
    }

    if (type === "ack") {
      const acks = Array.isArray(data.acks)
        ? (data.acks as Array<{ msgUuid: string; wakeResult?: unknown }>)
        : data.msgUuid
          ? [{ msgUuid: String(data.msgUuid), wakeResult: data.wakeResult }]
          : [];
      const acked = this.ackMessages(nodeId, acks);
      ws.send(JSON.stringify({ type: "ack_ok", acked }));
      return;
    }

    if (type === "pull") {
      const pending = this.getPendingMessagesForNode(nodeId, 50);
      ws.send(JSON.stringify({ type: "messages", nodeId, messages: pending }));
    }
  }

  async webSocketClose(ws: WebSocket, code: number, reason: string, _wasClean: boolean): Promise<void> {
    try {
      ws.close(code, reason);
    } catch {
      // ignore
    }
  }

  async webSocketError(ws: WebSocket, _error: unknown): Promise<void> {
    try {
      ws.close(1011, "error");
    } catch {
      // ignore
    }
  }
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);

    if (url.pathname === "/health") {
      return Response.json({
        ok: true,
        service: "task-bus-relay",
        ver: "2.3",
        time: new Date().toISOString(),
      });
    }

    const expectedToken = (env.RELAY_TOKEN || "").trim();
    if (!expectedToken) {
      return Response.json(
        { ok: false, error: "RELAY_TOKEN secret is not configured on Worker" },
        { status: 500 }
      );
    }

    const providedToken = extractToken(request, url);
    if (!providedToken || !timingSafeEqual(providedToken, expectedToken)) {
      return Response.json({ ok: false, error: "Unauthorized" }, { status: 401 });
    }

    const stub = env.TASK_BUS_RELAY.getByName("v2");
    return stub.fetch(request);
  },
};
