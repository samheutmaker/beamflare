import { DurableObject } from "cloudflare:workers"
import { Cluster } from "sunbeam"
import type { DurableObjectNamespace, DurableObjectState, WorkerHandler } from "../../src/types"

export interface MeshEnv {
  COUNTERS: DurableObjectNamespace
  TASKS: DurableObjectNamespace
  rooms: DurableObjectNamespace
  limiters: DurableObjectNamespace
}

/**
 * SQLite-backed Distributed Counter with RPC + HTTP fetch + owner-node reporting.
 * Every counter ID is deterministically sharded across the BEAM cluster.
 */
export class DistributedCounter extends DurableObject<MeshEnv> {
  constructor(ctx: DurableObjectState, env: MeshEnv) {
    super(ctx, env)
    this.ctx.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS counter (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        value INTEGER NOT NULL,
        updates INTEGER NOT NULL
      );
      INSERT OR IGNORE INTO counter (id, value, updates) VALUES (1, 0, 0);
    `)
  }

  async increment(by = 1): Promise<{ value: number; updates: number; ownerNode: string }> {
    this.ctx.storage.sql.exec(
      "UPDATE counter SET value = value + ?, updates = updates + 1 WHERE id = 1",
      by
    )
    const row = this.ctx.storage.sql
      .exec<{ value: number; updates: number }>("SELECT value, updates FROM counter WHERE id = 1")
      .one()
    return {
      value: Number(row.value),
      updates: Number(row.updates),
      ownerNode: Cluster.self()
    }
  }

  async getState(): Promise<{ value: number; updates: number; ownerNode: string }> {
    const row = this.ctx.storage.sql
      .exec<{ value: number; updates: number }>("SELECT value, updates FROM counter WHERE id = 1")
      .one()
    return {
      value: Number(row.value),
      updates: Number(row.updates),
      ownerNode: Cluster.self()
    }
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url)
    if (request.method === "POST" && url.pathname === "/inc") {
      const body = (await request.json().catch(() => ({ by: 1 }))) as { by?: number }
      const res = await this.increment(body.by ?? 1)
      return new Response(JSON.stringify(res), {
        headers: { "content-type": "application/json" }
      })
    }
    const res = await this.getState()
    return new Response(JSON.stringify(res), {
      headers: { "content-type": "application/json" }
    })
  }
}

/**
 * Durable Task Queue with embedded SQLite + Durable Alarms (`setAlarm` / `alarm()`).
 * Enqueued tasks are persisted in SQLite and automatically processed when the alarm fires.
 */
export class TaskQueueObject extends DurableObject<MeshEnv> {
  constructor(ctx: DurableObjectState, env: MeshEnv) {
    super(ctx, env)
    this.ctx.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS jobs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        payload TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'pending',
        processed_at INTEGER
      );
    `)
  }

  async enqueue(payload: string, delayMs = 30): Promise<{ queued: number; alarmAt: number; ownerNode: string }> {
    this.ctx.storage.sql.exec("INSERT INTO jobs (payload, status) VALUES (?, 'pending')", payload)
    const alarmAt = Date.now() + delayMs
    await this.ctx.storage.setAlarm(alarmAt)
    const countRow = this.ctx.storage.sql
      .exec<{ c: number }>("SELECT COUNT(*) as c FROM jobs WHERE status = 'pending'")
      .one()
    return { queued: Number(countRow.c), alarmAt, ownerNode: Cluster.self() }
  }

  async alarm(): Promise<void> {
    this.ctx.storage.sql.exec(
      "UPDATE jobs SET status = 'done', processed_at = ? WHERE status = 'pending'",
      Date.now()
    )
    const prevRuns = (await this.ctx.storage.get<number>("alarm_runs")) ?? 0
    await this.ctx.storage.put("alarm_runs", prevRuns + 1)
  }

  async listJobs(): Promise<{
    jobs: Array<{ id: number; payload: string; status: string }>
    alarmRuns: number
    ownerNode: string
  }> {
    const jobs = this.ctx.storage.sql
      .exec<{ id: number; payload: string; status: string }>("SELECT id, payload, status FROM jobs ORDER BY id ASC")
      .toArray()
    const alarmRuns = (await this.ctx.storage.get<number>("alarm_runs")) ?? 0
    return { jobs, alarmRuns, ownerNode: Cluster.self() }
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url)
    if (request.method === "POST" && url.pathname === "/enqueue") {
      const body = (await request.json()) as { payload: string; delayMs?: number }
      const res = await this.enqueue(body.payload, body.delayMs ?? 30)
      return new Response(JSON.stringify(res), {
        headers: { "content-type": "application/json" }
      })
    }
    const res = await this.listJobs()
    return new Response(JSON.stringify(res), {
      headers: { "content-type": "application/json" }
    })
  }
}

export const meshWorker: WorkerHandler<MeshEnv> = {
  async fetch(request, env): Promise<Response> {
    const url = new URL(request.url)
    const parts = url.pathname.slice(1).split("/")

    // /rpc/counter/:name/inc?by=N  (tests cross-node Durable Object RPC!)
    if (parts[0] === "rpc" && parts[1] === "counter" && parts[2]) {
      const stub = env.COUNTERS.getByName(parts[2])
      if (parts[3] === "inc") {
        const by = Number(url.searchParams.get("by") ?? "1")
        const data = await stub.increment(by)
        return new Response(JSON.stringify({ handledByHttpNode: Cluster.self(), ...data }), {
          headers: { "content-type": "application/json" }
        })
      }
      const data = await stub.getState()
      return new Response(JSON.stringify({ handledByHttpNode: Cluster.self(), ...data }), {
        headers: { "content-type": "application/json" }
      })
    }

    // /http/counter/:name/...  (tests cross-node stub.fetch()!)
    if (parts[0] === "http" && parts[1] === "counter" && parts[2]) {
      const stub = env.COUNTERS.getByName(parts[2])
      const fwdUrl = new URL(request.url)
      fwdUrl.pathname = "/" + parts.slice(3).join("/")
      const res = await stub.fetch(fwdUrl, request)
      const data = (await res.json()) as Record<string, unknown>
      return new Response(JSON.stringify({ handledByHttpNode: Cluster.self(), ...data }), {
        headers: { "content-type": "application/json" }
      })
    }

    // /tasks/:queueName/enqueue or /tasks/:queueName
    if (parts[0] === "tasks" && parts[1]) {
      const stub = env.TASKS.getByName(parts[1])
      const fwdUrl = new URL(request.url)
      fwdUrl.pathname = "/" + parts.slice(2).join("/")
      return await stub.fetch(fwdUrl, request)
    }

    // /api/room/:name/websocket  (proxies to real Cloudflare ChatRoom DO across cluster!)
    if (parts[0] === "api" && parts[1] === "room" && parts[2]) {
      const id = env.rooms.idFromName(parts[2])
      const stub = env.rooms.get(id)
      const fwdUrl = new URL(request.url)
      fwdUrl.pathname = "/" + parts.slice(3).join("/")
      return await stub.fetch(fwdUrl, request)
    }

    return new Response("Not found", { status: 404 })
  }
}

export default meshWorker
