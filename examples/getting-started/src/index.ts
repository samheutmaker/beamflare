import { DurableObject } from "cloudflare:workers"

interface KVBinding {
  get(key: string): Promise<string | null>
  put(key: string, value: string): Promise<void>
}

interface R2ObjectBody {
  readonly key: string
  readonly size: number
  text(): Promise<string>
}

interface R2Binding {
  get(key: string): Promise<R2ObjectBody | null>
  put(key: string, value: string, opts?: { httpMetadata?: { contentType?: string } }): Promise<R2ObjectBody | null>
}

export interface Env {
  COUNTER_ROOM: DurableObjectNamespace<CounterRoom>
  APP_KV: KVBinding
  APP_BUCKET: R2Binding
  APP_RATE_LIMIT: { limit(opts: { key: string }): Promise<{ success: boolean }> }
  APP_ENV?: string
  WELCOME_MESSAGE?: string
}

/**
 * Durable Object backed by QuePaxa + ETS + DETS + embedded SQLite.
 * Each room runs as its own isolated Erlang/OTP GenServer actor.
 */
export class CounterRoom extends DurableObject<Env> {
  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env)
    ctx.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        note TEXT NOT NULL,
        delta INTEGER NOT NULL,
        created_at INTEGER NOT NULL
      )
    `)
  }

  async increment(delta = 1, note = "click"): Promise<{ count: number; events: number; nextAlarm: number | null }> {
    const prev = (await this.ctx.storage.get<number>("count")) ?? 0
    const count = prev + delta
    await this.ctx.storage.put("count", count)
    this.ctx.storage.sql.exec(
      "INSERT INTO events (note, delta, created_at) VALUES (?, ?, ?)",
      note,
      delta,
      Date.now()
    )

    // Schedule a durable alarm 30 seconds out if none is armed yet
    let nextAlarm = await this.ctx.storage.getAlarm()
    if (nextAlarm === null) {
      nextAlarm = Date.now() + 30_000
      await this.ctx.storage.setAlarm(nextAlarm)
    }

    const row = this.ctx.storage.sql.exec<{ c: number }>("SELECT COUNT(*) AS c FROM events").one()
    return { count, events: Number(row.c), nextAlarm }
  }

  async snapshot(): Promise<{
    count: number
    rollups: number
    nextAlarm: number | null
    recentEvents: Array<Record<string, unknown>>
  }> {
    const count = (await this.ctx.storage.get<number>("count")) ?? 0
    const rollups = (await this.ctx.storage.get<number>("rollups")) ?? 0
    const nextAlarm = await this.ctx.storage.getAlarm()
    const recentEvents = this.ctx.storage.sql
      .exec<Record<string, unknown>>("SELECT id, note, delta, created_at FROM events ORDER BY id DESC LIMIT 10")
      .toArray()
    return { count, rollups, nextAlarm, recentEvents }
  }

  async alarm(): Promise<void> {
    const rollups = (await this.ctx.storage.get<number>("rollups")) ?? 0
    await this.ctx.storage.put("rollups", rollups + 1)
    await this.ctx.storage.put("last_rollup_at", Date.now())
  }
}

const HOME_HTML = `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>Beamflare Getting Started</title>
  <style>
    body { font-family: system-ui, sans-serif; background: #0b1120; color: #e2e8f0; max-width: 780px; margin: 32px auto; padding: 0 16px; }
    h1 { font-size: 22px; margin-bottom: 4px; }
    .sub { color: #94a3b8; font-size: 13px; margin-bottom: 20px; }
    .card { background: #111c33; border: 1px solid #1e293b; border-radius: 10px; padding: 16px; margin-bottom: 14px; }
    button { background: #3b82f6; color: white; border: 0; border-radius: 6px; padding: 7px 14px; cursor: pointer; font-size: 13px; }
    button:hover { background: #2563eb; }
    input { background: #0f172a; border: 1px solid #334155; color: #e2e8f0; border-radius: 6px; padding: 6px 10px; font-size: 13px; }
    pre { background: #090e1a; padding: 10px; border-radius: 6px; overflow: auto; font-size: 12px; color: #93c5fd; margin: 10px 0 0; }
    a { color: #60a5fa; }
  </style>
</head>
<body>
  <h1>Beamflare Starter App</h1>
  <p class="sub">Running natively on Erlang/OTP 29 BEAM &middot; <a href="/__beamflare/dashboard" target="_blank">Open Cluster Dashboard</a> &middot; <a href="/metrics" target="_blank">Prometheus /metrics</a></p>

  <div class="card">
    <strong>1. Durable Object (SQLite + KV + Durable Alarm)</strong><br/><br/>
    <input id="room" value="demo" placeholder="Room name" />
    <input id="note" value="hello beam" placeholder="Event note" />
    <button onclick="inc()">+1 Increment</button>
    <button onclick="snap()">Refresh</button>
    <pre id="do-out">Click +1 Increment to spawn a CounterRoom GenServer actor...</pre>
  </div>

  <div class="card">
    <strong>2. Zero-Buffering SSE Stream (+ request.signal abort)</strong><br/><br/>
    <button onclick="startSse()">Stream 6 Tokens</button>
    <button onclick="stopSse()">Abort Stream</button>
    <pre id="sse-out">Idle</pre>
  </div>

  <div class="card">
    <strong>3. Replicated KV &amp; R2 Object Storage</strong><br/><br/>
    <button onclick="testStorage()">Write + Read KV &amp; R2</button>
    <pre id="storage-out">Idle</pre>
  </div>

  <script>
    let sseCtrl = null;
    async function inc() {
      const room = document.getElementById("room").value || "demo";
      const note = document.getElementById("note").value || "click";
      const r = await fetch("/api/rooms/" + encodeURIComponent(room) + "/increment", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ delta: 1, note })
      });
      document.getElementById("do-out").textContent = JSON.stringify(await r.json(), null, 2);
    }
    async function snap() {
      const room = document.getElementById("room").value || "demo";
      const r = await fetch("/api/rooms/" + encodeURIComponent(room));
      document.getElementById("do-out").textContent = JSON.stringify(await r.json(), null, 2);
    }
    async function startSse() {
      stopSse();
      sseCtrl = new AbortController();
      const out = document.getElementById("sse-out");
      out.textContent = "Streaming...\\n";
      try {
        const res = await fetch("/api/stream", { signal: sseCtrl.signal });
        const reader = res.body.getReader();
        const dec = new TextDecoder();
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          out.textContent += dec.decode(value);
        }
      } catch (e) {
        out.textContent += "\\n[aborted: " + e.message + "]";
      }
    }
    function stopSse() {
      if (sseCtrl) { sseCtrl.abort(); sseCtrl = null; }
    }
    async function testStorage() {
      await fetch("/api/kv/greeting", { method: "PUT", body: "Stored in QuePaxa KV at " + new Date().toISOString() });
      const kv = await (await fetch("/api/kv/greeting")).json();
      await fetch("/api/files/hello.txt", { method: "PUT", body: "Stored in R2 bucket at " + new Date().toISOString() });
      const r2 = await (await fetch("/api/files/hello.txt")).text();
      document.getElementById("storage-out").textContent = JSON.stringify({ kv, r2 }, null, 2);
    }
  </script>
</body>
</html>`

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url)

    if (url.pathname === "/") {
      return new Response(HOME_HTML, { headers: { "content-type": "text/html; charset=utf-8" } })
    }

    if (url.pathname === "/health") {
      return Response.json({
        status: "ok",
        env: env.APP_ENV ?? "development",
        welcome: env.WELCOME_MESSAGE ?? "Hello from Beamflare!"
      })
    }

    // Rate-limit API calls via Cloudflare ratelimits binding
    const ip = request.headers.get("cf-connecting-ip") || "local"
    const rl = await env.APP_RATE_LIMIT.limit({ key: ip })
    if (!rl.success) {
      return Response.json({ error: "Rate limit exceeded" }, { status: 429 })
    }

    // Durable Object routes
    const incMatch = url.pathname.match(/^\/api\/rooms\/([^/]+)\/increment$/)
    if (request.method === "POST" && incMatch) {
      const room = decodeURIComponent(incMatch[1])
      const body = (await request.json().catch(() => ({}))) as { delta?: number; note?: string }
      const stub = env.COUNTER_ROOM.get(env.COUNTER_ROOM.idFromName(room))
      const result = await stub.increment(body.delta ?? 1, body.note ?? "click")
      return Response.json({ room, ...result })
    }

    const roomMatch = url.pathname.match(/^\/api\/rooms\/([^/]+)$/)
    if (request.method === "GET" && roomMatch) {
      const room = decodeURIComponent(roomMatch[1])
      const stub = env.COUNTER_ROOM.get(env.COUNTER_ROOM.idFromName(room))
      const snap = await stub.snapshot()
      return Response.json({ room, ...snap })
    }

    // Zero-buffering Server-Sent Events stream with request.signal disconnect handling
    if (url.pathname === "/api/stream") {
      const encoder = new TextEncoder()
      const words = ["Hello", "from", "Erlang/OTP", "29", "BEAM", "SSE!"]
      let timer: ReturnType<typeof setTimeout> | undefined
      const stream = new ReadableStream({
        start(controller) {
          let i = 0
          const sendNext = () => {
            if (request.signal.aborted) {
              try { controller.close() } catch {}
              return
            }
            controller.enqueue(encoder.encode(`data: ${words[i]}\n\n`))
            i++
            if (i < words.length) {
              timer = setTimeout(sendNext, 120)
            } else {
              controller.close()
            }
          }
          request.signal.addEventListener("abort", () => {
            if (timer) clearTimeout(timer)
          })
          sendNext()
        },
        cancel() {
          if (timer) clearTimeout(timer)
        }
      })
      return new Response(stream, {
        headers: {
          "content-type": "text/event-stream",
          "cache-control": "no-cache"
        }
      })
    }

    // Replicated KV routes
    const kvMatch = url.pathname.match(/^\/api\/kv\/(.+)$/)
    if (kvMatch) {
      const key = decodeURIComponent(kvMatch[1])
      if (request.method === "PUT") {
        const value = await request.text()
        await env.APP_KV.put(key, value)
        return Response.json({ ok: true, key })
      }
      if (request.method === "GET") {
        return Response.json({ key, value: await env.APP_KV.get(key) })
      }
    }

    // R2 bucket routes
    const fileMatch = url.pathname.match(/^\/api\/files\/(.+)$/)
    if (fileMatch) {
      const key = decodeURIComponent(fileMatch[1])
      if (request.method === "PUT") {
        const value = await request.text()
        const obj = await env.APP_BUCKET.put(key, value, { httpMetadata: { contentType: "text/plain" } })
        return Response.json({ ok: true, key: obj?.key, size: obj?.size })
      }
      if (request.method === "GET") {
        const obj = await env.APP_BUCKET.get(key)
        if (!obj) return new Response("Not Found", { status: 404 })
        return new Response(await obj.text(), { headers: { "content-type": "text/plain; charset=utf-8" } })
      }
    }

    return Response.json({ error: "Not Found" }, { status: 404 })
  },

  async scheduled(controller: { scheduledTime: number; cron: string }, env: Env): Promise<void> {
    const prev = Number((await env.APP_KV.get("cron_ticks")) ?? "0")
    await env.APP_KV.put("cron_ticks", String(prev + 1))
    await env.APP_KV.put("last_cron_at", String(controller.scheduledTime))
  }
}
