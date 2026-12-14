import { DurableObject } from "cloudflare:workers"
import { render } from "svelte/server"
import { z } from "zod"
// @ts-ignore compiled Svelte 5 SSR fixture
import App from "./App.svelte.mjs"

interface Env {
  readonly BUCKET: any
  readonly CHAT_ROOM: any
}

const ITEMS = Array.from({ length: 30 }, (_, i) => ({
  name: `domain-${i}.example.com`,
  score: 90 + (i % 10)
}))

function buildAndValidateZod(id: string) {
  const AddressSchema = z.object({
    street: z.string().min(1),
    city: z.string().min(1),
    zip: z.string().regex(/^\d{5}$/)
  })
  const RoleSchema = z.enum(["admin", "editor", "viewer"]).default("viewer")
  const UserSchema = z.object({
    id: z.string().min(1),
    email: z.string().email(),
    name: z.string().min(2).max(64),
    age: z.number().int().min(18).max(120),
    role: RoleSchema,
    tags: z.array(z.string().min(1)).min(1),
    address: AddressSchema,
    meta: z.record(z.string(), z.union([z.string(), z.number(), z.boolean()])).optional(),
    active: z.boolean().default(true)
  })
  return UserSchema.parse({
    id,
    email: `user-${id}@example.com`,
    name: `User ${id}`,
    age: 30,
    role: "admin",
    tags: ["beam", "workers", `req-${id}`],
    address: { street: "100 Main St", city: "SF", zip: "94107" },
    meta: { req: id, count: 42, ok: true }
  })
}

export class ChatRoomDO extends DurableObject<Env> {
  private initialized = false

  constructor(ctx: any, env: Env) {
    super(ctx, env)
  }

  private ensureTable() {
    if (this.initialized) return
    this.ctx.storage.sql.exec(
      "CREATE TABLE IF NOT EXISTS messages (id TEXT PRIMARY KEY, user TEXT, content TEXT, ts INTEGER)"
    )
    this.initialized = true
  }

  async fetch(request: Request): Promise<Response> {
    this.ensureTable()
    if (request.headers.get("upgrade")?.toLowerCase() === "websocket") {
      const PairCtor = (globalThis as any).WebSocketPair
      const pair = new PairCtor()
      const [client, server] = Object.values(pair) as [any, any]
      this.ctx.acceptWebSocket(server)
      server.send(JSON.stringify({ type: "ready" }))
      return new Response(null, { status: 101, webSocket: client } as any)
    }
    const rows = this.ctx.storage.sql.exec("SELECT COUNT(*) as c FROM messages").one() as any
    return Response.json({ count: rows?.c ?? 0 })
  }

  webSocketMessage(_ws: any, message: string | ArrayBuffer) {
    this.ensureTable()
    const raw = typeof message === "string" ? message : new TextDecoder().decode(message)
    const data = JSON.parse(raw)
    if (data.type === "add") {
      this.ctx.storage.sql.exec(
        "INSERT OR REPLACE INTO messages (id, user, content, ts) VALUES (?, ?, ?, ?)",
        data.id,
        data.user ?? "anon",
        data.content ?? "",
        Date.now()
      )
      const out = JSON.stringify({ type: "add", id: data.id, content: data.content })
      for (const sock of this.ctx.getWebSockets()) {
        try {
          sock.send(out)
        } catch {}
      }
    }
  }
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url)

    if (url.pathname === "/health") {
      return Response.json({ ok: true })
    }

    if (url.pathname === "/zod") {
      const id = url.searchParams.get("id") || "0"
      const parsed = buildAndValidateZod(id)
      return Response.json({ ok: true, id: parsed.id, email: parsed.email })
    }

    if (url.pathname === "/svelte") {
      const id = url.searchParams.get("id") || "0"
      const reqId = `req-${id}`
      const result = render(App as any, { props: { reqId, items: ITEMS } })
      return new Response(`<!doctype html><html><head>${result.head}</head><body>${result.body}</body></html>`, {
        headers: { "content-type": "text/html; charset=utf-8" }
      })
    }

    if (url.pathname === "/svelte-async") {
      const id = url.searchParams.get("id") || "0"
      const reqId = `req-${id}`
      const result = await render(App as any, { props: { reqId, items: ITEMS } })
      return new Response(`<!doctype html><html><head>${result.head}</head><body>${result.body}</body></html>`, {
        headers: { "content-type": "text/html; charset=utf-8" }
      })
    }

    if (url.pathname === "/r2/seed") {
      const payload = "x".repeat(4096)
      for (let f = 0; f < 5; f++) {
        for (let i = 0; i < 10; i++) {
          await env.BUCKET.put(`folder-${f}/item-${String(i).padStart(2, "0")}.txt`, payload, {
            httpMetadata: { contentType: "text/plain" },
            customMetadata: { folder: String(f) }
          })
        }
      }
      return Response.json({ seeded: 50 })
    }

    if (url.pathname === "/r2/list") {
      const prefix = url.searchParams.get("prefix") || ""
      const delimiter = url.searchParams.get("delimiter") || undefined
      const listed = await env.BUCKET.list({
        prefix,
        delimiter,
        include: ["httpMetadata", "customMetadata"]
      })
      return Response.json({
        objects: listed.objects.length,
        prefixes: listed.delimitedPrefixes.length,
        truncated: listed.truncated
      })
    }

    if (url.pathname.startsWith("/ws/")) {
      const room = url.pathname.slice(4) || "default"
      const id = env.CHAT_ROOM.idFromName(room)
      return env.CHAT_ROOM.get(id).fetch(request)
    }

    return new Response("Not Found", { status: 404 })
  }
}
