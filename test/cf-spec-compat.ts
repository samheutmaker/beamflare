import assert from "node:assert/strict"
import fs from "node:fs"
import os from "node:os"
import path from "node:path"
import { Cause, Effect } from "effect"
import { BeamRuntime } from "@tsbeam/effect"
import {
  connectWebSocket,
  DurableObject,
  start,
  type CFWebSocket,
  type DurableObjectState,
  type WorkerHandler
} from "../src/index"

// Full Cloudflare Durable Object Spec Conformance Actor
class SpecConformanceDO extends DurableObject<any> {
  private initSteps: Array<string> = []

  constructor(ctx: DurableObjectState, env: any) {
    super(ctx, env)
    void this.ctx.blockConcurrencyWhile(async () => {
      this.initSteps.push("start")
      await new Promise((r) => setTimeout(r, 25))
      this.ctx.storage.sql.exec(`
        CREATE TABLE IF NOT EXISTS items (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          k TEXT NOT NULL UNIQUE,
          v INTEGER NOT NULL
        );
      `)
      this.initSteps.push("done")
    })
  }

  async checkBlockConcurrencyWhile(): Promise<Array<string>> {
    this.initSteps.push("request")
    return [...this.initSteps]
  }

  async testKvTypesAndList(): Promise<string> {
    // Rich JS types: Uint8Array, Date, Map, Set, BigInt, nested objects
    const bytes = new Uint8Array([1, 2, 3, 255])
    const now = new Date("2026-12-08T12:00:00.000Z")
    const map = new Map([["a", 1], ["b", 2]])
    const set = new Set(["x", "y"])
    const big = BigInt("900719925474099312345")

    await this.ctx.storage.put("t:bytes", bytes)
    await this.ctx.storage.put("t:date", now)
    await this.ctx.storage.put("t:map", map)
    await this.ctx.storage.put("t:set", set)
    await this.ctx.storage.put("t:big", big)
    await this.ctx.storage.put({ "l:01": 1, "l:02": 2, "l:03": 3, "l:04": 4, "l:05": 5 })

    const gotBytes = await this.ctx.storage.get<Uint8Array>("t:bytes")
    assert.deepEqual(Array.from(gotBytes!), [1, 2, 3, 255])
    const gotDate = await this.ctx.storage.get<Date>("t:date")
    assert.equal(gotDate instanceof Date, true)
    assert.equal(gotDate!.toISOString(), "2026-12-08T12:00:00.000Z")
    const gotMap = await this.ctx.storage.get<Map<string, number>>("t:map")
    assert.equal(gotMap instanceof Map, true)
    assert.equal(gotMap!.get("b"), 2)
    const gotSet = await this.ctx.storage.get<Set<string>>("t:set")
    assert.equal(gotSet instanceof Set, true)
    assert.equal(gotSet!.has("y"), true)
    const gotBig = await this.ctx.storage.get<bigint>("t:big")
    assert.equal(gotBig, big)

    // list() combinations: start, startAfter, end, prefix, reverse, limit
    const slice1 = await this.ctx.storage.list<number>({ prefix: "l:", startAfter: "l:01", end: "l:05" })
    assert.deepEqual([...slice1.keys()], ["l:02", "l:03", "l:04"])

    const slice2 = await this.ctx.storage.list<number>({ prefix: "l:", start: "l:02", reverse: true, limit: 2 })
    assert.deepEqual([...slice2.keys()], ["l:05", "l:04"])

    // delete single & batch
    assert.equal(await this.ctx.storage.delete("l:03"), true)
    assert.equal(await this.ctx.storage.delete("l:missing"), false)
    assert.equal(await this.ctx.storage.delete(["l:01", "l:02", "l:missing"]), 2)

    // transaction rollback on explicit rollback() AND on thrown error
    await this.ctx.storage.transaction(async (txn) => {
      await txn.put("tx:explicit", "bad")
      txn.rollback()
    })
    assert.equal(await this.ctx.storage.get("tx:explicit"), undefined)

    let threw = false
    try {
      await this.ctx.storage.transaction(async (txn) => {
        await txn.put("tx:thrown", "bad")
        throw new Error("abort tx")
      })
    } catch {
      threw = true
    }
    assert.equal(threw, true)
    assert.equal(await this.ctx.storage.get("tx:thrown"), undefined)

    // transaction commit
    await this.ctx.storage.transaction(async (txn) => {
      await txn.put("tx:ok", "committed")
    })
    assert.equal(await this.ctx.storage.get("tx:ok"), "committed")

    return "KV_SPEC_OK"
  }

  async testSqlSpec(): Promise<string> {
    this.ctx.storage.sql.exec("INSERT INTO items (k, v) VALUES (?, ?)", "apple", 10)
    this.ctx.storage.sql.exec("INSERT INTO items (k, v) VALUES (?, ?)", "banana", 20)

    // .one() succeeds on 1 row
    const one = this.ctx.storage.sql.exec<{ k: string; v: number }>("SELECT k, v FROM items WHERE k = ?", "apple").one()
    assert.equal(one.v, 10)

    // .one() throws on 0 rows
    let threw0 = false
    try {
      this.ctx.storage.sql.exec("SELECT k FROM items WHERE k = ?", "none").one()
    } catch {
      threw0 = true
    }
    assert.equal(threw0, true)

    // .one() throws on >1 rows
    let threwMany = false
    try {
      this.ctx.storage.sql.exec("SELECT k FROM items").one()
    } catch {
      threwMany = true
    }
    assert.equal(threwMany, true)

    // .raw() & Symbol.iterator
    const rawRows = [...this.ctx.storage.sql.exec("SELECT k, v FROM items ORDER BY k").raw()]
    assert.deepEqual(rawRows, [["apple", 10], ["banana", 20]])

    const iterRows: Array<string> = []
    for (const r of this.ctx.storage.sql.exec<{ k: string }>("SELECT k FROM items ORDER BY k")) {
      iterRows.push(r.k)
    }
    assert.deepEqual(iterRows, ["apple", "banana"])

    // databaseSize > 0
    assert.equal(this.ctx.storage.sql.databaseSize > 0, true)

    return "SQL_SPEC_OK"
  }

  async testAlarms(): Promise<string> {
    assert.equal(await this.ctx.storage.getAlarm(), null)
    const t1 = Date.now() + 5000
    await this.ctx.storage.setAlarm(t1)
    assert.equal(await this.ctx.storage.getAlarm(), t1)

    // Delete cancels alarm
    await this.ctx.storage.deleteAlarm()
    assert.equal(await this.ctx.storage.getAlarm(), null)

    // Replace alarm with sooner timestamp
    await this.ctx.storage.setAlarm(Date.now() + 5000)
    await this.ctx.storage.setAlarm(Date.now() + 30)
    return "ALARM_ARMED"
  }

  async alarm(): Promise<void> {
    const prev = (await this.ctx.storage.get<number>("alarm_count")) ?? 0
    await this.ctx.storage.put("alarm_count", prev + 1)
  }

  async getAlarmCount(): Promise<number> {
    return (await this.ctx.storage.get<number>("alarm_count")) ?? 0
  }

  async fetch(req: Request): Promise<Response> {
    const u = new URL(req.url)
    if (u.pathname === "/ws") {
      const tag = u.searchParams.get("tag") || "general"
      const pair = new (globalThis as any).WebSocketPair()
      this.ctx.acceptWebSocket(pair[1], [tag, "all"])
      pair[1].serializeAttachment({ tag, connectedAt: Date.now() })
      return new Response(null, { status: 101, webSocket: pair[0] } as any)
    }
    if (u.pathname === "/ws-counts") {
      return new Response(
        JSON.stringify({
          all: this.ctx.getWebSockets().length,
          vip: this.ctx.getWebSockets("vip").length,
          general: this.ctx.getWebSockets("general").length
        }),
        { headers: { "content-type": "application/json" } }
      )
    }
    return new Response("ok")
  }

  async webSocketMessage(ws: CFWebSocket, msg: string | ArrayBuffer): Promise<void> {
    const meta = ws.deserializeAttachment()
    if (typeof msg === "string") {
      const targetTag = msg.startsWith("vip:") ? "vip" : "all"
      for (const peer of this.ctx.getWebSockets(targetTag)) {
        peer.send(JSON.stringify({ from: meta.tag, text: msg, tags: this.ctx.getTags(ws) }))
      }
    }
  }
}

const specWorker: WorkerHandler<any> = {
  async fetch(req, env) {
    const u = new URL(req.url)
    const stub = env.SPEC.getByName(u.searchParams.get("id") || "default")
    if (u.pathname === "/block") return new Response(JSON.stringify(await stub.checkBlockConcurrencyWhile()))
    if (u.pathname === "/kv") return new Response(await stub.testKvTypesAndList())
    if (u.pathname === "/sql") return new Response(await stub.testSqlSpec())
    if (u.pathname === "/alarm") return new Response(await stub.testAlarms())
    if (u.pathname === "/alarm-count") return new Response(String(await stub.getAlarmCount()))
    if (u.pathname === "/id-check") {
      const id1 = env.SPEC.idFromName("same")
      const id2 = env.SPEC.idFromName("same")
      const id3 = env.SPEC.idFromString(id1.toString())
      const u1 = env.SPEC.newUniqueId()
      const u2 = env.SPEC.newUniqueId()
      assert.equal(id1.equals(id2), true)
      assert.equal(id1.equals(id3), true)
      assert.equal(u1.equals(u2), false)
      return new Response("ID_OK")
    }
    return await stub.fetch(req)
  }
}

const runForEngine = (engine: "sqlite" | "quepaxa") =>
  Effect.gen(function*() {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), `beamflare-spec-${engine}-`))
    try {
      yield* Effect.scoped(
        Effect.gen(function*() {
          const bf = yield* start({
            port: 0,
            dataDir: tmpDir,
            storageEngine: engine,
            worker: specWorker,
            durableObjects: [{ name: "SPEC", className: "SpecConformanceDO", constructor: SpecConformanceDO }]
          })

          // 1. blockConcurrencyWhile strict ordering
          const [b1, b2] = yield* Effect.promise(() =>
            Promise.all([
              fetch(`${bf.url}/block?id=bcw`).then((r) => r.json()),
              fetch(`${bf.url}/block?id=bcw`).then((r) => r.json())
            ])
          )
          assert.deepEqual((b1 as Array<string>).slice(0, 2), ["start", "done"])
          assert.deepEqual((b2 as Array<string>).slice(0, 2), ["start", "done"])
          console.log(`  PASS  [${engine}] blockConcurrencyWhile blocks concurrent requests until init finishes`)

          // 2. DurableObjectId spec
          const idRes = yield* Effect.promise(() => fetch(`${bf.url}/id-check`).then((r) => r.text()))
          assert.equal(idRes, "ID_OK")
          console.log(`  PASS  [${engine}] DurableObjectId (idFromName, idFromString, newUniqueId, equals)`)

          // 3. KV rich types + list boundaries + transactions + rollback
          const kvRes = yield* Effect.promise(() => fetch(`${bf.url}/kv?id=kv1`).then((r) => r.text()))
          assert.equal(kvRes, "KV_SPEC_OK")
          console.log(`  PASS  [${engine}] KV rich types (Uint8Array/Date/Map/Set/BigInt), list(), tx rollback`)

          // 4. SQL API spec (.one() errors, .raw(), iterator, databaseSize)
          const sqlRes = yield* Effect.promise(() => fetch(`${bf.url}/sql?id=sql1`).then((r) => r.text()))
          assert.equal(sqlRes, "SQL_SPEC_OK")
          console.log(`  PASS  [${engine}] storage.sql.exec (.one() 0/1/many, .raw(), iterator, databaseSize)`)

          // 5. Durable Alarms: get/set/delete/replace/fire
          const armRes = yield* Effect.promise(() => fetch(`${bf.url}/alarm?id=al1`).then((r) => r.text()))
          assert.equal(armRes, "ALARM_ARMED")
          yield* Effect.sleep("100 millis")
          const countStr = yield* Effect.promise(() => fetch(`${bf.url}/alarm-count?id=al1`).then((r) => r.text()))
          assert.equal(Number(countStr), 1)
          console.log(`  PASS  [${engine}] Durable Alarms (setAlarm, deleteAlarm, replace, alarm() execution)`)

          // 6. WebSocket Hibernation tags, attachments & 20 concurrent WS clients
          const clients: Array<any> = []
          for (let i = 0; i < 20; i++) {
            const tag = i < 5 ? "vip" : "general"
            const ws = yield* Effect.promise(() =>
              connectWebSocket(`ws://127.0.0.1:${bf.port}/ws?id=room1&tag=${tag}`)
            )
            clients.push(ws)
          }
          yield* Effect.sleep("40 millis")

          const counts = (yield* Effect.promise(() =>
            fetch(`${bf.url}/ws-counts?id=room1`).then((r) => r.json())
          )) as any
          assert.equal(counts.all, 20)
          assert.equal(counts.vip, 5)
          assert.equal(counts.general, 15)

          // Send tag-targeted message to VIPs only
          const vipGot = new Promise<any>((resolve, reject) => {
            const t = setTimeout(() => reject(new Error("VIP WS msg timeout")), 2000)
            clients[0].onMessage((m: string) => {
              clearTimeout(t)
              resolve(JSON.parse(m))
            })
          })
          clients[0].send("vip:secret")
          const parsed = yield* Effect.promise(() => vipGot)
          assert.equal(parsed.from, "vip")
          assert.equal(parsed.text, "vip:secret")
          assert.deepEqual(parsed.tags, ["vip", "all"])

          for (const c of clients) c.close()
          console.log(`  PASS  [${engine}] WebSockets: 20 concurrent clients, getWebSockets(tag), getTags, attachments`)
        })
      )
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true })
    }
  })

const main = Effect.gen(function*() {
  console.log("\nRunning Cloudflare Durable Objects Spec Conformance Suite (SQLite + QuePaxa)...\n")
  yield* runForEngine("sqlite")
  yield* runForEngine("quepaxa")
  console.log("\nALL 12 Cloudflare DO Spec Conformance checks PASSED across BOTH engines!\n")
}).pipe(
  Effect.catchCause((cause) =>
    Effect.sync(() => {
      console.error("SPEC SUITE FAILED:\n", Cause.pretty(cause))
    }).pipe(Effect.andThen(Effect.fail(new Error("Spec suite failed"))))
  )
)

BeamRuntime.runMain(main)
