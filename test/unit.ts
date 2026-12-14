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
  type DurableObjectState,
  type WorkerHandler
} from "../src/index"
// Real upstream Cloudflare repos!
import helloWorldWorker, { MyDurableObject } from "../examples/cloudflare-hello-world-do/src/index"
// @ts-expect-error — real upstream cloudflare/workers-chat-demo JS module
import chatWorker, { ChatRoom, RateLimiter } from "../examples/cloudflare-chat-demo/src/chat.mjs"
import meshWorker, {
  DistributedCounter,
  TaskQueueObject
} from "../examples/distributed-task-mesh/worker"

interface TestResult {
  readonly name: string
  readonly passed: boolean
  readonly ms: number
  readonly error?: unknown
}

const runTest = (name: string, effect: Effect.Effect<void, any, never>): Effect.Effect<TestResult> =>
  Effect.gen(function*() {
    const t0 = Date.now()
    const res = yield* effect.pipe(
      Effect.map(() => ({ name, passed: true, ms: Date.now() - t0 } as TestResult)),
      Effect.catchCause((cause) =>
        Effect.succeed({ name, passed: false, ms: Date.now() - t0, error: cause } as TestResult)
      )
    )
    if (res.passed) console.log(`  PASS  ${name} (${res.ms}ms)`)
    else console.error(`  FAIL  ${name} (${res.ms}ms):\n${Cause.pretty(res.error as any)}`)
    return res
  })

const waitForMessage = (
  ws: { onMessage: (cb: (m: string) => void) => void },
  predicate: (parsed: any) => boolean,
  timeoutMs = 3000
): Promise<any> =>
  new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("Timed out waiting for WebSocket message")), timeoutMs)
    ws.onMessage((raw) => {
      try {
        const parsed = JSON.parse(raw)
        if (predicate(parsed)) {
          clearTimeout(timer)
          resolve(parsed)
        }
      } catch {}
    })
  })

// Custom DO testing KV + SQLite + transactions + blockConcurrencyWhile
class StorageTester extends DurableObject<any> {
  ready = false
  constructor(ctx: DurableObjectState, env: any) {
    super(ctx, env)
    void this.ctx.blockConcurrencyWhile(async () => {
      await this.ctx.storage.put("booted", true)
      this.ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY, body TEXT)")
      this.ready = true
    })
  }

  async runSuite() {
    assert.equal(this.ready, true)
    assert.equal(await this.ctx.storage.get("booted"), true)

    // KV put / get / list (prefix, reverse, limit) / delete
    await this.ctx.storage.put({ "msg:01": "alpha", "msg:02": "beta", "msg:03": "gamma", "other:1": "x" })
    const batch = await this.ctx.storage.get(["msg:01", "msg:03", "missing"])
    assert.equal(batch.size, 2)
    assert.equal(batch.get("msg:01"), "alpha")

    const listed = await this.ctx.storage.list({ prefix: "msg:", reverse: true, limit: 2 })
    assert.deepEqual([...listed.keys()], ["msg:03", "msg:02"])

    // Transaction rollback
    await this.ctx.storage.transaction(async (txn) => {
      await txn.put("rolled_back", "nope")
      txn.rollback()
    })
    assert.equal(await this.ctx.storage.get("rolled_back"), undefined)

    // SQLite exec + .toArray() + .one() + .raw()
    this.ctx.storage.sql.exec("INSERT INTO notes (body) VALUES (?)", "first")
    this.ctx.storage.sql.exec("INSERT INTO notes (body) VALUES (?)", "second")
    const rows = this.ctx.storage.sql.exec<{ id: number; body: string }>("SELECT id, body FROM notes ORDER BY id").toArray()
    assert.equal(rows.length, 2)
    assert.equal(rows[1].body, "second")

    const one = this.ctx.storage.sql.exec<{ c: number }>("SELECT COUNT(*) as c FROM notes").one()
    assert.equal(Number(one.c), 2)

    return "STORAGE_OK"
  }
}

const storageWorker: WorkerHandler<any> = {
  async fetch(_req, env) {
    const stub = env.TESTER.getByName("main")
    const out = await stub.runSuite()
    return new Response(out)
  }
}

const tests: ReadonlyArray<readonly [string, Effect.Effect<void, any, never>]> = [
  [
    "Upstream Cloudflare #1: cloudflare/templates/hello-world-do-template (unmodified SQLite + RPC)",
    Effect.scoped(
      Effect.gen(function*() {
        const bf = yield* start({
          port: 0,
          worker: helloWorldWorker,
          durableObjects: [
            { name: "MY_DURABLE_OBJECT", className: "MyDurableObject", constructor: MyDurableObject }
          ]
        })
        const res = yield* Effect.promise(() => fetch(`${bf.url}/hello`))
        assert.equal(res.status, 200)
        assert.equal(yield* Effect.promise(() => res.text()), "Hello, World!")
      })
    )
  ],

  [
    "Upstream Cloudflare #2: cloudflare/workers-chat-demo (WebSockets + Hibernation + RateLimiter DO + HTML UI)",
    Effect.gen(function*() {
      const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-chat-"))
      try {
        yield* Effect.scoped(
          Effect.gen(function*() {
            const bf = yield* start({
              port: 0,
              dataDir: tmpDir,
              worker: chatWorker,
              durableObjects: [
                { name: "rooms", className: "ChatRoom", constructor: ChatRoom },
                { name: "limiters", className: "RateLimiter", constructor: RateLimiter }
              ]
            })

          // 1. Serves Cloudflare's chat.html at GET /
          const htmlRes = yield* Effect.promise(() => fetch(`${bf.url}/`))
          assert.equal(htmlRes.status, 200)
          const html = yield* Effect.promise(() => htmlRes.text())
          assert.equal(html.includes("Cloudflare Workers Durable Objects"), true)

          // 2. Creates a private room via POST /api/room (newUniqueId)
          const roomRes = yield* Effect.promise(() => fetch(`${bf.url}/api/room`, { method: "POST" }))
          assert.equal(roomRes.status, 200)
          const roomId = yield* Effect.promise(() => roomRes.text())
          assert.match(roomId, /^[0-9a-f]{64}$/)

          // 3. Connect two real RFC 6455 WebSocket clients (Alice & Bob) to the SAME ChatRoom DO!
          const wsUrl = `ws://127.0.0.1:${bf.port}/api/room/${roomId}/websocket`
          const alice = yield* Effect.promise(() => connectWebSocket(wsUrl, { "CF-Connecting-IP": "10.0.0.1" }))
          const bob = yield* Effect.promise(() => connectWebSocket(wsUrl, { "CF-Connecting-IP": "10.0.0.2" }))

          const aliceReadyP = waitForMessage(alice, (m) => m.ready === true)
          alice.send(JSON.stringify({ name: "Alice" }))
          yield* Effect.promise(() => aliceReadyP)

          const bobReadyP = waitForMessage(bob, (m) => m.ready === true)
          bob.send(JSON.stringify({ name: "Bob" }))
          yield* Effect.promise(() => bobReadyP)

          // Allow RateLimiter DO cooldown RPC to complete before sending chat message
          yield* Effect.sleep("30 millis")

          // Alice sends a chat message -> ChatRoom persists to SQLite KV & broadcasts to Bob!
          const bobGotChatP = waitForMessage(bob, (m) => m.name === "Alice" && m.message === "hello from beamflare!")
          alice.send(JSON.stringify({ message: "hello from beamflare!" }))
          const chatMsg = yield* Effect.promise(() => bobGotChatP)
          assert.equal(chatMsg.message, "hello from beamflare!")

          // Upstream chat.mjs calls `this.broadcast(dataStr)` BEFORE `await this.storage.put(key, dataStr)`;
          // yield briefly so the post-broadcast SQLite write commits before Carol queries backlog.
          yield* Effect.sleep("10 millis")

          // 4. Connect a 3rd client (Carol) -> receives persisted chat backlog from storage.list()!
          const carol = yield* Effect.promise(() => connectWebSocket(wsUrl, { "CF-Connecting-IP": "10.0.0.3" }))
          const carolGotBacklogP = waitForMessage(carol, (m) => m.name === "Alice" && m.message === "hello from beamflare!")
          carol.send(JSON.stringify({ name: "Carol" }))
          const backlogMsg = yield* Effect.promise(() => carolGotBacklogP)
          assert.equal(backlogMsg.message, "hello from beamflare!")

            alice.close()
            bob.close()
            carol.close()
          })
        )
      } finally {
        try { fs.rmSync(tmpDir, { recursive: true, force: true }) } catch {}
      }
    })
  ],

  [
    "DurableObjectStorage: KV, list(prefix/reverse/limit), transaction rollback, SQLite sql.exec, blockConcurrencyWhile",
    Effect.scoped(
      Effect.gen(function*() {
        const bf = yield* start({
          port: 0,
          worker: storageWorker,
          durableObjects: [{ name: "TESTER", className: "StorageTester", constructor: StorageTester }]
        })
        const res = yield* Effect.promise(() => fetch(`${bf.url}/`))
        assert.equal(res.status, 200)
        assert.equal(yield* Effect.promise(() => res.text()), "STORAGE_OK")
      })
    )
  ],

  [
    "QuePaxa + ETS + DETS storage engine: KV, ordered list, transactions, SQLite replay, and DETS durability across restart",
    Effect.gen(function*() {
      const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-quepaxa-"))
      try {
        yield* Effect.scoped(
          Effect.gen(function*() {
            const bf = yield* start({
              port: 0,
              dataDir: tmpDir,
              storageEngine: "quepaxa",
              worker: storageWorker,
              durableObjects: [{ name: "TESTER", className: "StorageTester", constructor: StorageTester }]
            })
            const res = yield* Effect.promise(() => fetch(`${bf.url}/`))
            assert.equal(res.status, 200)
            assert.equal(yield* Effect.promise(() => res.text()), "STORAGE_OK")
            const status = bf.getStatus() as any
            assert.equal(status.storageEngine, "quepaxa")
            assert.equal(status.quepaxa.lastSlot > 0, true)
          })
        )
        // Reopen DETS log on fresh boot and verify persisted slots survived
        yield* Effect.scoped(
          Effect.gen(function*() {
            const bf = yield* start({
              port: 0,
              dataDir: tmpDir,
              storageEngine: "quepaxa",
              worker: meshWorker,
              durableObjects: [
                { name: "COUNTERS", className: "DistributedCounter", constructor: DistributedCounter },
                { name: "TASKS", className: "TaskQueueObject", constructor: TaskQueueObject },
                { name: "rooms", className: "ChatRoom", constructor: ChatRoom },
                { name: "limiters", className: "RateLimiter", constructor: RateLimiter }
              ]
            })
            const status = bf.getStatus() as any
            assert.equal(status.quepaxa.lastSlot > 0, true)
          })
        )
      } finally {
        fs.rmSync(tmpDir, { recursive: true, force: true })
      }
    })
  ],

  [
    "Durable Alarms + Persistent SQLite across node restart (TaskQueueObject)",
    Effect.gen(function*() {
      const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-alarm-"))
      try {
        // Node run #1: enqueue 2 jobs with 35ms alarm, wait for alarm() to process them
        yield* Effect.scoped(
          Effect.gen(function*() {
            const bf = yield* start({
              port: 0,
              dataDir: tmpDir,
              worker: meshWorker,
              durableObjects: [
                { name: "COUNTERS", className: "DistributedCounter", constructor: DistributedCounter },
                { name: "TASKS", className: "TaskQueueObject", constructor: TaskQueueObject },
                { name: "rooms", className: "ChatRoom", constructor: ChatRoom },
                { name: "limiters", className: "RateLimiter", constructor: RateLimiter }
              ]
            })

            const r1 = yield* Effect.promise(() =>
              fetch(`${bf.url}/tasks/billing/enqueue`, {
                method: "POST",
                headers: { "content-type": "application/json" },
                body: JSON.stringify({ payload: "invoice-1", delayMs: 35 })
              })
            )
            assert.equal(r1.status, 200)

            const r2 = yield* Effect.promise(() =>
              fetch(`${bf.url}/tasks/billing/enqueue`, {
                method: "POST",
                headers: { "content-type": "application/json" },
                body: JSON.stringify({ payload: "invoice-2", delayMs: 35 })
              })
            )
            assert.equal(r2.status, 200)

            yield* Effect.sleep("120 millis")

            const listRes = yield* Effect.promise(() => fetch(`${bf.url}/tasks/billing`))
            const data = (yield* Effect.promise(() => listRes.json())) as any
            assert.equal(data.jobs.length, 2)
            assert.equal(data.jobs[0].status, "done")
            assert.equal(data.jobs[1].status, "done")
            assert.equal(data.alarmRuns >= 1, true)
          })
        )

        // Node run #2: fresh runtime instance reads persisted SQLite state cleanly!
        yield* Effect.scoped(
          Effect.gen(function*() {
            const bf = yield* start({
              port: 0,
              dataDir: tmpDir,
              worker: meshWorker,
              durableObjects: [
                { name: "COUNTERS", className: "DistributedCounter", constructor: DistributedCounter },
                { name: "TASKS", className: "TaskQueueObject", constructor: TaskQueueObject },
                { name: "rooms", className: "ChatRoom", constructor: ChatRoom },
                { name: "limiters", className: "RateLimiter", constructor: RateLimiter }
              ]
            })
            const listRes = yield* Effect.promise(() => fetch(`${bf.url}/tasks/billing`))
            const data = (yield* Effect.promise(() => listRes.json())) as any
            assert.equal(data.jobs.length, 2)
            assert.equal(data.jobs[0].payload, "invoice-1")
            assert.equal(data.alarmRuns >= 1, true)
          })
        )
      } finally {
        fs.rmSync(tmpDir, { recursive: true, force: true })
      }
    })
  ]
]

const main = Effect.gen(function*() {
  console.log(`\nRunning beamflare unit & upstream Cloudflare DO suite (${tests.length} tests)...\n`)
  const results: Array<TestResult> = []
  for (const [name, eff] of tests) {
    results.push(yield* runTest(name, eff))
  }
  const passed = results.filter((r) => r.passed).length
  const failed = results.length - passed
  console.log(`\nResults: ${passed}/${results.length} passed, ${failed} failed.\n`)
  if (failed > 0) {
    return yield* Effect.fail(new Error(`${failed} test(s) failed`))
  }
})

BeamRuntime.runMain(main)
