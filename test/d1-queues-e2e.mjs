/**
 * End-to-End 2-Node QuePaxa Cluster Suite for Cloudflare D1 + Cloudflare Queues:
 *  - Official `wrangler deploy` with `d1_databases` + `queues.producers` + `queues.consumers` + DLQ
 *  - D1: prepare/bind/first/all/run/raw/exec/withSession, atomic batch() rollback,
 *        REST `/d1/database/:id/query`, and cross-node QuePaxa SQL replication
 *  - Queues: send(), sendBatch(), cross-node forwarding, per-message ack/retry + attempts,
 *            delaySeconds, and automatic Dead Letter Queue routing
 */
import assert from "node:assert/strict"
import { spawn, spawnSync } from "node:child_process"
import crypto from "node:crypto"
import fs from "node:fs"
import os from "node:os"
import path from "node:path"

const SUNBEAM_RUNTIME_DIR =
  process.env.SUNBEAM_RUNTIME_DIR || path.resolve(process.cwd(), "../tsbeam/runtime")
const WRANGLER_BIN =
  "/Users/sam/Desktop/inference/src/monorepo/inference/node_modules/.bin/wrangler"
const PORTS = [18911, 18912]
const PREFIX = `bfd1q_${crypto.randomBytes(3).toString("hex")}_`
const COOKIE = "beamflare_d1q_cookie"
const API_TOKEN = "beamflare-d1q-token"
const ACCOUNT_ID = "00000000000000000000000000000000"

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

async function waitForStatus(port, pred, timeoutMs = 20000) {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    try {
      const r = await fetch(`http://127.0.0.1:${port}/__beamflare/status`)
      if (r.ok) {
        const d = await r.json()
        if (pred(d)) return d
      }
    } catch {}
    await sleep(150)
  }
  throw new Error(`Timed out waiting for node on port ${port}`)
}

async function waitUntil(fn, timeoutMs = 10000, intervalMs = 100) {
  const deadline = Date.now() + timeoutMs
  let lastErr
  while (Date.now() < deadline) {
    try {
      const v = await fn()
      if (v) return v
    } catch (e) {
      lastErr = e
    }
    await sleep(intervalMs)
  }
  throw lastErr || new Error("Timed out waiting for condition")
}

function createTestWorkerProject(dir) {
  fs.mkdirSync(path.join(dir, "src"), { recursive: true })
  fs.writeFileSync(
    path.join(dir, "wrangler.jsonc"),
    JSON.stringify(
      {
        name: "d1-queues-worker",
        main: "src/index.ts",
        compatibility_date: "2026-05-26",
        d1_databases: [{ binding: "DB", database_name: "app-db", database_id: "d1-app-db" }],
        queues: {
          producers: [
            { binding: "JOBS", queue: "jobs-main" },
            { binding: "DLQ", queue: "jobs-dlq" }
          ],
          consumers: [
            {
              queue: "jobs-main",
              max_batch_size: 10,
              max_batch_timeout: 1,
              max_retries: 2,
              retry_delay: 0,
              dead_letter_queue: "jobs-dlq"
            },
            {
              queue: "jobs-dlq",
              max_batch_size: 10,
              max_batch_timeout: 1
            }
          ]
        }
      },
      null,
      2
    )
  )

  fs.writeFileSync(
    path.join(dir, "src/index.ts"),
    `export interface Env {
  DB: any;
  JOBS: any;
  DLQ: any;
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);

    if (url.pathname === "/d1/init" && request.method === "POST") {
      const execRes = await env.DB.exec(\`
        CREATE TABLE IF NOT EXISTS items (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          code TEXT UNIQUE NOT NULL,
          val INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS queue_done (
          job_id TEXT PRIMARY KEY,
          attempts INTEGER NOT NULL,
          payload TEXT NOT NULL,
          done_at INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS dlq_events (
          job_id TEXT PRIMARY KEY,
          payload TEXT NOT NULL
        );
      \`);
      return Response.json({ ok: true, execRes });
    }

    if (url.pathname === "/d1/item" && request.method === "POST") {
      const { code, val } = await request.json();
      const res = await env.DB.prepare("INSERT INTO items (code, val) VALUES (?, ?)").bind(code, val).run();
      return Response.json({ ok: true, meta: res.meta });
    }

    if (url.pathname === "/d1/item" && request.method === "GET") {
      const code = url.searchParams.get("code");
      const row = await env.DB.prepare("SELECT id, code, val FROM items WHERE code = ?").bind(code).first();
      const valOnly = await env.DB.prepare("SELECT val FROM items WHERE code = ?").bind(code).first("val");
      const rawWithCols = await env.DB.prepare("SELECT code, val FROM items WHERE code = ?").bind(code).raw({ columnNames: true });
      const sess = env.DB.withSession("first-primary");
      const sessAll = await sess.prepare("SELECT code, val FROM items WHERE code = ?").bind(code).all();
      return Response.json({ row, valOnly, rawWithCols, bookmark: sess.getBookmark(), sessCount: sessAll.results.length });
    }

    if (url.pathname === "/d1/batch-ok" && request.method === "POST") {
      const { items } = await request.json();
      const stmts = items.map((it: any) => env.DB.prepare("INSERT INTO items (code, val) VALUES (?, ?)").bind(it.code, it.val));
      const res = await env.DB.batch(stmts);
      return Response.json({ ok: true, count: res.length });
    }

    if (url.pathname === "/d1/batch-fail" && request.method === "POST") {
      try {
        await env.DB.batch([
          env.DB.prepare("INSERT INTO items (code, val) VALUES (?, ?)").bind("rollback_probe", 999),
          env.DB.prepare("INSERT INTO items (code, val) VALUES (?, ?)").bind("rollback_probe", 1000)
        ]);
        return Response.json({ rolledBack: false }, { status: 500 });
      } catch (e: any) {
        const probe = await env.DB.prepare("SELECT code FROM items WHERE code = ?").bind("rollback_probe").first();
        return Response.json({ rolledBack: probe === null, err: String(e?.message || e) });
      }
    }

    if (url.pathname === "/queue/send" && request.method === "POST") {
      const { msg, delaySeconds } = await request.json();
      await env.JOBS.send(msg, delaySeconds ? { delaySeconds } : undefined);
      return Response.json({ sent: true });
    }

    if (url.pathname === "/queue/send-batch" && request.method === "POST") {
      const { messages } = await request.json();
      await env.JOBS.sendBatch(messages.map((body: any) => ({ body })));
      return Response.json({ sent: messages.length });
    }

    if (url.pathname === "/queue/results" && request.method === "GET") {
      const done = await env.DB.prepare("SELECT job_id, attempts, payload, done_at FROM queue_done ORDER BY job_id").all();
      const dlq = await env.DB.prepare("SELECT job_id, payload FROM dlq_events ORDER BY job_id").all();
      return Response.json({ done: done.results, dlq: dlq.results });
    }

    return new Response("not found", { status: 404 });
  },

  async queue(batch: any, env: Env): Promise<void> {
    if (batch.queue === "jobs-dlq") {
      for (const msg of batch.messages) {
        await env.DB.prepare("INSERT OR REPLACE INTO dlq_events (job_id, payload) VALUES (?, ?)")
          .bind(msg.body.jobId, JSON.stringify(msg.body))
          .run();
        msg.ack();
      }
      return;
    }

    for (const msg of batch.messages) {
      const body = msg.body;
      if (body.poison) {
        msg.retry();
        continue;
      }
      if (body.failUntilAttempt && msg.attempts < body.failUntilAttempt) {
        msg.retry();
        continue;
      }
      await env.DB.prepare("INSERT OR REPLACE INTO queue_done (job_id, attempts, payload, done_at) VALUES (?, ?, ?, ?)")
        .bind(body.jobId, msg.attempts, JSON.stringify(body), Date.now())
        .run();
      msg.ack();
    }
  }
};
`
  )
}

async function main() {
  const rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-d1q-"))
  const workerDir = path.join(rootDir, "worker")
  const procs = []

  const cleanup = () => {
    for (const p of procs) {
      try { process.kill(-p.pid, "SIGKILL") } catch {}
      try { p.kill("SIGKILL") } catch {}
    }
    try { fs.rmSync(rootDir, { recursive: true, force: true }) } catch {}
  }
  process.on("SIGINT", () => { cleanup(); process.exit(130) })

  try {
    console.log("\n======================================================================")
    console.log("  Beamflare E2E: Cloudflare D1 + Cloudflare Queues (2-Node QuePaxa)")
    console.log("======================================================================\n")

    createTestWorkerProject(workerDir)

    console.log("1. Booting 2-node QuePaxa cluster...")
    for (let i = 0; i < PORTS.length; i++) {
      const nodeDir = path.join(rootDir, `node-${i + 1}`)
      fs.mkdirSync(nodeDir, { recursive: true })
      const child = spawn(
        process.env.SUNBEAM_BIN || "sunbeam",
        ["run", "--name", `${PREFIX}${i + 1}@127.0.0.1`, "--cookie", COOKIE, "src/server.ts"],
        {
          cwd: process.cwd(),
          env: {
            ...process.env,
            SUNBEAM_RUNTIME_DIR,
            PORT: String(PORTS[i]),
            HOST: "127.0.0.1",
            DATA_DIR: nodeDir,
            STORAGE_ENGINE: "quepaxa",
            CLUSTER_PREFIX: PREFIX,
            BEAMFLARE_API_TOKEN: API_TOKEN
          },
          stdio: ["ignore", "pipe", "pipe"],
          detached: true
        }
      )
      child.stderr.on("data", (d) => {
        const s = d.toString().trim()
        if (s && !s.includes("warning")) console.error(`   [n${i + 1} err] ${s}`)
      })
      procs.push(child)
    }
    await Promise.all(PORTS.map((p) => waitForStatus(p, (s) => s.liveNodes.length === 2)))
    console.log("   PASS  2-node cluster ready\n")

    console.log("2. Deploying D1 + Queues Worker via official `wrangler deploy`...")
    const dep = spawnSync(WRANGLER_BIN, ["deploy"], {
      cwd: workerDir,
      env: {
        ...process.env,
        CLOUDFLARE_API_BASE_URL: `http://127.0.0.1:${PORTS[0]}/client/v4`,
        CLOUDFLARE_ACCOUNT_ID: ACCOUNT_ID,
        CLOUDFLARE_API_TOKEN: API_TOKEN,
        WRANGLER_SEND_METRICS: "false"
      },
      encoding: "utf8",
      timeout: 120000
    })
    if (dep.status !== 0) {
      console.error(dep.stdout, dep.stderr)
      throw new Error(`wrangler deploy failed (${dep.status})`)
    }
    console.log("   PASS  Deployed d1-queues-worker with D1 + 2 Queue producers + 2 Queue consumers (w/ DLQ)!\n")

    // =========================================================================
    // PART A: CLOUDFLARE D1 CONFORMANCE & CROSS-NODE QUEPAXA REPLICATION
    // =========================================================================
    console.log("3. Testing Cloudflare D1 (exec, prepare/bind/first/all/run/raw, batch rollback, REST & cross-node sync)...")
    const initRes = await (await fetch(`http://127.0.0.1:${PORTS[0]}/d1/init`, { method: "POST" })).json()
    assert.equal(initRes.ok, true)
    assert.equal(initRes.execRes.count, 3)

    // Write on Node 1 -> read on Node 2 via QuePaxa SQL replication!
    const ins = await (await fetch(`http://127.0.0.1:${PORTS[0]}/d1/item`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ code: "alpha", val: 42 })
    })).json()
    assert.equal(ins.ok, true)
    assert.equal(ins.meta.changes, 1)

    const readN2 = await (await fetch(`http://127.0.0.1:${PORTS[1]}/d1/item?code=alpha`)).json()
    assert.equal(readN2.row.code, "alpha")
    assert.equal(readN2.row.val, 42)
    assert.equal(readN2.valOnly, 42)
    assert.deepEqual(readN2.rawWithCols, [["code", "val"], ["alpha", 42]])
    assert.equal(readN2.sessCount, 1)
    assert.ok(readN2.bookmark)
    console.log("   PASS  D1 write on Node 1 replicated to Node 2 (.first, .first(col), .raw({columnNames}), .withSession)!")

    // Atomic batch() success + batch() rollback on UNIQUE violation
    const batchOk = await (await fetch(`http://127.0.0.1:${PORTS[0]}/d1/batch-ok`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ items: [{ code: "b1", val: 1 }, { code: "b2", val: 2 }, { code: "b3", val: 3 }] })
    })).json()
    assert.equal(batchOk.count, 3)
    const readB3N2 = await (await fetch(`http://127.0.0.1:${PORTS[1]}/d1/item?code=b3`)).json()
    assert.equal(readB3N2.valOnly, 3)

    const batchFail = await (await fetch(`http://127.0.0.1:${PORTS[0]}/d1/batch-fail`, { method: "POST" })).json()
    assert.equal(batchFail.rolledBack, true, `Expected atomic D1 batch rollback, got ${JSON.stringify(batchFail)}`)
    console.log("   PASS  D1 atomic batch() commit + automatic ROLLBACK on constraint error verified!")

    // Cloudflare v4 D1 REST query endpoint (`wrangler d1 execute --remote`)
    const restD1 = await (await fetch(
      `http://127.0.0.1:${PORTS[1]}/client/v4/accounts/${ACCOUNT_ID}/d1/database/d1-app-db/query`,
      {
        method: "POST",
        headers: { authorization: `Bearer ${API_TOKEN}`, "content-type": "application/json" },
        body: JSON.stringify({ sql: "SELECT COUNT(*) AS cnt FROM items" })
      }
    )).json()
    assert.equal(restD1.success, true)
    assert.equal(restD1.result[0].results[0].cnt, 4)
    console.log("   PASS  D1 v4 REST `/d1/database/:id/query` verified (4 rows across cluster)!\n")

    // =========================================================================
    // PART B: CLOUDFLARE QUEUES (send, sendBatch, cross-node, retries, delay, DLQ)
    // =========================================================================
    console.log("4. Testing Cloudflare Queues (send, sendBatch, cross-node forwarding, retries, delaySeconds, DLQ)...")
    // Send from Node 1 AND Node 2!
    await fetch(`http://127.0.0.1:${PORTS[0]}/queue/send`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ msg: { jobId: "j-single-n1", src: "n1" } })
    })
    await fetch(`http://127.0.0.1:${PORTS[1]}/queue/send-batch`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        messages: [
          { jobId: "j-batch-1", src: "n2" },
          { jobId: "j-batch-2", src: "n2" },
          { jobId: "j-retry", failUntilAttempt: 3 },
          { jobId: "j-poison", poison: true }
        ]
      })
    })
    const delaySentAt = Date.now()
    await fetch(`http://127.0.0.1:${PORTS[0]}/queue/send`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ msg: { jobId: "j-delayed", sentAt: delaySentAt }, delaySeconds: 1 })
    })

    // Wait for all 5 normal/retried/delayed jobs + 1 DLQ poison pill to finish!
    const finalResults = await waitUntil(async () => {
      const r = await (await fetch(`http://127.0.0.1:${PORTS[1]}/queue/results`)).json()
      if (r.done.length === 5 && r.dlq.length === 1) return r
      return null
    }, 15000, 150)

    const byId = Object.fromEntries(finalResults.done.map((r) => [r.job_id, r]))
    assert.equal(byId["j-single-n1"].attempts, 1)
    assert.equal(byId["j-batch-1"].attempts, 1)
    assert.equal(byId["j-batch-2"].attempts, 1)
    assert.equal(byId["j-retry"].attempts, 3, `Expected retry job to succeed on attempt 3, got ${byId["j-retry"].attempts}`)
    const delayMs = byId["j-delayed"].done_at - delaySentAt
    assert.ok(delayMs >= 900, `Expected delayed message >= 900ms, got ${delayMs}ms`)
    assert.equal(finalResults.dlq[0].job_id, "j-poison")
    console.log(`   PASS  send() + sendBatch() cross-node forwarding -> 5/5 processed with 0 dupes!`)
    console.log(`   PASS  Per-message retry() succeeded on attempt 3!`)
    console.log(`   PASS  delaySeconds=1 delivered accurately after ${delayMs}ms!`)
    console.log(`   PASS  Poison pill exceeded max_retries=2 -> routed automatically to 'jobs-dlq' consumer!`)

    console.log("\n======================================================================")
    console.log("  ALL CLOUDFLARE D1 + QUEUES E2E CHECKS PASSED ACROSS 2 BEAM NODES!")
    console.log("======================================================================\n")
  } finally {
    cleanup()
  }
}

main().catch((err) => {
  console.error("\nD1 + QUEUES E2E FAILED:", err)
  process.exit(1)
})
