/**
 * Head-to-Head Performance Benchmark: beamflare (Wave 20 OTP 29) vs Cloudflare workerd (`wrangler dev`)
 * on Cloudflare D1 (point reads, range scans, writes, atomic batches) & Cloudflare Queues
 * (send(), sendBatch(), and end-to-end producer->consumer->D1 drain throughput).
 */
import { spawn, spawnSync } from "node:child_process"
import crypto from "node:crypto"
import fs from "node:fs"
import http from "node:http"
import os from "node:os"
import path from "node:path"

const SUNBEAM_RUNTIME_DIR =
  process.env.SUNBEAM_RUNTIME_DIR || path.resolve(process.cwd(), "../tsbeam/runtime")
const WRANGLER_BIN =
  "/Users/sam/Desktop/inference/src/monorepo/inference/node_modules/.bin/wrangler"

const BF_SQLITE_PORT = 18921
const BF_QP_PORT = 18923
const WD_PORT = 18922
const API_TOKEN = "bench-d1q-token"
const ACCOUNT_ID = "00000000000000000000000000000000"

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

async function waitForHttp(url, timeoutMs = 45000) {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    try {
      const r = await fetch(url)
      if (r.status === 200) {
        await r.text()
        return
      }
    } catch {}
    await sleep(250)
  }
  throw new Error(`Timed out waiting for ${url}`)
}

const keepAliveAgent = new http.Agent({ keepAlive: true, maxSockets: 64 })

function httpReq(port, reqPath, method = "GET", body = null) {
  return new Promise((resolve) => {
    const t0 = performance.now()
    const headers = body
      ? { "content-type": "application/json", "content-length": Buffer.byteLength(body) }
      : {}
    const req = http.request(
      { hostname: "127.0.0.1", port, path: reqPath, method, headers, agent: keepAliveAgent },
      (res) => {
        res.resume()
        res.on("end", () => resolve({ status: res.statusCode || 0, ms: performance.now() - t0 }))
      }
    )
    req.on("error", () => resolve({ status: 0, ms: performance.now() - t0 }))
    if (body) req.end(body)
    else req.end()
  })
}

async function bench(port, reqPath, { total, conc, method = "GET", makeBody = null }) {
  const lat = []
  let ok = 0, err = 0, next = 0
  const t0 = performance.now()
  await Promise.all(
    Array.from({ length: conc }, async () => {
      while (next < total) {
        const idx = next++
        const body = makeBody ? JSON.stringify(makeBody(idx)) : null
        const r = await httpReq(port, reqPath, method, body)
        if (r.status === 200) ok++
        else err++
        lat.push(r.ms)
      }
    })
  )
  const sec = (performance.now() - t0) / 1000
  lat.sort((a, b) => a - b)
  const pct = (p) => Number(lat[Math.min(lat.length - 1, Math.floor((p / 100) * lat.length))].toFixed(2))
  return { ok, total, err, rps: Number((total / sec).toFixed(1)), p50: pct(50), p95: pct(95), elapsedMs: Math.round(sec * 1000) }
}

function createBenchWorker(dir) {
  fs.mkdirSync(path.join(dir, "src"), { recursive: true })
  fs.writeFileSync(
    path.join(dir, "wrangler.jsonc"),
    JSON.stringify({
      name: "d1q-bench-worker",
      main: "src/index.ts",
      compatibility_date: "2026-05-26",
      d1_databases: [{ binding: "DB", database_name: "bench-db", database_id: "bench-d1-db" }],
      queues: {
        producers: [{ binding: "Q", queue: "bench-q" }],
        consumers: [{ queue: "bench-q", max_batch_size: 25, max_batch_timeout: 1 }]
      }
    })
  )
  fs.writeFileSync(
    path.join(dir, "src/index.ts"),
    `export default {
  async fetch(request: Request, env: any): Promise<Response> {
    const url = new URL(request.url);

    if (url.pathname === "/init") {
      await env.DB.prepare("CREATE TABLE IF NOT EXISTS kv_rows (id INTEGER PRIMARY KEY, k TEXT UNIQUE, v TEXT)").run();
      await env.DB.prepare("CREATE TABLE IF NOT EXISTS q_sink (id TEXT PRIMARY KEY, val INTEGER)").run();
      const stmts = [];
      for (let i = 0; i < 200; i++) {
        stmts.push(env.DB.prepare("INSERT OR REPLACE INTO kv_rows (id, k, v) VALUES (?, ?, ?)").bind(i, "key-" + i, "val-" + i));
      }
      await env.DB.batch(stmts);
      return Response.json({ ok: true });
    }

    if (url.pathname === "/d1/read") {
      const id = Number(url.searchParams.get("id") || "42");
      const row = await env.DB.prepare("SELECT id, k, v FROM kv_rows WHERE id = ?").bind(id).first();
      return Response.json(row);
    }

    if (url.pathname === "/d1/scan") {
      const res = await env.DB.prepare("SELECT id, k, v FROM kv_rows WHERE id < ? ORDER BY id LIMIT 50").bind(100).all();
      return Response.json({ n: res.results.length });
    }

    if (url.pathname === "/d1/write") {
      const { k, v } = await request.json();
      await env.DB.prepare("INSERT OR REPLACE INTO kv_rows (k, v) VALUES (?, ?)").bind(k, v).run();
      return Response.json({ ok: true });
    }

    if (url.pathname === "/d1/batch") {
      const { items } = await request.json();
      await env.DB.batch(
        items.map((it: any) => env.DB.prepare("INSERT OR REPLACE INTO kv_rows (k, v) VALUES (?, ?)").bind(it.k, it.v))
      );
      return Response.json({ ok: true });
    }

    if (url.pathname === "/q/send") {
      const msg = await request.json();
      await env.Q.send(msg);
      return Response.json({ ok: true });
    }

    if (url.pathname === "/q/send-batch") {
      const { messages } = await request.json();
      await env.Q.sendBatch(messages.map((body: any) => ({ body })));
      return Response.json({ ok: true });
    }

    if (url.pathname === "/q/count") {
      const row = await env.DB.prepare("SELECT COUNT(*) AS cnt FROM q_sink").first();
      return Response.json({ cnt: Number(row?.cnt ?? 0) });
    }

    return new Response("ok");
  },

  async queue(batch: any, env: any): Promise<void> {
    if (batch.messages.length === 0) return;
    await env.DB.batch(
      batch.messages.map((m: any) =>
        env.DB.prepare("INSERT OR REPLACE INTO q_sink (id, val) VALUES (?, ?)").bind(m.body.id, m.body.val)
      )
    );
    batch.ackAll();
  }
};
`
  )
}

async function waitForQueueDrain(port, expected, timeoutMs = 20000) {
  const t0 = performance.now()
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    const r = await (await fetch(`http://127.0.0.1:${port}/q/count`)).json()
    if (r.cnt >= expected) return { cnt: r.cnt, drainMs: Math.round(performance.now() - t0) }
    await sleep(5)
  }
  const r = await (await fetch(`http://127.0.0.1:${port}/q/count`)).json()
  return { cnt: r.cnt, drainMs: -1 }
}

async function main() {
  const rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-d1q-bench-"))
  const workerDir = path.join(rootDir, "worker")
  const bfSqlDataDir = path.join(rootDir, "bf-sqlite-data")
  const bfQpDataDir = path.join(rootDir, "bf-qp-data")
  fs.mkdirSync(bfSqlDataDir, { recursive: true })
  fs.mkdirSync(bfQpDataDir, { recursive: true })
  createBenchWorker(workerDir)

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
    console.log("  Head-to-Head Benchmark: beamflare (Wave 20 OTP 29) vs workerd")
    console.log("  Workloads: Cloudflare D1 + Cloudflare Queues (Producer -> Consumer -> D1)")
    console.log("======================================================================\n")

    // 1a. Start beamflare (sqlite engine — apples-to-apples with single-node workerd)
    const bfSql = spawn(
      process.env.SUNBEAM_BIN || "sunbeam",
      ["run", "--name", `bfsql_${crypto.randomBytes(2).toString("hex")}@127.0.0.1`, "--cookie", "bfbench", "src/server.ts"],
      {
        cwd: process.cwd(),
        env: {
          ...process.env,
          SUNBEAM_RUNTIME_DIR,
          PORT: String(BF_SQLITE_PORT),
          HOST: "127.0.0.1",
          DATA_DIR: bfSqlDataDir,
          STORAGE_ENGINE: "sqlite",
          BEAMFLARE_API_TOKEN: API_TOKEN
        },
        stdio: ["ignore", "pipe", "pipe"],
        detached: true
      }
    )
    procs.push(bfSql)

    // 1b. Start beamflare (quepaxa consensus engine)
    const bfQp = spawn(
      process.env.SUNBEAM_BIN || "sunbeam",
      ["run", "--name", `bfqp_${crypto.randomBytes(2).toString("hex")}@127.0.0.1`, "--cookie", "bfbench", "src/server.ts"],
      {
        cwd: process.cwd(),
        env: {
          ...process.env,
          SUNBEAM_RUNTIME_DIR,
          PORT: String(BF_QP_PORT),
          HOST: "127.0.0.1",
          DATA_DIR: bfQpDataDir,
          STORAGE_ENGINE: "quepaxa",
          BEAMFLARE_API_TOKEN: API_TOKEN
        },
        stdio: ["ignore", "pipe", "pipe"],
        detached: true
      }
    )
    procs.push(bfQp)

    // 2. Start Cloudflare workerd (`wrangler dev`)
    const wd = spawn(
      WRANGLER_BIN,
      ["dev", "--port", String(WD_PORT), "--ip", "127.0.0.1"],
      {
        cwd: workerDir,
        env: { ...process.env, WRANGLER_SEND_METRICS: "false" },
        stdio: ["ignore", "pipe", "pipe"],
        detached: true
      }
    )
    procs.push(wd)

    await Promise.all([
      waitForHttp(`http://127.0.0.1:${BF_SQLITE_PORT}/__beamflare/status`),
      waitForHttp(`http://127.0.0.1:${BF_QP_PORT}/__beamflare/status`),
      waitForHttp(`http://127.0.0.1:${WD_PORT}/`)
    ])

    // Deploy worker to both beamflare instances via official wrangler deploy
    for (const port of [BF_SQLITE_PORT, BF_QP_PORT]) {
      const dep = spawnSync(WRANGLER_BIN, ["deploy"], {
        cwd: workerDir,
        env: {
          ...process.env,
          CLOUDFLARE_API_BASE_URL: `http://127.0.0.1:${port}/client/v4`,
          CLOUDFLARE_ACCOUNT_ID: ACCOUNT_ID,
          CLOUDFLARE_API_TOKEN: API_TOKEN,
          WRANGLER_SEND_METRICS: "false"
        },
        encoding: "utf8",
        timeout: 120000
      })
      if (dep.status !== 0) {
        console.error(dep.stdout, dep.stderr)
        throw new Error(`wrangler deploy failed on port ${port}`)
      }
    }

    // Seed all 3 D1 databases
    for (const [lbl, p] of [["beamflare(sqlite)", BF_SQLITE_PORT], ["beamflare(quepaxa)", BF_QP_PORT], ["workerd", WD_PORT]]) {
      const r = await fetch(`http://127.0.0.1:${p}/init`)
      if (!r.ok) throw new Error(`${lbl} /init failed: ${r.status} ${await r.text()}`)
    }

    const suites = [
      {
        name: "D1 Point Read (SELECT ... WHERE id = ?, c=20)",
        path: "/d1/read?id=42",
        opts: { total: 500, conc: 20 }
      },
      {
        name: "D1 Range Scan (SELECT 50 rows ORDER BY, c=15)",
        path: "/d1/scan",
        opts: { total: 300, conc: 15 }
      },
      {
        name: "D1 Single Write (INSERT OR REPLACE, c=10)",
        path: "/d1/write",
        opts: { total: 200, conc: 10, method: "POST", makeBody: (i) => ({ k: `w-${i}`, v: `val-${i}` }) }
      },
      {
        name: "D1 Atomic batch() (5 writes/tx, c=10)",
        path: "/d1/batch",
        opts: {
          total: 100,
          conc: 10,
          method: "POST",
          makeBody: (i) => ({
            items: Array.from({ length: 5 }, (_, j) => ({ k: `b-${i}-${j}`, v: `v-${i}-${j}` }))
          })
        }
      }
    ]

    for (const s of suites) {
      const sqlRes = await bench(BF_SQLITE_PORT, s.path, s.opts)
      const qpRes = await bench(BF_QP_PORT, s.path, s.opts)
      const wdRes = await bench(WD_PORT, s.path, s.opts)
      console.log(`  [${s.name}]`)
      console.log(`    beamflare (sqlite):  ${sqlRes.ok}/${sqlRes.total} OK | ${sqlRes.rps} req/s | p50=${sqlRes.p50}ms  p95=${sqlRes.p95}ms`)
      console.log(`    beamflare (quepaxa): ${qpRes.ok}/${qpRes.total} OK | ${qpRes.rps} req/s | p50=${qpRes.p50}ms  p95=${qpRes.p95}ms`)
      console.log(`    workerd   (C++/V8):  ${wdRes.ok}/${wdRes.total} OK | ${wdRes.rps} req/s | p50=${wdRes.p50}ms  p95=${wdRes.p95}ms`)
    }

    // Queues end-to-end: 500 messages via sendBatch(10) -> consumer -> D1 batch write!
    console.log(`\n  [Queues End-to-End: 500 msgs via sendBatch(10) -> consumer -> D1]`)
    const qOpts = {
      total: 50,
      conc: 10,
      method: "POST",
      makeBody: (i) => ({
        messages: Array.from({ length: 10 }, (_, j) => ({ id: `q-${i}-${j}`, val: i * 10 + j }))
      })
    }
    for (const [lbl, p] of [
      ["beamflare (sqlite): ", BF_SQLITE_PORT],
      ["beamflare (quepaxa):", BF_QP_PORT],
      ["workerd   (C++/V8): ", WD_PORT]
    ]) {
      const t0 = performance.now()
      const enq = await bench(p, "/q/send-batch", qOpts)
      const drain = await waitForQueueDrain(p, 500)
      const totalMs = Math.round(performance.now() - t0)
      console.log(
        `    ${lbl} enqueue ${enq.rps} batch/s (${(enq.rps * 10).toFixed(0)} msg/s, p50=${enq.p50}ms) | drained ${drain.cnt}/500 in ${totalMs}ms total`
      )
    }
    console.log("")
  } finally {
    cleanup()
  }
}

main().catch((err) => {
  console.error("BENCH FAILED:", err)
  process.exit(1)
})
