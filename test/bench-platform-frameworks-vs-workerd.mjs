/**
 * Head-to-Head Performance Benchmark: Beamflare (OTP 29) vs workerd (C++/V8)
 *
 * Benchmarks all 4 Item-3 Platform & Framework workloads:
 *   1. Cloudflare Workflows (start throughput + 20-workflow batch E2E w/ D1)
 *   2. Cloudflare Agents SDK (`agents@0.36.2` DO SQLite write/read across 10 rooms)
 *   3. Remote MCP Server (`@modelcontextprotocol/sdk@1.32.2` Streamable HTTP JSON-RPC + DO SQLite)
 *   4. React Router 8 / Remix (React 19 SSR `/items/42`, streaming `/` + KV loader `/api/ping`)
 *   5. Nuxt 4 / Nitro `cloudflare-module` (Vue 3 SSR `/`, `/items/77`, Nitro API `/api/items` + KV)
 *
 * Usage:
 *   npm run bench:platform
 *   node test/bench-platform-frameworks-vs-workerd.mjs --only nuxt
 */
import { spawn, spawnSync } from "node:child_process"
import crypto from "node:crypto"
import fs from "node:fs"
import http from "node:http"
import os from "node:os"
import path from "node:path"

const SUNBEAM_RUNTIME_DIR =
  process.env.SUNBEAM_RUNTIME_DIR || process.env.TSBEAM_RUNTIME_DIR || path.resolve(process.cwd(), "../tsbeam/runtime")

const PLAT_CACHE = path.join(os.tmpdir(), "beamflare-platform-cache-v1")
const FW_CACHE = path.join(os.tmpdir(), "beamflare-frameworks-ext-cache-v1")
const WF_DIR = path.join(PLAT_CACHE, "workflows-app")
const AGENT_DIR = path.join(PLAT_CACHE, "agents-mcp-app")
const RR_DIR = path.join(FW_CACHE, "react-router-app")
const NUXT_DIR = path.join(FW_CACHE, "nuxt-app")

const BF_PORT = 18961
const WD_BASE_PORT = 18971
const API_TOKEN = "bf-plat-bench-token"
const ACCOUNT_ID = "00000000000000000000000000000000"

const args = process.argv.slice(2)
const onlyIdx = args.indexOf("--only")
const ONLY = onlyIdx >= 0 ? args[onlyIdx + 1] : "all"

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))
const agent = new http.Agent({ keepAlive: true, maxSockets: 64 })

function reqHttp(port, reqPath, { method = "GET", headers = {}, body = null } = {}) {
  return new Promise((resolve) => {
    const t0 = performance.now()
    const hdrs = { ...headers }
    const buf = body !== null ? (Buffer.isBuffer(body) ? body : Buffer.from(body, "utf8")) : null
    if (buf !== null) hdrs["content-length"] = buf.length
    const r = http.request({ hostname: "127.0.0.1", port, path: reqPath, method, headers: hdrs, agent }, (res) => {
      const chunks = []
      res.on("data", (c) => chunks.push(c))
      res.on("end", () =>
        resolve({
          status: res.statusCode || 0,
          ms: performance.now() - t0,
          body: Buffer.concat(chunks).toString("utf8")
        })
      )
    })
    r.on("error", () => resolve({ status: 0, ms: performance.now() - t0, body: "" }))
    if (buf !== null) r.end(buf)
    else r.end()
  })
}

async function benchHttp(port, total, conc, reqFactory, warmup = 15) {
  await Promise.all(Array.from({ length: Math.min(conc, warmup) }, (_, i) => {
    const opts = reqFactory(-1 - i)
    return reqHttp(port, opts.path, opts)
  }))
  let ok = 0
  let next = 0
  const lats = []
  const t0 = performance.now()
  await Promise.all(
    Array.from({ length: conc }, async () => {
      while (true) {
        const idx = next++
        if (idx >= total) break
        const opts = reqFactory(idx)
        const res = await reqHttp(port, opts.path, opts)
        if (res.status >= 200 && res.status < 300) ok++
        lats.push(res.ms)
      }
    })
  )
  const sec = (performance.now() - t0) / 1000
  lats.sort((a, b) => a - b)
  const p50 = lats[Math.floor(lats.length * 0.5)] || 0
  const p95 = lats[Math.floor(lats.length * 0.95)] || 0
  return { ok, total, rps: total / sec, p50, p95 }
}

function fmtRow(name, bf, wd) {
  const ratio = wd && wd.rps > 0 ? (bf.rps / wd.rps).toFixed(2) + "x" : "n/a"
  const tag = wd && bf.rps >= wd.rps ? "WIN" : "GAP"
  console.log(`\n  [${name}]`)
  console.log(
    `    beamflare : ${String(bf.ok).padStart(3)}/${bf.total} OK | ${bf.rps.toFixed(1).padStart(8)} req/s | p50=${bf.p50.toFixed(2)}ms  p95=${bf.p95.toFixed(2)}ms`
  )
  if (wd) {
    console.log(
      `    workerd   : ${String(wd.ok).padStart(3)}/${wd.total} OK | ${wd.rps.toFixed(1).padStart(8)} req/s | p50=${wd.p50.toFixed(2)}ms  p95=${wd.p95.toFixed(2)}ms  --> ${ratio} (${tag})`
    )
  }
}

async function waitForHttp(port, reqPath, headers = {}, timeoutMs = 25000) {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    const r = await reqHttp(port, reqPath, { headers })
    if (r.status >= 200 && r.status < 500) return
    await sleep(150)
  }
  throw new Error(`Timed out waiting for http://127.0.0.1:${port}${reqPath}`)
}

function runOrThrow(cmd, argsList, cwd, extraEnv = {}) {
  const res = spawnSync(cmd, argsList, {
    cwd,
    env: { ...process.env, ...extraEnv },
    encoding: "utf8",
    timeout: 180000
  })
  if (res.status !== 0) {
    console.error(`FAILED: ${cmd} ${argsList.join(" ")} (in ${cwd})`)
    console.error(res.stderr?.slice(-2000) || res.stdout?.slice(-2000))
    throw new Error(`${cmd} exited ${res.status}`)
  }
}

function startWorkerd(dir, port, extraArgs = []) {
  const wranglerBin = path.join(dir, "node_modules/.bin/wrangler")
  const proc = spawn(
    wranglerBin,
    ["dev", "--local", "--port", String(port), "--inspector-port", "0", ...extraArgs],
    {
      cwd: dir,
      env: { ...process.env, WRANGLER_SEND_METRICS: "false" },
      stdio: ["ignore", "pipe", "pipe"],
      detached: true
    }
  )
  return proc
}

function killProc(p) {
  if (!p) return
  try { process.kill(-p.pid, "SIGKILL") } catch {}
  try { p.kill("SIGKILL") } catch {}
}

async function deployToBeamflare(dir, scriptName, hostPattern) {
  runOrThrow(path.join(dir, "node_modules/.bin/wrangler"), ["deploy"], dir, {
    CLOUDFLARE_API_BASE_URL: `http://127.0.0.1:${BF_PORT}/client/v4`,
    CLOUDFLARE_ACCOUNT_ID: ACCOUNT_ID,
    CLOUDFLARE_API_TOKEN: API_TOKEN,
    WRANGLER_SEND_METRICS: "false"
  })
  await reqHttp(BF_PORT, "/client/v4/zones/bench-zone/workers/routes", {
    method: "POST",
    headers: { Authorization: `Bearer ${API_TOKEN}`, "content-type": "application/json" },
    body: JSON.stringify({ pattern: `${hostPattern}/*`, script: scriptName })
  })
}

async function benchWorkflowBatch(port, hostHeader, batchSize, prefix) {
  const headers = hostHeader ? { Host: hostHeader, "content-type": "application/json" } : { "content-type": "application/json" }
  const items = Array.from({ length: batchSize }, (_, i) => ({
    id: `${prefix}-${i}`,
    params: { orderId: `${prefix}-${i}`, amount: 100 + i }
  }))
  const t0 = performance.now()
  const r = await reqHttp(port, "/workflows/batch", {
    method: "POST",
    headers,
    body: JSON.stringify({ items })
  })
  if (r.status !== 201) throw new Error(`batch failed: ${r.status} ${r.body}`)
  // Poll until all batchSize workflows reach complete
  let completed = 0
  const deadline = Date.now() + 20000
  const doneSet = new Set()
  while (doneSet.size < batchSize && Date.now() < deadline) {
    await Promise.all(
      items.map(async (it) => {
        if (doneSet.has(it.id)) return
        const s = await reqHttp(port, `/workflows/${encodeURIComponent(it.id)}`, {
          headers: hostHeader ? { Host: hostHeader } : {}
        })
        if (s.status === 200) {
          try {
            const parsed = JSON.parse(s.body)
            if (parsed.status === "complete") doneSet.add(it.id)
          } catch {}
        }
      })
    )
    if (doneSet.size < batchSize) await sleep(10)
  }
  completed = doneSet.size
  const elapsedMs = performance.now() - t0
  return { completed, batchSize, elapsedMs, wfPerSec: (completed / elapsedMs) * 1000 }
}

async function main() {
  // Ensure fixtures exist (built by test:platform & test:frameworks-ext)
  for (const [label, dir, cmd] of [
    ["workflows-app", WF_DIR, "npm run test:platform"],
    ["agents-mcp-app", AGENT_DIR, "npm run test:platform"],
    ["react-router-app", RR_DIR, "npm run test:frameworks-ext"],
    ["nuxt-app", NUXT_DIR, "npm run test:frameworks-ext"]
  ]) {
    if (!fs.existsSync(dir)) {
      throw new Error(`Missing cached fixture '${label}' at ${dir}. Run '${cmd}' first.`)
    }
  }

  const rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-plat-bench-"))
  let bfProc = null
  const wdProcs = []
  const cleanup = () => {
    killProc(bfProc)
    for (const p of wdProcs) killProc(p)
    try { fs.rmSync(rootDir, { recursive: true, force: true }) } catch {}
  }
  process.on("SIGINT", () => { cleanup(); process.exit(130) })

  try {
    console.log("\n============================================================================")
    console.log("  Head-to-Head Benchmark: Beamflare (OTP 29) vs workerd (C++/V8)")
    console.log("  Workloads: Workflows | Agents SDK | Remote MCP | React Router 8 | Nuxt 4")
    console.log("============================================================================")

    bfProc = spawn(
      process.env.SUNBEAM_BIN || "sunbeam",
      ["run", "--name", `bfpbench_${crypto.randomBytes(3).toString("hex")}@127.0.0.1`, "--cookie", "bf_pbench_c", "src/server.ts"],
      {
        cwd: process.cwd(),
        env: {
          ...process.env,
          SUNBEAM_RUNTIME_DIR,
          TSBEAM_RUNTIME_DIR: SUNBEAM_RUNTIME_DIR,
          PORT: String(BF_PORT),
          HOST: "127.0.0.1",
          DATA_DIR: path.join(rootDir, "bf-data"),
          STORAGE_ENGINE: "sqlite",
          BEAMFLARE_API_TOKEN: API_TOKEN
        },
        stdio: ["ignore", "pipe", "pipe"],
        detached: true
      }
    )
    await waitForHttp(BF_PORT, "/__beamflare/status")

    // -------------------------------------------------------------------------
    // 1. CLOUDFLARE WORKFLOWS
    // -------------------------------------------------------------------------
    if (ONLY === "all" || ONLY === "workflows") {
      await deployToBeamflare(WF_DIR, "workflows-e2e", "wf.bench.local")
      const wdPort = WD_BASE_PORT
      const wd = startWorkerd(WF_DIR, wdPort)
      wdProcs.push(wd)
      await waitForHttp(wdPort, "/workflows/receipts")

      const runId = crypto.randomBytes(3).toString("hex")
      // 1a. Trigger throughput (POST /workflows/start, c=10, 100 workflows)
      const bfStart = await benchHttp(BF_PORT, 100, 10, (i) => ({
        path: "/workflows/start",
        method: "POST",
        headers: { Host: "wf.bench.local", "content-type": "application/json" },
        body: JSON.stringify({ id: `bf-s-${runId}-${i}`, params: { orderId: `bf-s-${runId}-${i}`, amount: 100 } })
      }), 5)
      const wdStart = await benchHttp(wdPort, 100, 10, (i) => ({
        path: "/workflows/start",
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ id: `wd-s-${runId}-${i}`, params: { orderId: `wd-s-${runId}-${i}`, amount: 100 } })
      }), 5)
      fmtRow("Workflows: POST /workflows/start (create + 3 steps + D1, c=10)", bfStart, wdStart)

      // 1b. Batch E2E drain (20 concurrent workflows start -> all 20 complete w/ D1)
      const bfBatch = await benchWorkflowBatch(BF_PORT, "wf.bench.local", 20, `bf-b-${runId}`)
      const wdBatch = await benchWorkflowBatch(wdPort, null, 20, `wd-b-${runId}`)
      const bRatio = (wdBatch.elapsedMs / bfBatch.elapsedMs).toFixed(2) + "x"
      console.log(`\n  [Workflows: createBatch(20) E2E start -> all 20 complete + D1]`)
      console.log(`    beamflare : ${bfBatch.completed}/${bfBatch.batchSize} OK | ${bfBatch.elapsedMs.toFixed(1)}ms (${bfBatch.wfPerSec.toFixed(1)} wf/s)`)
      console.log(`    workerd   : ${wdBatch.completed}/${wdBatch.batchSize} OK | ${wdBatch.elapsedMs.toFixed(1)}ms (${wdBatch.wfPerSec.toFixed(1)} wf/s)  --> ${bRatio} (${bfBatch.elapsedMs <= wdBatch.elapsedMs ? "WIN" : "GAP"})`)

      killProc(wd)
    }

    // -------------------------------------------------------------------------
    // 2. CLOUDFLARE AGENTS SDK + REMOTE MCP SERVER
    // -------------------------------------------------------------------------
    if (ONLY === "all" || ONLY === "agents" || ONLY === "mcp") {
      await deployToBeamflare(AGENT_DIR, "agents-mcp-e2e", "agents.bench.local")
      const wdPort = WD_BASE_PORT + 1
      const wd = startWorkerd(AGENT_DIR, wdPort)
      wdProcs.push(wd)
      await waitForHttp(wdPort, "/health")

      // 2a. Agents SDK DO SQLite Write + setState across 10 rooms (c=10, 200 reqs)
      const bfAgW = await benchHttp(BF_PORT, 200, 10, (i) => ({
        path: `/agents/notes-agent/room-${Math.abs(i) % 10}/notes`,
        method: "POST",
        headers: { Host: "agents.bench.local", "content-type": "application/json" },
        body: JSON.stringify({ title: `note-${i}`, body: "hello agents bench" })
      }))
      const wdAgW = await benchHttp(wdPort, 200, 10, (i) => ({
        path: `/agents/notes-agent/room-${Math.abs(i) % 10}/notes`,
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ title: `note-${i}`, body: "hello agents bench" })
      }))
      fmtRow("Agents SDK: POST /notes (DO SQLite + setState, 10 rooms, c=10)", bfAgW, wdAgW)

      // 2b. Agents SDK DO SQLite Read across 10 rooms (c=15, 300 reqs)
      const bfAgR = await benchHttp(BF_PORT, 300, 15, (i) => ({
        path: `/agents/notes-agent/room-${Math.abs(i) % 10}/notes`,
        headers: { Host: "agents.bench.local" }
      }))
      const wdAgR = await benchHttp(wdPort, 300, 15, (i) => ({
        path: `/agents/notes-agent/room-${Math.abs(i) % 10}/notes`
      }))
      fmtRow("Agents SDK: GET /notes (DO SQLite SELECT, 10 rooms, c=15)", bfAgR, wdAgR)

      // 2c. Remote MCP Server: Streamable HTTP JSON-RPC tools/call `sum_numbers` (c=10, 200 reqs)
      const mcpHeaders = (host) => ({
        ...(host ? { Host: host } : {}),
        "content-type": "application/json",
        accept: "application/json, text/event-stream"
      })
      const mcpSumBody = (i) =>
        JSON.stringify({
          jsonrpc: "2.0",
          id: i + 100,
          method: "tools/call",
          params: { name: "sum_numbers", arguments: { a: i, b: 42 } }
        })
      const bfMcpSum = await benchHttp(BF_PORT, 200, 10, (i) => ({
        path: "/mcp",
        method: "POST",
        headers: mcpHeaders("agents.bench.local"),
        body: mcpSumBody(i)
      }))
      const wdMcpSum = await benchHttp(wdPort, 200, 10, (i) => ({
        path: "/mcp",
        method: "POST",
        headers: mcpHeaders(null),
        body: mcpSumBody(i)
      }))
      fmtRow("Remote MCP: POST /mcp tools/call sum_numbers (Zod v4 + DO, c=10)", bfMcpSum, wdMcpSum)

      // 2d. Remote MCP Server: tools/call `add_note` (Zod v4 + DO SQLite INSERT + setState, c=10, 100 reqs)
      const mcpAddBody = (i) =>
        JSON.stringify({
          jsonrpc: "2.0",
          id: i + 500,
          method: "tools/call",
          params: { name: "add_note", arguments: { title: `mcp-${i}`, body: "stored via mcp" } }
        })
      const bfMcpAdd = await benchHttp(BF_PORT, 100, 10, (i) => ({
        path: "/mcp",
        method: "POST",
        headers: mcpHeaders("agents.bench.local"),
        body: mcpAddBody(i)
      }))
      const wdMcpAdd = await benchHttp(wdPort, 100, 10, (i) => ({
        path: "/mcp",
        method: "POST",
        headers: mcpHeaders(null),
        body: mcpAddBody(i)
      }))
      fmtRow("Remote MCP: POST /mcp tools/call add_note (Zod v4 + DO SQLite, c=10)", bfMcpAdd, wdMcpAdd)

      killProc(wd)
    }

    // -------------------------------------------------------------------------
    // 3. REACT ROUTER 8 (REMIX)
    // -------------------------------------------------------------------------
    if (ONLY === "all" || ONLY === "react-router") {
      await deployToBeamflare(RR_DIR, "react-router-e2e", "rr.bench.local")
      const wdPort = WD_BASE_PORT + 2
      const wd = startWorkerd(RR_DIR, wdPort, ["-c", "build/server/wrangler.json"])
      wdProcs.push(wd)
      await waitForHttp(wdPort, "/api/ping")

      // 3a. React Router 8 SSR dynamic route `/items/:id` (React 19 renderToReadableStream, c=15, 300 reqs)
      const bfRrSsr = await benchHttp(BF_PORT, 300, 15, (i) => ({
        path: `/items/${Math.abs(i) % 50}`,
        headers: { Host: "rr.bench.local" }
      }))
      const wdRrSsr = await benchHttp(wdPort, 300, 15, (i) => ({
        path: `/items/${Math.abs(i) % 50}`
      }))
      fmtRow("React Router 8: SSR GET /items/:id (React 19 streaming, c=15)", bfRrSsr, wdRrSsr)

      // 3b. React Router 8 JSON resource route `/api/ping` (KV loader, c=20, 500 reqs)
      const bfRrApi = await benchHttp(BF_PORT, 500, 20, () => ({
        path: "/api/ping",
        headers: { Host: "rr.bench.local" }
      }))
      const wdRrApi = await benchHttp(wdPort, 500, 20, () => ({
        path: "/api/ping"
      }))
      fmtRow("React Router 8: GET /api/ping (KV loader JSON, c=20)", bfRrApi, wdRrApi)

      killProc(wd)
    }

    // -------------------------------------------------------------------------
    // 4. NUXT 4 (NITRO CLOUDFLARE-MODULE)
    // -------------------------------------------------------------------------
    if (ONLY === "all" || ONLY === "nuxt") {
      await deployToBeamflare(NUXT_DIR, "nuxt-e2e", "nuxt.bench.local")
      const wdPort = WD_BASE_PORT + 3
      const wd = startWorkerd(NUXT_DIR, wdPort)
      wdProcs.push(wd)
      await waitForHttp(wdPort, "/api/items")

      // 4a. Nuxt 4 Vue 3 SSR `GET /` (SSR + internal useFetch('/api/items') + KV, c=15, 300 reqs)
      const bfNxHome = await benchHttp(BF_PORT, 300, 15, () => ({
        path: "/",
        headers: { Host: "nuxt.bench.local" }
      }))
      const wdNxHome = await benchHttp(wdPort, 300, 15, () => ({
        path: "/"
      }))
      fmtRow("Nuxt 4: Vue 3 SSR GET / (useFetch + Nitro + KV, c=15)", bfNxHome, wdNxHome)

      // 4b. Nuxt 4 Vue 3 SSR `GET /items/:id` (dynamic SSR, c=15, 300 reqs)
      const bfNxItem = await benchHttp(BF_PORT, 300, 15, (i) => ({
        path: `/items/${Math.abs(i) % 50}`,
        headers: { Host: "nuxt.bench.local" }
      }))
      const wdNxItem = await benchHttp(wdPort, 300, 15, (i) => ({
        path: `/items/${Math.abs(i) % 50}`
      }))
      fmtRow("Nuxt 4: Vue 3 SSR GET /items/:id (c=15)", bfNxItem, wdNxItem)

      // 4c. Nuxt 4 Nitro API `GET /api/items` (KV read, c=20, 500 reqs)
      const bfNxApi = await benchHttp(BF_PORT, 500, 20, () => ({
        path: "/api/items",
        headers: { Host: "nuxt.bench.local" }
      }))
      const wdNxApi = await benchHttp(wdPort, 500, 20, () => ({
        path: "/api/items"
      }))
      fmtRow("Nuxt 4: Nitro API GET /api/items (KV read, c=20)", bfNxApi, wdNxApi)

      killProc(wd)
    }

    console.log("\n============================================================================\n")
  } finally {
    cleanup()
  }
}

main().catch((err) => {
  console.error("\nBENCH FAILED:", err)
  process.exit(1)
})
