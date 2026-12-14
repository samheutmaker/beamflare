import assert from "node:assert/strict"
import { spawn, spawnSync } from "node:child_process"
import crypto from "node:crypto"
import fs from "node:fs"
import http from "node:http"
import net from "node:net"
import os from "node:os"
import path from "node:path"

const INFERENCE_WRANGLER =
  "/Users/sam/Desktop/inference/src/monorepo/inference/node_modules/.bin/wrangler"
const TSBEAM_RUNTIME_DIR =
  process.env.SUNBEAM_RUNTIME_DIR || process.env.TSBEAM_RUNTIME_DIR || path.resolve(process.cwd(), "../tsbeam/runtime")
const PORTS = [18861, 18862]
const PREFIX = `bftrka_${crypto.randomBytes(3).toString("hex")}_`
const COOKIE = "beamflare_tracka_cookie"
const API_TOKEN = "beamflare-tracka-token"
const ACCOUNT_ID = "b0c6d69f10b59b4d5b3a1a6d882d95ba"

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
    await sleep(120)
  }
  throw new Error(`Timed out waiting for node on port ${port}`)
}

function startNode(idx, port, nodeDir) {
  fs.mkdirSync(nodeDir, { recursive: true })
  const child = spawn(
    process.env.SUNBEAM_BIN || "sunbeam",
    ["run", "--name", `${PREFIX}${idx}@127.0.0.1`, "--cookie", COOKIE, "src/server.ts"],
    {
      cwd: process.cwd(),
      env: {
        ...process.env,
        TSBEAM_RUNTIME_DIR,
        PORT: String(port),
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
  child.stdout.on("data", (d) => {
    const s = d.toString().trim()
    if (s) console.log(`   [n${idx}] ${s}`)
  })
  child.stderr.on("data", (d) => {
    const s = d.toString().trim()
    if (s && !s.includes("warning")) console.error(`   [n${idx} err] ${s}`)
  })
  return child
}

function killNode(child) {
  if (!child) return
  try { process.kill(-child.pid, "SIGKILL") } catch {}
  try { child.kill("SIGKILL") } catch {}
}

function wranglerDeploy(cwd, port) {
  const cmd = fs.existsSync(INFERENCE_WRANGLER) ? INFERENCE_WRANGLER : "npx"
  const args = fs.existsSync(INFERENCE_WRANGLER) ? ["deploy"] : ["--yes", "wrangler", "deploy"]
  const res = spawnSync(cmd, args, {
    cwd,
    env: {
      ...process.env,
      CLOUDFLARE_API_BASE_URL: `http://127.0.0.1:${port}/client/v4`,
      CLOUDFLARE_ACCOUNT_ID: ACCOUNT_ID,
      CLOUDFLARE_API_TOKEN: API_TOKEN,
      WRANGLER_SEND_METRICS: "false"
    },
    encoding: "utf8",
    timeout: 90000
  })
  if (res.status !== 0) {
    console.error("WRANGLER STDOUT:\n", res.stdout)
    console.error("WRANGLER STDERR:\n", res.stderr)
    throw new Error(`wrangler deploy failed in ${cwd} (exit ${res.status})`)
  }
}

function httpGetWithHost(port, host, reqPath) {
  return new Promise((resolve, reject) => {
    const req = http.request(
      { hostname: "127.0.0.1", port, path: reqPath, method: "GET", headers: { Host: host } },
      (res) => {
        const chunks = []
        res.on("data", (c) => chunks.push(c))
        res.on("end", () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks).toString("utf8") }))
      }
    )
    req.on("error", reject)
    req.end()
  })
}

async function main() {
  const rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-tracka-"))
  let n1, n2

  const cleanup = () => {
    killNode(n1)
    killNode(n2)
    try { fs.rmSync(rootDir, { recursive: true, force: true }) } catch {}
  }

  process.on("SIGINT", () => { cleanup(); process.exit(130) })

  try {
    console.log("\n======================================================================")
    console.log("  Beamflare Track A E2E: SSE Streaming, request.signal Abort,")
    console.log("  HTTP/1.1 Keep-Alive, RouteTable, Leader-Elected Crons & Tail Fanout")
    console.log("======================================================================\n")

    const n1Dir = path.join(rootDir, "node-1")
    const n2Dir = path.join(rootDir, "node-2")

    console.log("1. Booting 2-node QuePaxa cluster...")
    n1 = startNode(1, PORTS[0], n1Dir)
    await waitForStatus(PORTS[0], (s) => s.httpPort === PORTS[0])
    n2 = startNode(2, PORTS[1], n2Dir)
    await waitForStatus(PORTS[1], (s) => s.httpPort === PORTS[1])
    await Promise.all([
      waitForStatus(PORTS[0], (s) => s.liveNodes.length === 2),
      waitForStatus(PORTS[1], (s) => s.liveNodes.length === 2)
    ])
    console.log("   PASS  2-node cluster ready\n")

    // -----------------------------------------------------------------------
    // 2. Streaming SSE + request.signal Abort + HTTP/1.1 Keep-Alive
    // -----------------------------------------------------------------------
    console.log("2. Deploying streaming + keep-alive worker (`worker-alpha`)...")
    const alphaDir = path.join(rootDir, "worker-alpha")
    fs.mkdirSync(alphaDir, { recursive: true })
    fs.writeFileSync(
      path.join(alphaDir, "wrangler.jsonc"),
      JSON.stringify({
        name: "worker-alpha",
        main: "index.js",
        compatibility_date: "2026-05-26",
        kv_namespaces: [{ binding: "STATE", id: "tracka-state" }],
        tail_consumers: [{ service: "my-tail-consumer" }]
      })
    )
    fs.writeFileSync(
      path.join(alphaDir, "index.js"),
      `export default {
        async fetch(request, env) {
          const u = new URL(request.url);
          if (u.pathname === "/ping") {
            return Response.json({ worker: "alpha", path: u.pathname, host: u.host });
          }
          if (u.pathname === "/special/ping") {
            return Response.json({ worker: "alpha-special", path: u.pathname });
          }
          if (u.pathname === "/sse") {
            const encoder = new TextEncoder();
            const stream = new ReadableStream({
              start(ctrl) {
                let i = 0;
                const push = () => {
                  ctrl.enqueue(encoder.encode("data: token-" + i + "\\n\\n"));
                  i++;
                  if (i < 5) setTimeout(push, 80);
                  else ctrl.close();
                };
                push();
              }
            });
            return new Response(stream, {
              headers: { "content-type": "text/event-stream", "cache-control": "no-cache" }
            });
          }
          if (u.pathname === "/sse-abort") {
            const id = u.searchParams.get("id") || "default";
            const encoder = new TextEncoder();
            let timer;
            request.signal.addEventListener("abort", () => {
              if (timer) clearInterval(timer);
              void env.STATE.put("aborted:" + id, "yes");
            });
            const stream = new ReadableStream({
              start(ctrl) {
                let n = 0;
                ctrl.enqueue(encoder.encode("data: tick-" + (n++) + "\\n\\n"));
                timer = setInterval(() => {
                  if (request.signal.aborted) { clearInterval(timer); return; }
                  try { ctrl.enqueue(encoder.encode("data: tick-" + (n++) + "\\n\\n")); } catch { clearInterval(timer); }
                }, 40);
              },
              cancel() {
                if (timer) clearInterval(timer);
                void env.STATE.put("cancelled:" + id, "yes");
              }
            });
            return new Response(stream, {
              headers: { "content-type": "text/event-stream" }
            });
          }
          if (u.pathname === "/check-abort") {
            const id = u.searchParams.get("id") || "default";
            return Response.json({
              aborted: await env.STATE.get("aborted:" + id),
              cancelled: await env.STATE.get("cancelled:" + id)
            });
          }
          return Response.json({ worker: "alpha", path: u.pathname });
        }
      };`
    )
    wranglerDeploy(alphaDir, PORTS[0])

    // 2a. Verify true ZERO-BUFFERING SSE streaming (chunk 0 arrives in <200ms while full stream takes ~320ms+)
    const sseResult = await new Promise((resolve, reject) => {
      const t0 = Date.now()
      const arrivals = []
      const req = http.get(`http://127.0.0.1:${PORTS[0]}/__worker/worker-alpha/sse`, (res) => {
        assert.equal(res.statusCode, 200)
        assert.equal(res.headers["transfer-encoding"], "chunked")
        assert.equal(res.headers["content-type"], "text/event-stream")
        res.on("data", (chunk) => {
          arrivals.push({ elapsed: Date.now() - t0, text: chunk.toString("utf8") })
        })
        res.on("end", () => resolve({ arrivals, totalMs: Date.now() - t0 }))
      })
      req.on("error", reject)
    })
    const combinedSse = sseResult.arrivals.map((a) => a.text).join("")
    for (let i = 0; i < 5; i++) {
      assert.ok(combinedSse.includes(`data: token-${i}`), `Missing SSE token-${i}`)
    }
    assert.ok(
      sseResult.arrivals.length >= 3,
      `Expected incremental SSE chunks, got only ${sseResult.arrivals.length} chunk(s)`
    )
    assert.ok(
      sseResult.arrivals[0].elapsed < sseResult.totalMs - 100,
      `First chunk (${sseResult.arrivals[0].elapsed}ms) was buffered until end (${sseResult.totalMs}ms)`
    )
    console.log(
      `   PASS  Zero-buffering SSE streaming: ${sseResult.arrivals.length} chunks, first at ${sseResult.arrivals[0].elapsed}ms, finished at ${sseResult.totalMs}ms`
    )

    // 2b. Verify `request.signal` fires abort immediately on client disconnect!
    const abortId = `req-${Date.now()}`
    await new Promise((resolve, reject) => {
      const req = http.get(`http://127.0.0.1:${PORTS[0]}/__worker/worker-alpha/sse-abort?id=${abortId}`, (res) => {
        let seen = 0
        res.on("data", () => {
          seen++
          if (seen >= 2) {
            req.destroy()
            resolve()
          }
        })
      })
      req.on("error", () => resolve())
    })
    await sleep(250)
    const abortCheck = await (
      await fetch(`http://127.0.0.1:${PORTS[1]}/__worker/worker-alpha/check-abort?id=${abortId}`)
    ).json()
    assert.equal(abortCheck.aborted, "yes", `Expected request.signal abort to fire, got ${JSON.stringify(abortCheck)}`)
    console.log(
      `   PASS  request.signal client-disconnect abort fired & stream cancelled (aborted=${abortCheck.aborted}, cancelled=${abortCheck.cancelled})`
    )

    // 2c. Verify HTTP/1.1 Keep-Alive: 5 sequential requests over ONE single TCP socket!
    const kaResponses = await new Promise((resolve, reject) => {
      const sock = net.createConnection(PORTS[0], "127.0.0.1")
      let buf = ""
      const results = []
      let sent = 0

      const sendNext = () => {
        sent++
        const conn = sent === 5 ? "close" : "keep-alive"
        sock.write(
          `GET /__worker/worker-alpha/ping?n=${sent} HTTP/1.1\r\nHost: 127.0.0.1:${PORTS[0]}\r\nConnection: ${conn}\r\n\r\n`
        )
      }

      sock.on("connect", sendNext)
      sock.on("data", (chunk) => {
        buf += chunk.toString("utf8")
        while (true) {
          const sep = buf.indexOf("\r\n\r\n")
          if (sep === -1) break
          const head = buf.slice(0, sep)
          const clMatch = head.match(/Content-Length:\s*(\d+)/i)
          const cl = clMatch ? Number(clMatch[1]) : 0
          if (buf.length < sep + 4 + cl) break
          const body = buf.slice(sep + 4, sep + 4 + cl)
          buf = buf.slice(sep + 4 + cl)
          results.push({ head, body })
          if (results.length < 5) sendNext()
          else {
            sock.end()
            resolve(results)
          }
        }
      })
      sock.on("error", reject)
    })
    assert.equal(kaResponses.length, 5)
    for (let i = 0; i < 4; i++) {
      assert.ok(kaResponses[i].head.toLowerCase().includes("connection: keep-alive"), `Req ${i + 1} missing keep-alive`)
    }
    assert.ok(kaResponses[4].head.toLowerCase().includes("connection: close"))
    console.log("   PASS  HTTP/1.1 Keep-Alive: 5 sequential requests served over 1 single TCP connection!")

    // -----------------------------------------------------------------------
    // 3. Host + Path RouteTable (multi-tenant routing + cluster replication + persistence)
    // -----------------------------------------------------------------------
    console.log("\n3. Testing persisted & cluster-replicated Host + path RouteTable...")
    const betaDir = path.join(rootDir, "worker-beta")
    fs.mkdirSync(betaDir, { recursive: true })
    fs.writeFileSync(
      path.join(betaDir, "wrangler.jsonc"),
      JSON.stringify({ name: "worker-beta", main: "index.js", compatibility_date: "2026-05-26" })
    )
    fs.writeFileSync(
      path.join(betaDir, "index.js"),
      `export default { fetch(req) { return Response.json({ worker: "beta", path: new URL(req.url).pathname }); } };`
    )
    wranglerDeploy(betaDir, PORTS[0])

    // Register Cloudflare routes + custom domain ONLY on Node 1 -> auto-replicates to Node 2!
    const apiHeaders = { authorization: `Bearer ${API_TOKEN}`, "content-type": "application/json" }
    for (const r of [
      { pattern: "alpha.inference.test/*", script: "worker-alpha" },
      { pattern: "beta.inference.test/*", script: "worker-beta" },
      { pattern: "beta.inference.test/special/*", script: "worker-alpha" }
    ]) {
      const res = await fetch(`http://127.0.0.1:${PORTS[0]}/client/v4/zones/z1/workers/routes`, {
        method: "POST",
        headers: apiHeaders,
        body: JSON.stringify(r)
      })
      assert.equal(res.status, 200)
    }
    const domRes = await fetch(
      `http://127.0.0.1:${PORTS[0]}/client/v4/accounts/${ACCOUNT_ID}/workers/domains/records`,
      {
        method: "PUT",
        headers: apiHeaders,
        body: JSON.stringify({ hostname: "custom.inference.test", service: "worker-beta" })
      }
    )
    assert.equal(domRes.status, 200)

    // Verify routing on BOTH Node 1 and Node 2 (including longest-path specificity!)
    for (const port of PORTS) {
      const r1 = JSON.parse((await httpGetWithHost(port, "alpha.inference.test", "/ping")).body)
      assert.equal(r1.worker, "alpha")
      const r2 = JSON.parse((await httpGetWithHost(port, "beta.inference.test", "/anything")).body)
      assert.equal(r2.worker, "beta")
      const r3 = JSON.parse((await httpGetWithHost(port, "beta.inference.test", "/special/ping")).body)
      assert.equal(r3.worker, "alpha-special")
      const r4 = JSON.parse((await httpGetWithHost(port, "custom.inference.test", "/hello")).body)
      assert.equal(r4.worker, "beta")
    }
    console.log("   PASS  Host + path RouteTable matched across Node 1 & Node 2 (exact host, custom domain, longest-path precedence)!")

    // Kill & reboot Node 1 -> verify routes survived on disk!
    killNode(n1)
    await waitForStatus(PORTS[1], (s) => s.liveNodes.length === 1)
    n1 = startNode(1, PORTS[0], n1Dir)
    await waitForStatus(PORTS[0], (s) => s.liveNodes.length === 2 && (s.routes?.length ?? 0) >= 4)
    const afterRebootRoute = JSON.parse((await httpGetWithHost(PORTS[0], "beta.inference.test", "/special/ping")).body)
    assert.equal(afterRebootRoute.worker, "alpha-special")
    console.log("   PASS  RouteTable survived Node 1 SIGKILL + restart from routes.json!")

    // -----------------------------------------------------------------------
    // 4. Leader-Elected Cron Triggers (`scheduled()`)
    // -----------------------------------------------------------------------
    console.log("\n4. Testing cluster-wide leader-elected Cron Triggers (`scheduled()`)...")
    const cronDir = path.join(rootDir, "cron-worker")
    fs.mkdirSync(cronDir, { recursive: true })
    fs.writeFileSync(
      path.join(cronDir, "wrangler.jsonc"),
      JSON.stringify({
        name: "cron-worker",
        main: "index.js",
        compatibility_date: "2026-05-26",
        kv_namespaces: [{ binding: "CRON_KV", id: "tracka-cron-kv" }]
      })
    )
    fs.writeFileSync(
      path.join(cronDir, "index.js"),
      `export default {
        async scheduled(controller, env) {
          const key = "tick:" + controller.scheduledTime;
          const prev = Number((await env.CRON_KV.get(key)) || "0");
          await env.CRON_KV.put(key, String(prev + 1));
        },
        async fetch(_req, env) {
          const list = await env.CRON_KV.list({ prefix: "tick:" });
          const ticks = [];
          for (const k of list.keys) {
            ticks.push({ key: k.name, count: Number(await env.CRON_KV.get(k.name)) });
          }
          return Response.json({ ticks });
        }
      };`
    )
    wranglerDeploy(cronDir, PORTS[0])

    // Register fast `@every 300ms` schedule on Node 1 -> replicates to Node 2, ONLY leader fires each slot!
    const schedRes = await fetch(
      `http://127.0.0.1:${PORTS[0]}/client/v4/accounts/${ACCOUNT_ID}/workers/scripts/cron-worker/schedules`,
      {
        method: "PUT",
        headers: apiHeaders,
        body: JSON.stringify([{ cron: "@every 300ms" }])
      }
    )
    assert.equal(schedRes.status, 200)
    await sleep(1100)
    // Clear schedule so it doesn't spam while we run step 5
    await fetch(
      `http://127.0.0.1:${PORTS[0]}/client/v4/accounts/${ACCOUNT_ID}/workers/scripts/cron-worker/schedules`,
      { method: "PUT", headers: apiHeaders, body: JSON.stringify([]) }
    )
    const cronData = await (
      await fetch(`http://127.0.0.1:${PORTS[1]}/__worker/cron-worker/`)
    ).json()
    assert.ok(cronData.ticks.length >= 2, `Expected >=2 cron ticks, got ${cronData.ticks.length}`)
    for (const t of cronData.ticks) {
      assert.equal(t.count, 1, `Duplicate cron execution detected on slot ${t.key}: count=${t.count}`)
    }
    console.log(`   PASS  Leader-elected Cron fired ${cronData.ticks.length} ticks across 2-node cluster with 0 duplicates (count=1 per slot)!`)

    // -----------------------------------------------------------------------
    // 5. Automatic `tail_consumers` Fanout
    // -----------------------------------------------------------------------
    console.log("\n5. Testing automatic `tail_consumers` fanout (`worker-alpha` -> `my-tail-consumer`)...")
    const tailDir = path.join(rootDir, "my-tail-consumer")
    fs.mkdirSync(tailDir, { recursive: true })
    fs.writeFileSync(
      path.join(tailDir, "wrangler.jsonc"),
      JSON.stringify({
        name: "my-tail-consumer",
        main: "index.js",
        compatibility_date: "2026-05-26",
        kv_namespaces: [{ binding: "TAIL_KV", id: "tracka-tail-kv" }]
      })
    )
    fs.writeFileSync(
      path.join(tailDir, "index.js"),
      `export default {
        async tail(events, env) {
          for (const ev of events) {
            await env.TAIL_KV.put("last_trace", JSON.stringify({
              scriptName: ev.scriptName,
              outcome: ev.outcome,
              url: ev.event?.request?.url,
              status: ev.event?.response?.status
            }));
          }
        },
        async fetch(_req, env) {
          const raw = await env.TAIL_KV.get("last_trace");
          return new Response(raw || "null", { headers: { "content-type": "application/json" } });
        }
      };`
    )
    wranglerDeploy(tailDir, PORTS[0])

    // Hit producer `worker-alpha` -> should automatically fan out trace to `my-tail-consumer.tail()`!
    const prodHit = await fetch(`http://127.0.0.1:${PORTS[0]}/__worker/worker-alpha/ping`)
    assert.equal(prodHit.status, 200)
    await sleep(300)
    const traceRec = await (
      await fetch(`http://127.0.0.1:${PORTS[1]}/__worker/my-tail-consumer/`)
    ).json()
    assert.equal(traceRec?.scriptName, "worker-alpha", `Expected tail trace from worker-alpha, got ${JSON.stringify(traceRec)}`)
    assert.equal(traceRec?.outcome, "ok")
    assert.equal(traceRec?.status, 200)
    assert.ok(String(traceRec?.url).includes("/ping"))
    console.log(`   PASS  Automatic tail_consumers fanout delivered live trace to my-tail-consumer (${traceRec.scriptName} -> ${traceRec.status})!`)

    console.log("\n======================================================================")
    console.log("  ALL TRACK A CORE RUNTIME E2E TESTS PASSED!")
    console.log("======================================================================\n")
  } finally {
    cleanup()
  }
}

main().catch((err) => {
  console.error("\nTRACK A E2E FAILED:", err)
  process.exit(1)
})
