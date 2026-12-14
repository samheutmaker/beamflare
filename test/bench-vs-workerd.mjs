/**
 * Head-to-head benchmark: beamflare (Wave 20 sunbeam 0.2.0 on OTP 29 BEAM)
 * vs Cloudflare workerd (`wrangler dev`) on real unmodified monorepo/inference apps:
 *   1. `apps/fast-web` (TanStack Start + React 19 + StyleX + 2,147 static assets)
 *   2. `apps/feature-flags` (Hono + Zod + FlagOverridesObject Durable Object)
 */
import { spawn, spawnSync } from "node:child_process"
import http from "node:http"
import path from "node:path"

const FAST_WEB_DIR = "/Users/sam/Desktop/inference/src/monorepo/inference/apps/fast-web"
const FLAGS_DIR = "/Users/sam/Desktop/inference/src/monorepo/inference/apps/feature-flags"
const BEAMFLARE_HOST = "100.92.44.124"
const BEAMFLARE_PORT = 8787
const WORKERD_FW_PORT = 18791
const WORKERD_FF_PORT = 18792
const FF_KEY = "beamflare-local-test-service-key-at-least-32-chars!"

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

async function waitForHttp(url, timeoutMs = 30000) {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    try {
      const r = await fetch(url)
      if (r.status > 0) return
    } catch {}
    await sleep(250)
  }
  throw new Error(`Timed out waiting for ${url}`)
}

function getRssMb(pidPattern) {
  const res = spawnSync("sh", ["-c", `ps -eo pid,rss,command | grep -E '${pidPattern}' | grep -v grep`], {
    encoding: "utf8"
  })
  let kb = 0
  for (const line of (res.stdout || "").trim().split("\n")) {
    const parts = line.trim().split(/\s+/)
    if (parts.length >= 2 && /^\d+$/.test(parts[1])) kb += Number(parts[1])
  }
  return (kb / 1024).toFixed(1)
}

const keepAliveAgent = new http.Agent({ keepAlive: true, maxSockets: 64 })

function httpReq(hostname, port, reqPath, method = "GET", headers = {}, body = null) {
  return new Promise((resolve) => {
    const t0 = performance.now()
    const hdrs = { ...headers }
    if (body && !hdrs["content-length"]) hdrs["content-length"] = Buffer.byteLength(body)
    const req = http.request({ hostname, port, path: reqPath, method, headers: hdrs, agent: keepAliveAgent }, (res) => {
      let bytes = 0
      res.on("data", (c) => { bytes += c.length })
      res.on("end", () => resolve({
        status: res.statusCode || 0,
        ms: performance.now() - t0,
        bytes,
        cache: res.headers["cf-cache-status"] || "-"
      }))
    })
    req.on("error", () => resolve({ status: 0, ms: performance.now() - t0, bytes: 0, cache: "err" }))
    if (body) req.end(body)
    else req.end()
  })
}

async function runBench(label, hostname, port, reqPath, opts) {
  const { total, conc, method = "GET", headers = {}, body = null, warmup = 2 } = opts
  for (let i = 0; i < warmup; i++) {
    await httpReq(hostname, port, reqPath, method, headers, body)
  }
  const lat = []
  let ok = 0, err = 0, next = 0, bytes = 0
  const t0 = performance.now()
  await Promise.all(
    Array.from({ length: conc }, async () => {
      while (next < total) {
        next++
        const r = await httpReq(hostname, port, reqPath, method, headers, body)
        if (r.status === 200) { ok++; bytes = r.bytes } else err++
        lat.push(r.ms)
      }
    })
  )
  const elapsedSec = (performance.now() - t0) / 1000
  lat.sort((a, b) => a - b)
  const pct = (p) => Math.round(lat[Math.min(lat.length - 1, Math.floor((p / 100) * lat.length))] * 10) / 10
  return {
    label,
    ok,
    total,
    err,
    rps: Number((total / elapsedSec).toFixed(1)),
    p50: pct(50),
    p95: pct(95),
    bytes
  }
}

async function main() {
  const procs = []
  const cleanup = () => {
    for (const p of procs) {
      try { process.kill(-p.pid, "SIGKILL") } catch {}
      try { p.kill("SIGKILL") } catch {}
    }
  }
  process.on("SIGINT", () => { cleanup(); process.exit(130) })

  try {
    console.log("\n======================================================================")
    console.log("  Head-to-Head Benchmark: beamflare (Wave 20 OTP 29) vs workerd")
    console.log("  Apps: real unmodified apps/fast-web + apps/feature-flags (DO)")
    console.log("======================================================================\n")

    console.log("1. Starting Cloudflare workerd (`wrangler dev`) for fast-web & feature-flags...")
    const wdFw = spawn(
      path.join(FAST_WEB_DIR, "node_modules/.bin/wrangler"),
      ["dev", "--config", "dist/server/wrangler.json", "--port", String(WORKERD_FW_PORT), "--ip", "127.0.0.1"],
      {
        cwd: FAST_WEB_DIR,
        env: { ...process.env, WRANGLER_SEND_METRICS: "false" },
        stdio: ["ignore", "pipe", "pipe"],
        detached: true
      }
    )
    procs.push(wdFw)

    const wdFf = spawn(
      path.resolve(FLAGS_DIR, "../../node_modules/.bin/wrangler"),
      [
        "dev", "--env", "local", "--port", String(WORKERD_FF_PORT), "--ip", "127.0.0.1",
        "--var", "ENVIRONMENT:local",
        "--var", `SERVICE_PRIVATE_KEY:${FF_KEY}`,
        "--var", "CORS_ALLOWED_ORIGINS:http://127.0.0.1:8787",
        "--var", "CLOUDFLARE_ANALYTICS_API_TOKEN:local-token",
        "--var", "CF_ACCESS_AUD:local-aud",
        "--var", "RELAY_URL:http://127.0.0.1:8787"
      ],
      {
        cwd: FLAGS_DIR,
        env: { ...process.env, WRANGLER_SEND_METRICS: "false" },
        stdio: ["ignore", "pipe", "pipe"],
        detached: true
      }
    )
    procs.push(wdFf)

    await Promise.all([
      waitForHttp(`http://127.0.0.1:${WORKERD_FW_PORT}/favicon.svg`, 45000),
      waitForHttp(`http://127.0.0.1:${WORKERD_FF_PORT}/health`, 45000)
    ])
    console.log("   Both workerd instances ready.\n")

    const ffBody = JSON.stringify({ context: { targetingKey: "bench-team", email: "sam@inference.net" } })
    const cases = [
      {
        name: "fast-web static (/favicon.svg)",
        bf: [BEAMFLARE_HOST, BEAMFLARE_PORT, "/favicon.svg", { total: 300, conc: 20 }],
        wd: ["127.0.0.1", WORKERD_FW_PORT, "/favicon.svg", { total: 300, conc: 20 }]
      },
      {
        name: "fast-web / (261KB homepage)",
        bf: [BEAMFLARE_HOST, BEAMFLARE_PORT, "/", { total: 100, conc: 10 }],
        wd: ["127.0.0.1", WORKERD_FW_PORT, "/", { total: 100, conc: 10 }]
      },
      {
        name: "fast-web /docs/getting-started/ (144KB MDX)",
        bf: [BEAMFLARE_HOST, BEAMFLARE_PORT, "/docs/getting-started/", { total: 100, conc: 10 }],
        wd: ["127.0.0.1", WORKERD_FW_PORT, "/docs/getting-started/", { total: 100, conc: 10 }]
      },
      {
        name: "fast-web /signin/ (uncached dynamic SSR)",
        bf: [BEAMFLARE_HOST, BEAMFLARE_PORT, "/signin/", { total: 40, conc: 8 }],
        wd: ["127.0.0.1", WORKERD_FW_PORT, "/signin/", { total: 40, conc: 8 }]
      },
      {
        name: "feature-flags OFREP + FlagOverridesObject DO",
        bf: [
          BEAMFLARE_HOST, BEAMFLARE_PORT, "/ofrep/v1/evaluate/flags",
          {
            total: 100, conc: 10, method: "POST",
            headers: { Host: "flags.beamflare.ts", authorization: `Bearer ${FF_KEY}`, "content-type": "application/json" },
            body: ffBody
          }
        ],
        wd: [
          "127.0.0.1", WORKERD_FF_PORT, "/ofrep/v1/evaluate/flags",
          {
            total: 100, conc: 10, method: "POST",
            headers: { authorization: `Bearer ${FF_KEY}`, "content-type": "application/json" },
            body: ffBody
          }
        ]
      }
    ]

    console.log("2. Running head-to-head workloads...\n")
    const rows = []
    for (const c of cases) {
      const bfRes = await runBench(c.name, ...c.bf)
      const wdRes = await runBench(c.name, ...c.wd)
      rows.push({ name: c.name, bf: bfRes, wd: wdRes })
      console.log(`  [${c.name}]`)
      console.log(`    beamflare (OTP 29): ${bfRes.ok}/${bfRes.total} OK | ${bfRes.rps} req/s | p50=${bfRes.p50}ms  p95=${bfRes.p95}ms`)
      console.log(`    workerd   (C++/V8): ${wdRes.ok}/${wdRes.total} OK | ${wdRes.rps} req/s | p50=${wdRes.p50}ms  p95=${wdRes.p95}ms`)
    }

    const bfRss = getRssMb("bf_mm@100\\.92\\.44\\.124")
    const wdRss = getRssMb("workerd serve")
    console.log("\n3. Resident Memory (RSS) hosting BOTH fast-web + feature-flags:")
    console.log(`    beamflare (single beam.smp + QuePaxa): ${bfRss} MB`)
    console.log(`    workerd   (2x workerd processes):      ${wdRss} MB\n`)
  } finally {
    cleanup()
  }
}

main().catch((err) => {
  console.error("BENCH FAILED:", err)
  process.exit(1)
})
