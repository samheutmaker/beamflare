import assert from "node:assert/strict"
import { spawn } from "node:child_process"
import crypto from "node:crypto"
import fs from "node:fs"
import os from "node:os"
import path from "node:path"

const TSBEAM_RUNTIME_DIR =
  process.env.SUNBEAM_RUNTIME_DIR || process.env.TSBEAM_RUNTIME_DIR || path.resolve(process.cwd(), "../tsbeam/runtime")
const PORTS = [18821, 18822, 18823]
const PREFIX = `bfl_${crypto.randomBytes(3).toString("hex")}_`
const COOKIE = "beamflare_load_cookie"

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

async function waitForStatus(port, pred, timeoutMs = 15000) {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    try {
      const r = await fetch(`http://127.0.0.1:${port}/__beamflare/status`)
      if (r.ok) {
        const d = await r.json()
        if (pred(d)) return d
      }
    } catch {}
    await sleep(100)
  }
  throw new Error(`Timed out on port ${port}`)
}

const pct = (sorted, p) => sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * p))]

async function main() {
  const rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-load-"))
  const procs = []
  const cleanup = () => {
    for (const p of procs) {
      try { process.kill(-p.pid, "SIGKILL") } catch {}
      try { p.kill("SIGKILL") } catch {}
    }
    try { fs.rmSync(rootDir, { recursive: true, force: true }) } catch {}
  }

  try {
    console.log("\n======================================================================")
    console.log("  Beamflare 3-Node QuePaxa Load & Concurrency Benchmark")
    console.log("======================================================================\n")

    for (let i = 0; i < 3; i++) {
      const d = path.join(rootDir, `node-${i + 1}`)
      fs.mkdirSync(d, { recursive: true })
      const child = spawn(
        process.env.SUNBEAM_BIN || "sunbeam",
        ["run", "--name", `${PREFIX}${i + 1}@127.0.0.1`, "--cookie", COOKIE, "examples/distributed-task-mesh/node.ts"],
        {
          cwd: process.cwd(),
          env: {
            ...process.env,
            TSBEAM_RUNTIME_DIR,
            PORT: String(PORTS[i]),
            HOST: "127.0.0.1",
            DATA_DIR: d,
            STORAGE_ENGINE: "quepaxa",
            CLUSTER_PREFIX: PREFIX
          },
          stdio: ["ignore", "pipe", "pipe"],
          detached: true
        }
      )
      procs.push(child)
      await waitForStatus(PORTS[i], (s) => s.httpPort === PORTS[i], 15000)
    }
    await Promise.all(PORTS.map((p) => waitForStatus(p, (s) => s.liveNodes.length === 3, 15000)))

    // Drive 400 requests across 100 distinct Durable Objects at concurrency 20
    const TOTAL_REQS = 400
    const NUM_OBJECTS = 100
    const CONCURRENCY = 20
    const latencies = []
    let errors = 0
    let idx = 0

    const t0 = performance.now()
    await Promise.all(
      Array.from({ length: CONCURRENCY }, async () => {
        while (true) {
          const n = idx++
          if (n >= TOTAL_REQS) break
          const port = PORTS[n % 3]
          const objName = `load-do-${n % NUM_OBJECTS}`
          const s0 = performance.now()
          try {
            const r = await fetch(`http://127.0.0.1:${port}/rpc/counter/${objName}/inc?by=1`)
            if (r.status !== 200) errors++
            else await r.json()
          } catch {
            errors++
          }
          latencies.push(performance.now() - s0)
        }
      })
    )
    const elapsedMs = performance.now() - t0
    latencies.sort((a, b) => a - b)

    const snap = await (await fetch(`http://127.0.0.1:${PORTS[0]}/__beamflare/cluster`)).json()
    const activeTotal = snap.nodes.reduce((a, n) => a + (n.activeObjects || 0), 0)
    const totalHops = snap.nodes.reduce((a, n) => a + (n.remoteHops || 0), 0)
    const maxSlot = Math.max(...snap.nodes.map((n) => n.quepaxa?.lastSlot || 0))
    const p0Total = snap.nodes.reduce((a, n) => a + (n.quepaxa?.phase0FastDecisions || 0), 0)
    const p2Total = snap.nodes.reduce((a, n) => a + (n.quepaxa?.phase2SlowDecisions || 0), 0)

    assert.equal(errors, 0, `Expected 0 errors under load, got ${errors}`)
    assert.equal(activeTotal, NUM_OBJECTS, `Expected ${NUM_OBJECTS} active DOs across cluster, got ${activeTotal}`)

    console.log(`  Requests       : ${TOTAL_REQS} across ${NUM_OBJECTS} Durable Objects (concurrency=${CONCURRENCY})`)
    console.log(`  Errors         : ${errors}`)
    console.log(`  Elapsed        : ${elapsedMs.toFixed(1)}ms (${((TOTAL_REQS / elapsedMs) * 1000).toFixed(1)} req/s)`)
    console.log(`  Latency        : p50=${pct(latencies, 0.5).toFixed(1)}ms  p95=${pct(latencies, 0.95).toFixed(1)}ms  p99=${pct(latencies, 0.99).toFixed(1)}ms`)
    console.log(`  Cluster spread : ${snap.nodes.map((n) => `${n.node.split("@")[0]}=${n.activeObjects} DOs`).join(", ")}`)
    console.log(`  disterl hops   : ${totalHops}`)
    console.log(`  QuePaxa log    : slot #${maxSlot} (Phase 0 fast=${p0Total}, Phase 2 slow=${p2Total})`)
    console.log("\n  LOAD BENCHMARK PASSED WITH 0 ERRORS!\n")
  } finally {
    cleanup()
  }
}

main().catch((err) => {
  console.error("\nLOAD BENCHMARK FAILED:", err)
  process.exit(1)
})
