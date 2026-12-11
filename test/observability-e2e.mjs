import assert from "node:assert/strict"
import { spawn } from "node:child_process"
import crypto from "node:crypto"
import fs from "node:fs"
import net from "node:net"
import os from "node:os"
import path from "node:path"

const TSBEAM_RUNTIME_DIR =
  process.env.SUNBEAM_RUNTIME_DIR || process.env.TSBEAM_RUNTIME_DIR || path.resolve(process.cwd(), "../tsbeam/runtime")
const PORTS = [18801, 18802]
const PREFIX = `bfo_${crypto.randomBytes(3).toString("hex")}_`
const COOKIE = "beamflare_obs_cookie"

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
    await sleep(150)
  }
  throw new Error(`Timed out waiting for node on port ${port}`)
}

function connectRawWs(wsUrl) {
  return new Promise((resolve, reject) => {
    const u = new URL(wsUrl)
    const key = crypto.randomBytes(16).toString("base64")
    const sock = net.createConnection(Number(u.port), u.hostname, () => {
      sock.write(
        `GET ${u.pathname}${u.search} HTTP/1.1\r\n` +
        `Host: ${u.host}\r\n` +
        `Upgrade: websocket\r\n` +
        `Connection: Upgrade\r\n` +
        `Sec-WebSocket-Key: ${key}\r\n` +
        `Sec-WebSocket-Version: 13\r\n\r\n`
      )
    })
    let upgraded = false
    let buf = Buffer.alloc(0)
    const listeners = []
    const queued = []
    const parseFrames = () => {
      while (buf.length >= 2) {
        const opcode = buf[0] & 0x0f
        let len = buf[1] & 0x7f
        let off = 2
        if (len === 126) {
          if (buf.length < 4) break
          len = buf.readUInt16BE(2)
          off = 4
        } else if (len === 127) {
          if (buf.length < 10) break
          len = buf.readUInt32BE(2) * 0x100000000 + buf.readUInt32BE(6)
          off = 10
        }
        if (buf.length < off + len) break
        const payload = buf.subarray(off, off + len)
        buf = buf.subarray(off + len)
        if (opcode === 0x1) {
          const text = payload.toString("utf8")
          if (listeners.length === 0) queued.push(text)
          else for (const cb of listeners) cb(text)
        }
      }
    }
    const client = {
      close: () => { try { sock.destroy() } catch {} },
      onMessage: (cb) => {
        listeners.push(cb)
        while (queued.length > 0) cb(queued.shift())
      }
    }
    sock.on("data", (chunk) => {
      buf = Buffer.concat([buf, chunk])
      if (!upgraded) {
        const idx = buf.indexOf("\r\n\r\n")
        if (idx === -1) return
        const head = buf.subarray(0, idx).toString("utf8")
        buf = buf.subarray(idx + 4)
        if (!head.includes("101")) {
          reject(new Error(`WS upgrade failed: ${head.split("\r\n")[0]}`))
          sock.destroy()
          return
        }
        upgraded = true
        resolve(client)
        parseFrames()
      } else {
        parseFrames()
      }
    })
    sock.on("error", (e) => { if (!upgraded) reject(e) })
  })
}

async function main() {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-obs-"))
  const procs = []
  let tailProc = null

  const cleanup = () => {
    if (tailProc) {
      try { tailProc.kill("SIGKILL") } catch {}
    }
    for (const p of procs) {
      try { process.kill(-p.pid, "SIGKILL") } catch {}
      try { p.kill("SIGKILL") } catch {}
    }
    try { fs.rmSync(tmpDir, { recursive: true, force: true }) } catch {}
  }

  process.on("SIGINT", () => { cleanup(); process.exit(130) })

  try {
    console.log("\n======================================================================")
    console.log("  Beamflare Dashboard + Cluster Telemetry + `wrangler tail` E2E Test")
    console.log("======================================================================\n")

    // 1. Boot 2 distributed QuePaxa BEAM nodes
    console.log("1. Booting 2 distributed beamflare nodes (ports 18801 & 18802)...")
    for (let i = 0; i < PORTS.length; i++) {
      const nodeData = path.join(tmpDir, `node-${i + 1}`)
      fs.mkdirSync(nodeData, { recursive: true })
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
            DATA_DIR: nodeData,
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
    await Promise.all(PORTS.map((port) => waitForStatus(port, (s) => s.liveNodes.length === 2, 15000)))
    console.log("   PASS  2-node cluster meshed over disterl")

    // 2. Dashboard HTML + Shard Inspector
    console.log("\n2. Verifying /__beamflare/dashboard HTML & /__beamflare/shard inspector...")
    const dashRes = await fetch(`http://127.0.0.1:${PORTS[0]}/__beamflare/dashboard`)
    assert.equal(dashRes.status, 200)
    const html = await dashRes.text()
    assert.equal(html.includes("Cluster Control Plane"), true)
    assert.equal(html.includes("QuePaxa Phase 0 vs Phase 2"), true)

    const shardRes = await fetch(`http://127.0.0.1:${PORTS[0]}/__beamflare/shard?binding=COUNTERS&name=obs-counter`)
    assert.equal(shardRes.status, 200)
    const shard = await shardRes.json()
    assert.match(shard.objectId, /^[0-9a-f]{64}$/)
    assert.equal(shard.liveNodes.length, 2)
    console.log(`   PASS  Dashboard served (${html.length} bytes), shard 'COUNTERS/obs-counter' -> ${shard.ownerNode}`)

    // 3. Live WebSocket Event Stream (`WS /__beamflare/events`) cross-node via pgBroadcast!
    console.log("\n3. Verifying live WS /__beamflare/events receives cross-node events via pgBroadcast...")
    const ws = await connectRawWs(`ws://127.0.0.1:${PORTS[0]}/__beamflare/events`)
    const received = []
    ws.onMessage((raw) => {
      try { received.push(JSON.parse(raw)) } catch {}
    })

    // Fire an RPC request on Node 2 while watching Node 1's event WebSocket!
    await sleep(100)
    const incRes = await fetch(`http://127.0.0.1:${PORTS[1]}/rpc/counter/obs-counter/inc?by=7`)
    assert.equal(incRes.status, 200)
    const incBody = await incRes.json()
    assert.equal(incBody.value, 7)

    // Wait up to 3s for snapshot + http_request + quepaxa_decision events on Node 1 WS!
    const deadline = Date.now() + 3000
    while (Date.now() < deadline) {
      const hasSnap = received.some((m) => m.type === "snapshot")
      const hasHttp = received.some((m) => m.type === "event" && m.event.kind === "http_request")
      const hasQp = received.some((m) => m.type === "event" && m.event.kind === "quepaxa_decision")
      if (hasSnap && hasHttp && hasQp) break
      await sleep(50)
    }
    ws.close()

    assert.equal(received.some((m) => m.type === "snapshot"), true, "Expected initial snapshot frame")
    assert.equal(
      received.some((m) => m.type === "event" && m.event.kind === "http_request"),
      true,
      "Expected cross-node http_request event on Node 1 WS"
    )
    assert.equal(
      received.some((m) => m.type === "event" && m.event.kind === "quepaxa_decision"),
      true,
      "Expected cross-node quepaxa_decision event on Node 1 WS"
    )
    console.log(`   PASS  Node 1 WS received snapshot + cross-node http_request + quepaxa_decision (${received.length} frames)`)

    // 4. Aggregated Multi-Node Cluster Snapshot (`GET /__beamflare/cluster`)
    console.log("\n4. Verifying GET /__beamflare/cluster aggregates live telemetry across ALL nodes...")
    const clusterRes = await fetch(`http://127.0.0.1:${PORTS[0]}/__beamflare/cluster`)
    assert.equal(clusterRes.status, 200)
    const snap = await clusterRes.json()
    assert.equal(snap.nodes.length, 2)
    const allObjects = snap.nodes.flatMap((n) => n.objects || [])
    assert.ok(allObjects.some((o) => o.bindingName === "COUNTERS" && o.name === "obs-counter"), "Expected active DO in cluster snapshot")
    const totalSlots = Math.max(...snap.nodes.map((n) => n.quepaxa?.lastSlot || 0))
    assert.ok(totalSlots >= 1, `Expected QuePaxa lastSlot >= 1, got ${totalSlots}`)
    console.log(`   PASS  Cluster snapshot reports 2 nodes, ${allObjects.length} live DO(s), QuePaxa slot #${totalSlots}`)

    // 5. Real Official `npx wrangler tail --format json` streaming live cross-node traces!
    console.log("\n5. Verifying official `npx wrangler tail --format json` streams live TraceItems...")
    let tailStdout = ""
    let tailConnected = false
    tailProc = spawn("npx", ["--yes", "wrangler", "tail", "--format", "json"], {
      cwd: path.resolve(process.cwd(), "examples/cloudflare-hello-world-do"),
      env: {
        ...process.env,
        CLOUDFLARE_API_BASE_URL: `http://127.0.0.1:${PORTS[0]}/client/v4`,
        CLOUDFLARE_ACCOUNT_ID: "00000000000000000000000000000000",
        CLOUDFLARE_API_TOKEN: "beamflare-local-token",
        WRANGLER_SEND_METRICS: "false"
      },
      stdio: ["ignore", "pipe", "pipe"]
    })
    tailProc.stdout.on("data", (d) => {
      tailStdout += d.toString("utf8")
    })
    tailProc.stderr.on("data", (d) => {
      const s = d.toString("utf8")
      if (s.includes("Connected to") || s.includes("waiting for logs")) tailConnected = true
    })

    // Wait for wrangler tail to establish its `trace-v1` WebSocket
    const tailWaitDeadline = Date.now() + 15000
    while (Date.now() < tailWaitDeadline && !tailConnected) {
      await sleep(150)
    }
    await sleep(300)

    // Fire a live request against Node 2 -> pgBroadcast -> Node 1 `wrangler tail` WebSocket!
    const tailReq = await fetch(`http://127.0.0.1:${PORTS[1]}/rpc/counter/wrangler-tail-check/inc?by=99`)
    assert.equal(tailReq.status, 200)

    const traceDeadline = Date.now() + 5000
    while (Date.now() < traceDeadline && !tailStdout.includes("wrangler-tail-check")) {
      await sleep(100)
    }

    assert.equal(
      tailStdout.includes("wrangler-tail-check"),
      true,
      `Expected official wrangler tail JSON output to include 'wrangler-tail-check', got:\n${tailStdout}`
    )
    console.log("   PASS  Official `wrangler tail --format json` streamed live cross-node TraceItem from Node 2!")

    console.log("\n======================================================================")
    console.log("  ALL DASHBOARD, CLUSTER TELEMETRY & `wrangler tail` E2E TESTS PASSED!")
    console.log("======================================================================\n")
  } finally {
    cleanup()
  }
}

main().catch((err) => {
  console.error("\nOBSERVABILITY E2E TEST FAILED:", err)
  process.exit(1)
})
