import assert from "node:assert/strict"
import { spawn } from "node:child_process"
import crypto from "node:crypto"
import fs from "node:fs"
import net from "node:net"
import os from "node:os"
import path from "node:path"

const TSBEAM_RUNTIME_DIR =
  process.env.SUNBEAM_RUNTIME_DIR || process.env.TSBEAM_RUNTIME_DIR || path.resolve(process.cwd(), "../tsbeam/runtime")
const COOKIE = "beamflare_prod_cookie"
const PREFIX = `bf_${crypto.randomBytes(3).toString("hex")}_`
const PORTS = [18781, 18782, 18783]

// Minimal RFC 6455 WebSocket client in plain Node ESM (zero deps)
function connectWs(wsUrl, extraHeaders = {}) {
  return new Promise((resolve, reject) => {
    const u = new URL(wsUrl)
    const key = crypto.randomBytes(16).toString("base64")
    const sock = net.createConnection(Number(u.port), u.hostname, () => {
      let req =
        `GET ${u.pathname}${u.search} HTTP/1.1\r\n` +
        `Host: ${u.host}\r\n` +
        `Upgrade: websocket\r\n` +
        `Connection: Upgrade\r\n` +
        `Sec-WebSocket-Key: ${key}\r\n` +
        `Sec-WebSocket-Version: 13\r\n`
      for (const [k, v] of Object.entries(extraHeaders)) req += `${k}: ${v}\r\n`
      req += "\r\n"
      sock.write(req)
    })

    let upgraded = false
    let buf = Buffer.alloc(0)
    const listeners = []
    const queued = []

    const encodeText = (str) => {
      const payload = Buffer.from(str, "utf8")
      const mask = crypto.randomBytes(4)
      const len = payload.length
      let headLen = 2 + (len >= 126 ? 2 : 0) + 4
      const out = Buffer.alloc(headLen + len)
      out[0] = 0x81
      let off = 2
      if (len < 126) out[1] = 0x80 | len
      else {
        out[1] = 0x80 | 126
        out.writeUInt16BE(len, 2)
        off = 4
      }
      mask.copy(out, off)
      off += 4
      for (let i = 0; i < len; i++) out[off + i] = payload[i] ^ mask[i & 3]
      return out
    }

    const parseFrames = () => {
      while (buf.length >= 2) {
        const opcode = buf[0] & 0x0f
        let len = buf[1] & 0x7f
        let off = 2
        if (len === 126) {
          if (buf.length < 4) break
          len = buf.readUInt16BE(2)
          off = 4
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
      send: (text) => sock.write(encodeText(text)),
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

const waitMsg = (ws, pred, timeoutMs = 5000) =>
  new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error("WS message timeout")), timeoutMs)
    ws.onMessage((raw) => {
      try {
        const obj = JSON.parse(raw)
        if (pred(obj)) {
          clearTimeout(t)
          resolve(obj)
        }
      } catch {}
    })
  })

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

async function waitForStatus(port, pred, timeoutMs = 15000) {
  const deadline = Date.now() + timeoutMs
  let lastData = null
  while (Date.now() < deadline) {
    try {
      const r = await fetch(`http://127.0.0.1:${port}/__beamflare/status`)
      if (r.ok) {
        const data = await r.json()
        lastData = data
        if (pred(data)) return data
      }
    } catch {}
    await sleep(150)
  }
  throw new Error(`Timed out waiting for node on port ${port} (last status: ${JSON.stringify(lastData)})`)
}

async function main() {
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-cluster-"))
  const procs = []

  const cleanup = () => {
    for (const p of procs) {
      try { process.kill(-p.pid, "SIGKILL") } catch {}
      try { p.kill("SIGKILL") } catch {}
    }
    try { fs.rmSync(dataDir, { recursive: true, force: true }) } catch {}
  }

  process.on("SIGINT", () => { cleanup(); process.exit(130) })

  try {
    console.log("\n======================================================================")
    console.log("  Beamflare Multi-Node Production Cluster E2E Test (3 BEAM Nodes)")
    console.log("======================================================================\n")

    // 1. Boot 3 independent BEAM nodes networked over Distributed Erlang (disterl)
    //    EACH node gets its OWN private local DATA_DIR (ZERO shared filesystem!)
    console.log("1. Launching 3 distributed BEAM nodes (QuePaxa + ETS + per-node DETS, ZERO shared disk)...")
    for (let i = 0; i < PORTS.length; i++) {
      const nodeName = `${PREFIX}${i + 1}@127.0.0.1`
      const port = PORTS[i]
      const nodeDataDir = path.join(dataDir, `node-${i + 1}`)
      fs.mkdirSync(nodeDataDir, { recursive: true })
      const child = spawn(
        process.env.SUNBEAM_BIN || "sunbeam",
        ["run", "--name", nodeName, "--cookie", COOKIE, "examples/distributed-task-mesh/node.ts"],
        {
          cwd: process.cwd(),
          env: {
            ...process.env,
            TSBEAM_RUNTIME_DIR,
            PORT: String(port),
            HOST: "127.0.0.1",
            DATA_DIR: nodeDataDir,
            STORAGE_ENGINE: "quepaxa",
            CLUSTER_PREFIX: PREFIX
          },
          stdio: ["ignore", "pipe", "pipe"],
          detached: true
        }
      )
      child.stderr.on("data", (d) => {
        const s = d.toString().trim()
        if (s && !s.includes("warning")) console.error(`   [node${i + 1} stderr] ${s}`)
      })
      procs.push(child)
      await waitForStatus(port, (s) => s.httpPort === port, 15000)
    }

    // Wait for all 3 nodes to auto-discover each other via LocalEpmd!
    const statuses = await Promise.all(
      PORTS.map((port) => waitForStatus(port, (s) => s.liveNodes.length === 3, 20000))
    )
    console.log(`   PASS  3-node disterl mesh formed automatically: [${statuses[0].liveNodes.join(", ")}]`)

    // 2. Cross-Node Strong Consistency & Transparent RPC Routing
    console.log("\n2. Testing cross-node Durable Object RPC (15 calls round-robin across 3 nodes)...")
    const ownersSeen = new Set()
    const httpNodesSeen = new Set()
    let lastValue = 0

    for (let i = 0; i < 15; i++) {
      const port = PORTS[i % 3]
      const r = await fetch(`http://127.0.0.1:${port}/rpc/counter/global-ledger/inc?by=10`)
      assert.equal(r.status, 200)
      const body = await r.json()
      ownersSeen.add(body.ownerNode)
      httpNodesSeen.add(body.handledByHttpNode)
      assert.equal(body.value, (i + 1) * 10, `Expected linearizable value ${(i + 1) * 10}, got ${body.value}`)
      lastValue = body.value
    }

    assert.equal(ownersSeen.size, 1, "Single global DO must have exactly 1 owner node")
    assert.equal(httpNodesSeen.size, 3, "Requests hit all 3 HTTP gateway nodes")
    const ledgerOwner = [...ownersSeen][0]
    console.log(`   PASS  15/15 linearizable RPC increments across 3 nodes -> value=${lastValue}, single owner=${ledgerOwner}`)

    // 3. Multi-Shard Distribution via stub.fetch() across disterl
    console.log("\n3. Testing Rendezvous Hashing shard distribution (12 DOs sent to Node 1)...")
    const shardOwners = new Map()
    for (let i = 0; i < 12; i++) {
      const r = await fetch(`http://127.0.0.1:${PORTS[0]}/http/counter/shard-${i}/inc`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ by: i + 1 })
      })
      assert.equal(r.status, 200)
      const body = await r.json()
      assert.equal(body.value, i + 1)
      shardOwners.set(body.ownerNode, (shardOwners.get(body.ownerNode) || 0) + 1)
    }
    assert.ok(shardOwners.size >= 2, `Expected shards distributed across >=2 nodes, got ${shardOwners.size}`)
    const node1Status = await (await fetch(`http://127.0.0.1:${PORTS[0]}/__beamflare/status`)).json()
    assert.ok(node1Status.remoteHops > 0, `Expected Node 1 remote disterl hops > 0, got ${node1Status.remoteHops}`)
    console.log(
      `   PASS  12 DOs sharded across ${shardOwners.size} nodes (${[...shardOwners.entries()].map(([n, c]) => `${n.split("@")[0]}=${c}`).join(", ")}), Node 1 remote disterl hops=${node1Status.remoteHops}`
    )

    // 4. Cross-Node Live WebSocket Chat (cloudflare/workers-chat-demo across all 3 nodes!)
    console.log("\n4. Testing real-time WebSocket ChatRoom across ALL 3 nodes (Alice@N1, Bob@N2, Carol@N3)...")
    const alice = await connectWs(`ws://127.0.0.1:${PORTS[0]}/api/room/prod-lobby/websocket`, { "CF-Connecting-IP": "10.1.0.1" })
    const bob = await connectWs(`ws://127.0.0.1:${PORTS[1]}/api/room/prod-lobby/websocket`, { "CF-Connecting-IP": "10.1.0.2" })
    const carol = await connectWs(`ws://127.0.0.1:${PORTS[2]}/api/room/prod-lobby/websocket`, { "CF-Connecting-IP": "10.1.0.3" })

    const aReady = waitMsg(alice, (m) => m.ready === true)
    alice.send(JSON.stringify({ name: "Alice_Node1" }))
    await aReady

    const bReady = waitMsg(bob, (m) => m.ready === true)
    bob.send(JSON.stringify({ name: "Bob_Node2" }))
    await bReady

    const cReady = waitMsg(carol, (m) => m.ready === true)
    carol.send(JSON.stringify({ name: "Carol_Node3" }))
    await cReady

    await sleep(40)

    const bobGot = waitMsg(bob, (m) => m.name === "Alice_Node1" && m.message === "hello across 3 BEAM nodes!")
    const carolGot = waitMsg(carol, (m) => m.name === "Alice_Node1" && m.message === "hello across 3 BEAM nodes!")
    alice.send(JSON.stringify({ message: "hello across 3 BEAM nodes!" }))
    await Promise.all([bobGot, carolGot])

    alice.close()
    bob.close()
    carol.close()
    console.log("   PASS  Alice (Node 1) -> Bob (Node 2) & Carol (Node 3) live WebSocket broadcast verified!")

    // 5. Production Node Crash & Automatic Failover with SQLite Persistence!
    console.log(`\n5. Simulating production outage: killing owner node '${ledgerOwner}' (SIGKILL)...`)
    const ownerIdx = statuses.findIndex((s) => s.node === ledgerOwner)
    assert.ok(ownerIdx !== -1, "Could not locate owner node index")
    try { process.kill(-procs[ownerIdx].pid, "SIGKILL") } catch {}
    try { procs[ownerIdx].kill("SIGKILL") } catch {}

    const survivorIdx = (ownerIdx + 1) % 3
    const survivorPort = PORTS[survivorIdx]
    const afterCrash = await waitForStatus(survivorPort, (s) => s.liveNodes.length === 2, 10000)
    console.log(`   Surviving cluster detected NodeDown: [${afterCrash.liveNodes.join(", ")}]`)

    const failoverRes = await fetch(`http://127.0.0.1:${survivorPort}/rpc/counter/global-ledger/inc?by=50`)
    assert.equal(failoverRes.status, 200)
    const failoverBody = await failoverRes.json()
    assert.notEqual(failoverBody.ownerNode, ledgerOwner, "Owner must fail over to a surviving node")
    assert.equal(failoverBody.value, 200, `Expected QuePaxa-replicated value 150 + 50 = 200, got ${failoverBody.value}`)

    const survivorStatus = await (await fetch(`http://127.0.0.1:${survivorPort}/__beamflare/status`)).json()
    assert.equal(survivorStatus.storageEngine, "quepaxa")
    assert.ok(survivorStatus.quepaxa.lastSlot >= 15, `Expected replicated QuePaxa log slots >= 15, got ${survivorStatus.quepaxa.lastSlot}`)
    console.log(
      `   PASS  ZERO-SHARED-DISK failover to '${failoverBody.ownerNode}' via QuePaxa+DETS (150 + 50 = ${failoverBody.value}, slots=${survivorStatus.quepaxa.lastSlot}, phase0=${survivorStatus.quepaxa.phase0FastDecisions}, phase2=${survivorStatus.quepaxa.phase2SlowDecisions})!`
    )

    console.log("\n======================================================================")
    console.log("  ALL 5 MULTI-NODE PRODUCTION CLUSTER E2E TESTS PASSED!")
    console.log("======================================================================\n")
  } finally {
    cleanup()
  }
}

main().catch((err) => {
  console.error("\nCLUSTER E2E TEST FAILED:", err)
  process.exit(1)
})
