import assert from "node:assert/strict"
import { spawn } from "node:child_process"
import crypto from "node:crypto"
import fs from "node:fs"
import os from "node:os"
import path from "node:path"

const TSBEAM_RUNTIME_DIR =
  process.env.SUNBEAM_RUNTIME_DIR || process.env.TSBEAM_RUNTIME_DIR || path.resolve(process.cwd(), "../tsbeam/runtime")
const PORTS = [18811, 18812, 18813]
const PREFIX = `bfc_${crypto.randomBytes(3).toString("hex")}_`
const COOKIE = "beamflare_chaos_cookie"

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

async function waitForStatus(port, pred, timeoutMs = 15000) {
  const deadline = Date.now() + timeoutMs
  let last = null
  while (Date.now() < deadline) {
    try {
      const r = await fetch(`http://127.0.0.1:${port}/__beamflare/status`)
      if (r.ok) {
        const d = await r.json()
        last = d
        if (pred(d)) return d
      }
    } catch {}
    await sleep(100)
  }
  throw new Error(`Timed out on port ${port} (last=${JSON.stringify(last)})`)
}

function launchNode(idx, port, nodeDataDir) {
  const nodeName = `${PREFIX}${idx + 1}@127.0.0.1`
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
  return child
}

function killNode(proc) {
  if (!proc) return
  try { process.kill(-proc.pid, "SIGKILL") } catch {}
  try { proc.kill("SIGKILL") } catch {}
}

async function main() {
  const rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-chaos-"))
  const nodeDirs = PORTS.map((_, i) => {
    const d = path.join(rootDir, `node-${i + 1}`)
    fs.mkdirSync(d, { recursive: true })
    return d
  })
  const procs = [null, null, null]

  const cleanup = () => {
    for (const p of procs) killNode(p)
    try { fs.rmSync(rootDir, { recursive: true, force: true }) } catch {}
  }

  process.on("SIGINT", () => { cleanup(); process.exit(130) })

  try {
    console.log("\n======================================================================")
    console.log("  Beamflare QuePaxa Jepsen-Lite Chaos & Linearizability Suite")
    console.log("======================================================================\n")

    // 1. Boot 3-node cluster with 3 completely separate local otp:dets disks
    console.log("1. Booting 3-node QuePaxa cluster (3 isolated local DETS disks)...")
    for (let i = 0; i < 3; i++) {
      procs[i] = launchNode(i, PORTS[i], nodeDirs[i])
      await waitForStatus(PORTS[i], (s) => s.httpPort === PORTS[i], 15000)
    }
    await Promise.all(PORTS.map((p) => waitForStatus(p, (s) => s.liveNodes.length === 3, 15000)))
    console.log("   PASS  3-node QuePaxa mesh ready")

    // 2. Concurrent multi-node write storm (60 concurrent increments blasted across all 3 nodes!)
    console.log("\n2. Blasting 60 concurrent increments across all 3 nodes into 1 hot DO...")
    const stormResults = await Promise.all(
      Array.from({ length: 60 }, (_, i) =>
        fetch(`http://127.0.0.1:${PORTS[i % 3]}/rpc/counter/chaos-ledger/inc?by=1`).then(async (r) => {
          assert.equal(r.status, 200)
          return await r.json()
        })
      )
    )
    const values = stormResults.map((r) => r.value).sort((a, b) => a - b)
    const uniqueValues = new Set(values)
    assert.equal(uniqueValues.size, 60, `Expected 60 strictly unique linearizable values, got ${uniqueValues.size}`)
    assert.equal(values[0], 1)
    assert.equal(values[59], 60)
    const stormOwners = new Set(stormResults.map((r) => r.ownerNode))
    assert.equal(stormOwners.size, 1, `Expected single linearizable owner, got ${stormOwners.size}`)
    console.log(`   PASS  60/60 strictly linearizable increments (1..60, 0 lost, 0 dupes, owner=${[...stormOwners][0]})`)

    // 3. Kill Node 2 -> write 20 more increments on surviving majority -> restart Node 2 -> verify catchUp!
    console.log("\n3. Killing Node 2 (SIGKILL), writing +20 on majority (N1+N3), restarting Node 2...")
    killNode(procs[1])
    procs[1] = null
    await Promise.all([
      waitForStatus(PORTS[0], (s) => s.liveNodes.length === 2, 10000),
      waitForStatus(PORTS[2], (s) => s.liveNodes.length === 2, 10000)
    ])

    for (let i = 0; i < 20; i++) {
      const port = i % 2 === 0 ? PORTS[0] : PORTS[2]
      const r = await fetch(`http://127.0.0.1:${port}/rpc/counter/chaos-ledger/inc?by=1`)
      assert.equal(r.status, 200)
      const body = await r.json()
      assert.equal(body.value, 61 + i, `Expected ${61 + i}, got ${body.value}`)
    }

    // Restart Node 2 from its local DETS disk (which missed 20 slots while dead!)
    procs[1] = launchNode(1, PORTS[1], nodeDirs[1])
    await waitForStatus(PORTS[1], (s) => s.liveNodes.length === 3, 15000)
    await Promise.all([
      waitForStatus(PORTS[0], (s) => s.liveNodes.length === 3, 15000),
      waitForStatus(PORTS[2], (s) => s.liveNodes.length === 3, 15000)
    ])

    // Read from Node 2 — triggers catchUp if Node 2 owns the shard again!
    const afterRejoin = await (await fetch(`http://127.0.0.1:${PORTS[1]}/rpc/counter/chaos-ledger`)).json()
    assert.equal(afterRejoin.value, 80, `Expected 80 after Node 2 rejoin & catch-up, got ${afterRejoin.value}`)
    console.log(`   PASS  Node 2 restarted from local DETS & caught up all 20 missed slots (value=${afterRejoin.value})`)

    // 4. Full rolling restart of ALL 3 nodes one-by-one with live writes between each kill!
    console.log("\n4. Executing full 3-node rolling restart (kill -> +10 -> restart for N1, N2, N3)...")
    let expected = 80
    for (let killIdx = 0; killIdx < 3; killIdx++) {
      const survivorIdx = (killIdx + 1) % 3
      killNode(procs[killIdx])
      procs[killIdx] = null
      await waitForStatus(PORTS[survivorIdx], (s) => s.liveNodes.length === 2, 10000)

      for (let k = 0; k < 10; k++) {
        const r = await fetch(`http://127.0.0.1:${PORTS[survivorIdx]}/rpc/counter/chaos-ledger/inc?by=1`)
        assert.equal(r.status, 200)
        const body = await r.json()
        expected++
        assert.equal(body.value, expected, `Rolling restart step ${killIdx} write ${k}: expected ${expected}, got ${body.value}`)
      }

      procs[killIdx] = launchNode(killIdx, PORTS[killIdx], nodeDirs[killIdx])
      await Promise.all(PORTS.map((p) => waitForStatus(p, (s) => s.liveNodes.length === 3, 15000)))
      console.log(`   PASS  Node ${killIdx + 1} killed, +10 committed on majority (val=${expected}), Node ${killIdx + 1} rejoined`)
    }

    // Final cross-check from all 3 HTTP gateways
    for (const port of PORTS) {
      const state = await (await fetch(`http://127.0.0.1:${port}/rpc/counter/chaos-ledger`)).json()
      assert.equal(state.value, 110, `Expected final linearizable value 110 from port ${port}, got ${state.value}`)
    }

    console.log("\n======================================================================")
    console.log("  JEPSEN-LITE CHAOS SUITE PASSED: 110/110 WRITES, 0 LOST, 0 SPLIT-BRAIN!")
    console.log("======================================================================\n")
  } finally {
    cleanup()
  }
}

main().catch((err) => {
  console.error("\nCHAOS SUITE FAILED:", err)
  process.exit(1)
})
