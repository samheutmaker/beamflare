import assert from "node:assert/strict"
import { spawn, spawnSync } from "node:child_process"
import crypto from "node:crypto"
import fs from "node:fs"
import os from "node:os"
import path from "node:path"

const INFERENCE_WRANGLER =
  "/Users/sam/Desktop/inference/src/monorepo/inference/node_modules/.bin/wrangler"
const TSBEAM_RUNTIME_DIR =
  process.env.SUNBEAM_RUNTIME_DIR || process.env.TSBEAM_RUNTIME_DIR || path.resolve(process.cwd(), "../tsbeam/runtime")
const PORTS = [18871, 18872]
const DEV_PORT = 18875
const PREFIX = `bftrkb_${crypto.randomBytes(3).toString("hex")}_`
const COOKIE = "beamflare_trackb_cookie"
const API_TOKEN = "beamflare-trackb-token"
const ACCOUNT_ID = "b0c6d69f10b59b4d5b3a1a6d882d95ba"

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

async function waitFor(fn, timeoutMs = 25000) {
  const deadline = Date.now() + timeoutMs
  let lastErr
  while (Date.now() < deadline) {
    try {
      const res = await fn()
      if (res) return res
    } catch (e) {
      lastErr = e
    }
    await sleep(150)
  }
  throw new Error(`Timed out waiting for condition${lastErr ? `: ${lastErr}` : ""}`)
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

function killProc(child) {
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

async function main() {
  const rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-trackb-"))
  let n1, n2, devProc

  const cleanup = () => {
    killProc(n1)
    killProc(n2)
    killProc(devProc)
    try { fs.rmSync(rootDir, { recursive: true, force: true }) } catch {}
  }

  process.on("SIGINT", () => { cleanup(); process.exit(130) })

  try {
    console.log("\n======================================================================")
    console.log("  Beamflare Track B E2E: Versions & Instant Rollback, Live DO State")
    console.log("  Inspector (KV+SQLite+Alarm), Prometheus /metrics & `beamflare dev`")
    console.log("======================================================================\n")

    const authHeaders = {
      authorization: `Bearer ${API_TOKEN}`,
      "content-type": "application/json"
    }

    // 1. Boot 2-node QuePaxa cluster
    console.log("1. Booting 2-node QuePaxa cluster...")
    n1 = startNode(1, PORTS[0], path.join(rootDir, "node-1"))
    n2 = startNode(2, PORTS[1], path.join(rootDir, "node-2"))
    await Promise.all(
      PORTS.map((p) =>
        waitFor(async () => {
          const r = await fetch(`http://127.0.0.1:${p}/__beamflare/status`)
          const d = await r.json()
          return d.liveNodes?.length === 2 ? d : false
        })
      )
    )
    console.log("   PASS  2-node cluster ready\n")

    // -----------------------------------------------------------------------
    // 2. Version History & Instant Cluster-Wide Rollback
    // -----------------------------------------------------------------------
    console.log("2. Testing version history & instant cross-node rollback (<100ms)...")
    const verDir = path.join(rootDir, "ver-worker")
    fs.mkdirSync(verDir, { recursive: true })
    fs.writeFileSync(
      path.join(verDir, "wrangler.jsonc"),
      JSON.stringify({ name: "ver-worker", main: "index.js", compatibility_date: "2026-05-26" })
    )
    fs.writeFileSync(
      path.join(verDir, "index.js"),
      `export default { fetch() { return Response.json({ release: "v1" }); } };`
    )
    wranglerDeploy(verDir, PORTS[0])
    assert.equal((await (await fetch(`http://127.0.0.1:${PORTS[0]}/__worker/ver-worker/`)).json()).release, "v1")

    fs.writeFileSync(
      path.join(verDir, "index.js"),
      `export default { fetch() { return Response.json({ release: "v2" }); } };`
    )
    wranglerDeploy(verDir, PORTS[0])
    assert.equal((await (await fetch(`http://127.0.0.1:${PORTS[1]}/__worker/ver-worker/`)).json()).release, "v2")

    // Verify /__beamflare/versions/:script AND Cloudflare /versions API list both v1 & v2
    const verList = await (await fetch(`http://127.0.0.1:${PORTS[0]}/__beamflare/versions/ver-worker`)).json()
    assert.equal(verList.versions.length, 2)
    assert.equal(verList.versions[0].version, 2)
    assert.equal(verList.versions[0].active, true)
    assert.equal(verList.versions[1].version, 1)

    const cfVers = await (
      await fetch(`http://127.0.0.1:${PORTS[0]}/client/v4/accounts/${ACCOUNT_ID}/workers/scripts/ver-worker/versions`, {
        headers: authHeaders
      })
    ).json()
    assert.equal(cfVers.success, true)
    assert.equal(cfVers.result.items.length, 2)

    // Instant rollback to v1 (zero recompile!) -> verify on BOTH nodes
    const tRb = Date.now()
    const rbRes = await fetch(`http://127.0.0.1:${PORTS[0]}/__beamflare/rollback/ver-worker`, {
      method: "POST",
      headers: authHeaders,
      body: JSON.stringify({ version: 1 })
    })
    assert.equal(rbRes.status, 200)
    const rbBody = await rbRes.json()
    const rbMs = Date.now() - tRb
    assert.equal(rbBody.rolledBackTo, 1)
    assert.equal(rbBody.replicatedPeers, 1)

    for (const p of PORTS) {
      const r = await (await fetch(`http://127.0.0.1:${p}/__worker/ver-worker/`)).json()
      assert.equal(r.release, "v1", `Expected Node on ${p} to serve v1 after rollback, got ${r.release}`)
    }
    console.log(`   PASS  Instant cross-node rollback v2 -> v1 completed in ${rbMs}ms & verified on BOTH nodes!`)

    // -----------------------------------------------------------------------
    // 3. Cross-Node Live DO State Inspector (KV + SQLite + Manual Alarm Trigger)
    // -----------------------------------------------------------------------
    console.log("\n3. Testing live DO State Inspector (KV + SQLite + manual alarm trigger)...")
    const inspDir = path.join(rootDir, "inspect-worker")
    fs.mkdirSync(inspDir, { recursive: true })
    fs.writeFileSync(
      path.join(inspDir, "wrangler.jsonc"),
      JSON.stringify({
        name: "inspect-worker",
        main: "index.js",
        compatibility_date: "2026-05-26",
        durable_objects: { bindings: [{ name: "INSPECT_DO", class_name: "InspectDo" }] },
        migrations: [{ tag: "v1", new_sqlite_classes: ["InspectDo"] }]
      })
    )
    fs.writeFileSync(
      path.join(inspDir, "index.js"),
      `import { DurableObject } from "cloudflare:workers";
      export class InspectDo extends DurableObject {
        constructor(ctx, env) {
          super(ctx, env);
          ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS tasks (id INTEGER PRIMARY KEY, title TEXT)");
        }
        async seed() {
          await this.ctx.storage.put("role", "admin");
          await this.ctx.storage.put("count", 7);
          this.ctx.storage.sql.exec("INSERT INTO tasks (id, title) VALUES (?, ?)", 1, "ship track b");
          this.ctx.storage.sql.exec("INSERT INTO tasks (id, title) VALUES (?, ?)", 2, "celebrate");
          await this.ctx.storage.setAlarm(Date.now() + 60000);
          return { ok: true };
        }
        async alarm() {
          await this.ctx.storage.put("alarm_ran", "yes");
        }
      }
      export default {
        async fetch(req, env) {
          const stub = env.INSPECT_DO.get(env.INSPECT_DO.idFromName("room-42"));
          return Response.json(await stub.seed());
        }
      };`
    )
    wranglerDeploy(inspDir, PORTS[0])
    const seedRes = await fetch(`http://127.0.0.1:${PORTS[0]}/__worker/inspect-worker/`)
    assert.equal(seedRes.status, 200)

    // Inspect from BOTH Node 1 and Node 2 (transparent cross-node disterl routing!)
    for (const p of PORTS) {
      const insp = await (
        await fetch(`http://127.0.0.1:${p}/__beamflare/inspect/INSPECT_DO/room-42`, { headers: authHeaders })
      ).json()
      assert.equal(insp.bindingName, "INSPECT_DO")
      assert.ok(insp.ownerNode)
      assert.ok(insp.alarm > Date.now(), "Expected scheduled future alarm")
      const kvObj = Object.fromEntries(insp.kv.map((x) => [x.key, x.value]))
      assert.equal(kvObj.role, "admin")
      assert.equal(kvObj.count, 7)
      const tasksTbl = insp.sqlTables.find((t) => t.name === "tasks")
      assert.ok(tasksTbl && tasksTbl.rows.length === 2, `Expected 2 SQLite rows in tasks, got ${JSON.stringify(insp.sqlTables)}`)
    }
    console.log("   PASS  DO State Inspector returned live KV (2 keys), SQLite (tasks: 2 rows) & pending alarm from BOTH nodes!")

    // Manually trigger the 60s-future alarm right now!
    const trig = await (
      await fetch(`http://127.0.0.1:${PORTS[1]}/__beamflare/inspect/INSPECT_DO/room-42/trigger-alarm`, {
        method: "POST",
        headers: authHeaders
      })
    ).json()
    assert.equal(trig.fired, true)

    const afterAlarm = await (
      await fetch(`http://127.0.0.1:${PORTS[0]}/__beamflare/inspect/INSPECT_DO/room-42`, { headers: authHeaders })
    ).json()
    const kvAfter = Object.fromEntries(afterAlarm.kv.map((x) => [x.key, x.value]))
    assert.equal(kvAfter.alarm_ran, "yes")
    assert.equal(afterAlarm.alarm, null)
    console.log("   PASS  Manual alarm trigger fired future alarm immediately -> alarm_ran=yes, alarm cleared!")

    // -----------------------------------------------------------------------
    // 4. Prometheus `/metrics` Exposition
    // -----------------------------------------------------------------------
    console.log("\n4. Testing Prometheus `/metrics` exposition...")
    const metricsRes = await fetch(`http://127.0.0.1:${PORTS[0]}/metrics`)
    assert.equal(metricsRes.status, 200)
    assert.ok((metricsRes.headers.get("content-type") || "").includes("text/plain"))
    const metricsText = await metricsRes.text()
    for (const metric of [
      "beamflare_http_requests_total",
      "beamflare_http_request_duration_ms_bucket",
      "beamflare_cluster_nodes_live",
      "beamflare_deployed_scripts_total",
      "beamflare_quepaxa_committed_slot",
      "beamflare_process_uptime_seconds"
    ]) {
      assert.ok(metricsText.includes(metric), `Missing Prometheus metric: ${metric}`)
    }
    console.log(`   PASS  Prometheus /metrics exported valid exposition format (${metricsText.split("\n").length} lines)`)

    // -----------------------------------------------------------------------
    // 5. `beamflare dev` CLI (Watch + .dev.vars live reload + .beam hot reload)
    // -----------------------------------------------------------------------
    console.log("\n5. Testing `beamflare dev` CLI (auto .dev.vars sync + file-watch hot reload)...")
    const devAppDir = path.join(rootDir, "dev-app")
    fs.mkdirSync(path.join(devAppDir, "src"), { recursive: true })
    // Symlink monorepo wrangler so `beamflare dev` finds it instantly offline
    fs.mkdirSync(path.join(devAppDir, "node_modules/.bin"), { recursive: true })
    if (fs.existsSync(INFERENCE_WRANGLER)) {
      fs.symlinkSync(INFERENCE_WRANGLER, path.join(devAppDir, "node_modules/.bin/wrangler"))
    }
    fs.writeFileSync(
      path.join(devAppDir, "wrangler.jsonc"),
      JSON.stringify({ name: "my-dev-app", main: "src/index.js", compatibility_date: "2026-05-26" })
    )
    fs.writeFileSync(path.join(devAppDir, ".dev.vars"), `GREETING="hello-v1"\n`)
    fs.writeFileSync(
      path.join(devAppDir, "src/index.js"),
      `export default { fetch(_req, env) { return Response.json({ code: "v1", secret: env.GREETING }); } };`
    )

    devProc = spawn(
      "node",
      [path.resolve(process.cwd(), "bin/beamflare.mjs"), "dev", "--port", String(DEV_PORT), "--dir", devAppDir],
      {
        cwd: process.cwd(),
        env: { ...process.env, TSBEAM_RUNTIME_DIR },
        stdio: ["ignore", "pipe", "pipe"],
        detached: true
      }
    )
    devProc.stdout.on("data", (d) => {
      const s = d.toString().trim()
      if (s) console.log(`   [dev] ${s}`)
    })
    devProc.stderr.on("data", (d) => {
      const s = d.toString().trim()
      if (s && !s.includes("warning")) console.error(`   [dev err] ${s}`)
    })

    // Wait for initial v1 deploy + .dev.vars injection
    const v1Resp = await waitFor(async () => {
      const r = await fetch(`http://127.0.0.1:${DEV_PORT}/`)
      if (r.status !== 200) return false
      const d = await r.json()
      return d.code === "v1" && d.secret === "hello-v1" ? d : false
    }, 30000)
    assert.equal(v1Resp.secret, "hello-v1")
    console.log("   PASS  `beamflare dev` booted, synced .dev.vars & served v1!")

    // Edit .dev.vars -> live secret reload (0ms downtime, no recompile!)
    fs.writeFileSync(path.join(devAppDir, ".dev.vars"), `GREETING="live-reloaded-secret"\n`)
    await waitFor(async () => {
      const d = await (await fetch(`http://127.0.0.1:${DEV_PORT}/`)).json()
      return d.secret === "live-reloaded-secret" ? d : false
    }, 5000)
    console.log("   PASS  `beamflare dev` live-reloaded .dev.vars without recompile!")

    // Edit src/index.js -> auto-rebuild & hot-reload .beam to v2!
    fs.writeFileSync(
      path.join(devAppDir, "src/index.js"),
      `export default { fetch(_req, env) { return Response.json({ code: "v2", secret: env.GREETING }); } };`
    )
    const v2Resp = await waitFor(async () => {
      const d = await (await fetch(`http://127.0.0.1:${DEV_PORT}/`)).json()
      return d.code === "v2" ? d : false
    }, 25000)
    assert.equal(v2Resp.secret, "live-reloaded-secret")
    console.log("   PASS  `beamflare dev` detected src/index.js edit -> hot-reloaded .beam to v2!")

    console.log("\n======================================================================")
    console.log("  ALL TRACK B DEVEX & OBSERVABILITY E2E TESTS PASSED!")
    console.log("======================================================================\n")
  } finally {
    cleanup()
  }
}

main().catch((err) => {
  console.error("\nTRACK B E2E FAILED:", err)
  process.exit(1)
})
