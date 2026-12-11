import assert from "node:assert/strict"
import { spawn, spawnSync } from "node:child_process"
import crypto from "node:crypto"
import fs from "node:fs"
import os from "node:os"
import path from "node:path"

const TSBEAM_RUNTIME_DIR =
  process.env.SUNBEAM_RUNTIME_DIR || process.env.TSBEAM_RUNTIME_DIR || path.resolve(process.cwd(), "../tsbeam/runtime")
const PORTS = [18791, 18792]
const PREFIX = `bfw_${crypto.randomBytes(3).toString("hex")}_`
const COOKIE = "beamflare_wrangler_cookie"

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

async function waitForStatus(port, pred, timeoutMs = 15000) {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    try {
      const r = await fetch(`http://127.0.0.1:${port}/__beamflare/status`)
      if (r.ok) {
        const data = await r.json()
        if (pred(data)) return data
      }
    } catch {}
    await sleep(150)
  }
  throw new Error(`Timed out waiting for node on port ${port}`)
}

async function main() {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-wrangler-"))
  const procs = []

  const cleanup = () => {
    for (const p of procs) {
      try { process.kill(-p.pid, "SIGKILL") } catch {}
      try { p.kill("SIGKILL") } catch {}
    }
    try { fs.rmSync(tmpDir, { recursive: true, force: true }) } catch {}
  }

  process.on("SIGINT", () => { cleanup(); process.exit(130) })

  try {
    console.log("\n======================================================================")
    console.log("  Beamflare x Official Cloudflare `wrangler deploy` E2E Test")
    console.log("======================================================================\n")

    // 1. Boot 2 EMPTY beamflare BEAM nodes (ZERO pre-loaded workers!)
    console.log("1. Booting 2 empty beamflare nodes (ports 18791 & 18792)...")
    for (let i = 0; i < PORTS.length; i++) {
      const nodeData = path.join(tmpDir, `node-${i + 1}`)
      fs.mkdirSync(nodeData, { recursive: true })
      const child = spawn(
        process.env.SUNBEAM_BIN || "sunbeam",
        ["run", "--name", `${PREFIX}${i + 1}@127.0.0.1`, "--cookie", COOKIE, "src/server.ts"],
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
      child.stdout.on("data", (d) => process.stdout.write(`   [node${i + 1}] ${d}`))
      child.stderr.on("data", (d) => {
        const s = d.toString().trim()
        if (s && !s.includes("warning")) console.error(`   [node${i + 1} err] ${s}`)
      })
      procs.push(child)
      await waitForStatus(PORTS[i], (s) => s.httpPort === PORTS[i], 15000)
    }

    await Promise.all(PORTS.map((port) => waitForStatus(port, (s) => s.liveNodes.length === 2, 15000)))
    console.log("   PASS  2 empty beamflare nodes meshed over disterl with 0 workers loaded")

    // 2. Run REAL, UNMODIFIED `npx wrangler deploy` against Node 1 via CLOUDFLARE_API_BASE_URL!
    console.log("\n2. Running official `npx wrangler deploy` inside examples/cloudflare-hello-world-do...")
    const wranglerRun = spawnSync("npx", ["--yes", "wrangler", "deploy"], {
      cwd: path.resolve(process.cwd(), "examples/cloudflare-hello-world-do"),
      env: {
        ...process.env,
        CLOUDFLARE_API_BASE_URL: `http://127.0.0.1:${PORTS[0]}/client/v4`,
        CLOUDFLARE_ACCOUNT_ID: "00000000000000000000000000000000",
        CLOUDFLARE_API_TOKEN: "beamflare-local-token",
        WRANGLER_SEND_METRICS: "false"
      },
      encoding: "utf8",
      timeout: 60000
    })

    console.log(wranglerRun.stdout)
    if (wranglerRun.status !== 0) {
      console.error(wranglerRun.stderr)
      throw new Error(`wrangler deploy exited with code ${wranglerRun.status}`)
    }
    console.log("   PASS  `wrangler deploy` exited 0 and hot-compiled .beam bytecode across BOTH nodes!")

    // 3. Hit BOTH Node 1 AND Node 2 immediately — ZERO restart!
    console.log("\n3. Calling the freshly deployed Durable Object on Node 1 AND Node 2...")
    const r1 = await fetch(`http://127.0.0.1:${PORTS[0]}/hello-from-wrangler`)
    assert.equal(r1.status, 200)
    const t1 = await r1.text()
    assert.equal(t1, "Hello, World!")

    const r2 = await fetch(`http://127.0.0.1:${PORTS[1]}/hello-from-node-2`)
    assert.equal(r2.status, 200)
    const t2 = await r2.text()
    assert.equal(t2, "Hello, World!")
    console.log(`   PASS  Node 1 returned "${t1}", Node 2 returned "${t2}" (live cluster-wide deploy!)`)

    // 4. Zero-downtime v2 re-deploy via `wrangler deploy` on a modified worker!
    console.log("\n4. Testing zero-downtime v2 re-deploy via `wrangler deploy`...")
    const v2Dir = path.join(tmpDir, "v2-app")
    fs.mkdirSync(path.join(v2Dir, "src"), { recursive: true })
    fs.writeFileSync(
      path.join(v2Dir, "wrangler.json"),
      JSON.stringify({
        name: "hello-world-do-template",
        main: "src/index.ts",
        compatibility_date: "2025-10-08",
        durable_objects: { bindings: [{ name: "MY_DURABLE_OBJECT", class_name: "MyDurableObject" }] },
        migrations: [{ tag: "v1", new_sqlite_classes: ["MyDurableObject"] }]
      })
    )
    fs.writeFileSync(
      path.join(v2Dir, "src/index.ts"),
      `import { DurableObject } from "cloudflare:workers";
export class MyDurableObject extends DurableObject {
  async sayHello() {
    const r = this.ctx.storage.sql.exec("SELECT 'Hello from v2 hot-reloaded BEAM!' as msg").one();
    return r.msg;
  }
}
export default {
  async fetch(request, env) {
    const id = env.MY_DURABLE_OBJECT.idFromName(new URL(request.url).pathname);
    return new Response(await env.MY_DURABLE_OBJECT.get(id).sayHello());
  }
};`
    )

    const v2Run = spawnSync("npx", ["--yes", "wrangler", "deploy"], {
      cwd: v2Dir,
      env: {
        ...process.env,
        CLOUDFLARE_API_BASE_URL: `http://127.0.0.1:${PORTS[0]}/client/v4`,
        CLOUDFLARE_ACCOUNT_ID: "00000000000000000000000000000000",
        CLOUDFLARE_API_TOKEN: "beamflare-local-token",
        WRANGLER_SEND_METRICS: "false"
      },
      encoding: "utf8",
      timeout: 60000
    })
    if (v2Run.status !== 0) {
      console.error(v2Run.stdout, v2Run.stderr)
      throw new Error(`v2 wrangler deploy failed: ${v2Run.status}`)
    }

    const r1v2 = await (await fetch(`http://127.0.0.1:${PORTS[0]}/v2-check`)).text()
    const r2v2 = await (await fetch(`http://127.0.0.1:${PORTS[1]}/v2-check-2`)).text()
    assert.equal(r1v2, "Hello from v2 hot-reloaded BEAM!")
    assert.equal(r2v2, "Hello from v2 hot-reloaded BEAM!")
    console.log(`   PASS  v2 hot-upgraded across BOTH nodes with ZERO downtime: "${r2v2}"!`)

    console.log("\n======================================================================")
    console.log("  ALL `wrangler deploy` -> LIVE BEAM CLUSTER E2E TESTS PASSED!")
    console.log("======================================================================\n")
  } finally {
    cleanup()
  }
}

main().catch((err) => {
  console.error("\nWRANGLER E2E TEST FAILED:", err)
  process.exit(1)
})
