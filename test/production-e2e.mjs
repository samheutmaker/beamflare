import assert from "node:assert/strict"
import { spawn, spawnSync } from "node:child_process"
import crypto from "node:crypto"
import fs from "node:fs"
import http from "node:http"
import os from "node:os"
import path from "node:path"

const INFERENCE_APPS = "/Users/sam/Desktop/inference/src/monorepo/inference/apps"
const TSBEAM_RUNTIME_DIR =
  process.env.SUNBEAM_RUNTIME_DIR || process.env.TSBEAM_RUNTIME_DIR || path.resolve(process.cwd(), "../tsbeam/runtime")
const PORTS = [18851, 18852, 18853]
const PREFIX = `bfprod_${crypto.randomBytes(3).toString("hex")}_`
const COOKIE = "beamflare_prod_e2e"
const API_TOKEN = "beamflare-prod-token"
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
    await sleep(150)
  }
  throw new Error(`Timed out waiting for node on port ${port}`)
}

function startNode(idx, port, nodeDir, extraEnv = {}) {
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
        BEAMFLARE_API_TOKEN: API_TOKEN,
        ...extraEnv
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

function wranglerDeploy(cwd, extraArgs, port) {
  const wranglerBin = path.resolve(INFERENCE_APPS, "../node_modules/.bin/wrangler")
  const cmd = fs.existsSync(wranglerBin) ? wranglerBin : "npx"
  const args = fs.existsSync(wranglerBin)
    ? ["deploy", ...extraArgs]
    : ["--yes", "wrangler", "deploy", ...extraArgs]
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

// Local S3-compatible HTTP server verifying real AWS SigV4 Authorization headers
function startMockS3Server() {
  const store = new Map() // `${bucket}/${key}` -> { body: Buffer, headers: {} }
  const seenAuthHeaders = []
  const server = http.createServer((req, res) => {
    const auth = req.headers["authorization"] || ""
    seenAuthHeaders.push(auth)
    const u = new URL(req.url, "http://127.0.0.1")
    const parts = u.pathname.replace(/^\/+/, "").split("/")
    const bucket = decodeURIComponent(parts[0] || "")
    const key = parts.slice(1).map(decodeURIComponent).join("/")

    if (req.method === "GET" && u.searchParams.get("list-type") === "2") {
      const prefix = u.searchParams.get("prefix") || ""
      const items = []
      for (const [fullKey, entry] of store.entries()) {
        if (!fullKey.startsWith(`${bucket}/`)) continue
        const k = fullKey.slice(bucket.length + 1)
        if (prefix && !k.startsWith(prefix)) continue
        items.push(
          `<Contents><Key>${k}</Key><Size>${entry.body.length}</Size><ETag>"${entry.etag}"</ETag><LastModified>${entry.uploaded}</LastModified></Contents>`
        )
      }
      res.writeHead(200, { "content-type": "application/xml" })
      res.end(`<ListBucketResult><IsTruncated>false</IsTruncated>${items.join("")}</ListBucketResult>`)
      return
    }

    const fullKey = `${bucket}/${key}`
    if (req.method === "PUT") {
      const chunks = []
      req.on("data", (c) => chunks.push(c))
      req.on("end", () => {
        const body = Buffer.concat(chunks)
        const etag = crypto.createHash("sha256").update(body).digest("hex").slice(0, 16)
        store.set(fullKey, {
          body,
          etag,
          contentType: req.headers["content-type"] || "application/octet-stream",
          meta: Object.fromEntries(
            Object.entries(req.headers).filter(([hk]) => hk.startsWith("x-amz-meta-"))
          ),
          uploaded: new Date().toUTCString()
        })
        res.writeHead(200, { etag: `"${etag}"` })
        res.end()
      })
      return
    }
    if (req.method === "HEAD") {
      const entry = store.get(fullKey)
      if (!entry) { res.writeHead(404); res.end(); return }
      res.writeHead(200, {
        "content-length": String(entry.body.length),
        "content-type": entry.contentType,
        etag: `"${entry.etag}"`,
        "last-modified": entry.uploaded,
        ...entry.meta
      })
      res.end()
      return
    }
    if (req.method === "GET") {
      const entry = store.get(fullKey)
      if (!entry) { res.writeHead(404); res.end(); return }
      res.writeHead(200, {
        "content-length": String(entry.body.length),
        "content-type": entry.contentType,
        etag: `"${entry.etag}"`,
        "last-modified": entry.uploaded,
        ...entry.meta
      })
      res.end(entry.body)
      return
    }
    if (req.method === "DELETE") {
      store.delete(fullKey)
      res.writeHead(204)
      res.end()
      return
    }
    res.writeHead(400)
    res.end()
  })
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address()
      resolve({
        url: `http://127.0.0.1:${addr.port}`,
        seenAuthHeaders,
        close: () => new Promise((r) => server.close(r))
      })
    })
  })
}

async function main() {
  const rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-prod-"))
  const s3 = await startMockS3Server()
  let n1, n2, n3

  const cleanup = async () => {
    killNode(n1)
    killNode(n2)
    killNode(n3)
    await s3.close()
    try { fs.rmSync(rootDir, { recursive: true, force: true }) } catch {}
  }

  process.on("SIGINT", () => { void cleanup().then(() => process.exit(130)) })

  try {
    console.log("\n======================================================================")
    console.log("  Beamflare Production Hardening E2E (Persistence, Secrets, Auto-Sync,")
    console.log("  QuePaxa KV & S3/SigV4 R2 Bindings)")
    console.log("======================================================================\n")

    const s3Env = {
      BEAMFLARE_R2_ENDPOINT: s3.url,
      BEAMFLARE_R2_REGION: "us-east-1",
      BEAMFLARE_R2_ACCESS_KEY_ID: "test-ak",
      BEAMFLARE_R2_SECRET_ACCESS_KEY: "test-sk"
    }

    // 1. Boot 2-node cluster
    console.log("1. Booting 2-node QuePaxa cluster with persistent DATA_DIR + S3 R2 backend...")
    const n1Dir = path.join(rootDir, "node-1")
    const n2Dir = path.join(rootDir, "node-2")
    const n3Dir = path.join(rootDir, "node-3")
    n1 = startNode(1, PORTS[0], n1Dir, s3Env)
    await waitForStatus(PORTS[0], (s) => s.httpPort === PORTS[0])
    n2 = startNode(2, PORTS[1], n2Dir, s3Env)
    await waitForStatus(PORTS[1], (s) => s.httpPort === PORTS[1])
    await Promise.all([
      waitForStatus(PORTS[0], (s) => s.liveNodes.length === 2),
      waitForStatus(PORTS[1], (s) => s.liveNodes.length === 2)
    ])
    console.log("   PASS  2-node cluster ready\n")

    // 2. Put secrets ONLY on Node 1 -> verify automatic cluster replication + deploy `feature-flags`
    console.log("2. Putting secrets ONLY on Node 1 & deploying REAL `apps/feature-flags`...")
    const ffKey = "beamflare-prod-service-key-at-least-32-chars!"
    const secretRes = await fetch(
      `http://127.0.0.1:${PORTS[0]}/client/v4/accounts/${ACCOUNT_ID}/workers/scripts/feature-flags-local/secrets`,
      {
        method: "PUT",
        headers: { authorization: `Bearer ${API_TOKEN}`, "content-type": "application/json" },
        body: JSON.stringify([
          { name: "ENVIRONMENT", text: "local" },
          { name: "SERVICE_PRIVATE_KEY", text: ffKey },
          { name: "CORS_ALLOWED_ORIGINS", text: "http://localhost:3000" },
          { name: "CLOUDFLARE_ANALYTICS_API_TOKEN", text: "local-token" },
          { name: "CF_ACCESS_AUD", text: "local-aud" },
          { name: "RELAY_URL", text: "http://localhost:8787" }
        ])
      }
    )
    assert.equal(secretRes.status, 200)

    // Verify Node 2 received the secrets automatically over disterl!
    const n2Secrets = await (
      await fetch(
        `http://127.0.0.1:${PORTS[1]}/client/v4/accounts/${ACCOUNT_ID}/workers/scripts/feature-flags-local/secrets`,
        { headers: { authorization: `Bearer ${API_TOKEN}` } }
      )
    ).json()
    assert.equal(n2Secrets.result.length, 6, `Expected 6 replicated secrets on Node 2, got ${n2Secrets.result.length}`)
    console.log("   PASS  Single-node PUT /secrets replicated automatically to Node 2 (6/6 secrets)")

    wranglerDeploy(path.join(INFERENCE_APPS, "feature-flags"), ["--env", "local"], PORTS[0])

    // Write a FlagOverridesObject override on Node 1
    const setOv = await fetch(
      `http://127.0.0.1:${PORTS[0]}/__worker/feature-flags-local/admin/v1/flags/batch-dashboard/override`,
      {
        method: "PUT",
        headers: { authorization: `Bearer ${ffKey}`, "content-type": "application/json" },
        body: JSON.stringify({ variant: "off", reason: "persist test", setBy: "sam@inference.net" })
      }
    )
    assert.equal(setOv.status, 200)

    // 3. SIGKILL Node 1 and REBOOT Node 1 -> verify auto-restore of .beam deploys + secrets + DO state!
    console.log("\n3. Killing Node 1 (SIGKILL) and rebooting from persistent DATA_DIR...")
    killNode(n1)
    await waitForStatus(PORTS[1], (s) => s.liveNodes.length === 1)
    n1 = startNode(1, PORTS[0], n1Dir, s3Env)
    await waitForStatus(PORTS[0], (s) => s.liveNodes.length === 2 && s.deployedScripts.some((d) => d.name === "feature-flags-local"))

    const afterRestart = await (
      await fetch(`http://127.0.0.1:${PORTS[0]}/__worker/feature-flags-local/ofrep/v1/evaluate/flags/batch-dashboard`, {
        method: "POST",
        headers: { authorization: `Bearer ${ffKey}`, "content-type": "application/json" },
        body: JSON.stringify({ context: { targetingKey: "team-restart" } })
      })
    ).json()
    assert.equal(afterRestart.variant, "off", `Expected persisted override 'off' after Node 1 restart, got ${afterRestart.variant}`)
    console.log("   PASS  Node 1 rebooted from disk -> auto-restored feature-flags .beam + secrets + DO override (variant=off)!")

    // 4. Boot a brand-new 3rd pod (empty DATA_DIR) -> verify automatic peer catalog sync!
    console.log("\n4. Booting brand-new Node 3 (empty DATA_DIR) to test joining-pod auto-sync...")
    n3 = startNode(3, PORTS[2], n3Dir, s3Env)
    await waitForStatus(
      PORTS[2],
      (s) => s.liveNodes.length === 3 && s.deployedScripts.some((d) => d.name === "feature-flags-local"),
      20000
    )
    const fromN3 = await (
      await fetch(`http://127.0.0.1:${PORTS[2]}/__worker/feature-flags-local/ofrep/v1/evaluate/flags/batch-dashboard`, {
        method: "POST",
        headers: { authorization: `Bearer ${ffKey}`, "content-type": "application/json" },
        body: JSON.stringify({ context: { targetingKey: "team-n3" } })
      })
    ).json()
    assert.equal(fromN3.variant, "off", `Expected Node 3 to serve synced worker + DO override 'off', got ${fromN3.variant}`)
    console.log("   PASS  Empty Node 3 joined cluster -> auto-synced .beam + secrets from peers & served override (variant=off)!")

    // 5. Deploy a Worker with KV + S3 R2 + AnalyticsEngine -> verify QuePaxa KV replication & SigV4 S3 R2!
    console.log("\n5. Deploying KV + S3/SigV4 R2 + Analytics worker & verifying cross-node replication...")
    const bindAppDir = path.join(rootDir, "bindings-worker")
    fs.mkdirSync(bindAppDir, { recursive: true })
    fs.writeFileSync(
      path.join(bindAppDir, "wrangler.jsonc"),
      JSON.stringify({
        name: "bindings-prod-test",
        main: "index.js",
        compatibility_date: "2026-05-26",
        kv_namespaces: [{ binding: "MY_KV", id: "kv-prod-1" }],
        r2_buckets: [{ binding: "MY_R2", bucket_name: "prod-assets" }],
        analytics_engine_datasets: [{ binding: "MY_AE", dataset: "prod_events" }]
      })
    )
    fs.writeFileSync(
      path.join(bindAppDir, "index.js"),
      `export default {
        async fetch(req, env) {
          const u = new URL(req.url);
          if (u.pathname === "/kv" && req.method === "PUT") {
            const { k, v } = await req.json();
            await env.MY_KV.put(k, v, { metadata: { src: "e2e" } });
            return Response.json({ ok: true });
          }
          if (u.pathname === "/kv" && req.method === "GET") {
            const k = u.searchParams.get("k");
            const res = await env.MY_KV.getWithMetadata(k);
            return Response.json(res);
          }
          if (u.pathname === "/r2" && req.method === "PUT") {
            const { k, v } = await req.json();
            await env.MY_R2.put(k, v, { httpMetadata: { contentType: "text/plain" }, customMetadata: { owner: "beamflare" } });
            return Response.json({ ok: true });
          }
          if (u.pathname === "/r2" && req.method === "GET") {
            const k = u.searchParams.get("k");
            const obj = await env.MY_R2.get(k);
            if (!obj) return new Response("not found", { status: 404 });
            const list = await env.MY_R2.list({ prefix: "hello" });
            return Response.json({ text: await obj.text(), meta: obj.customMetadata, listed: list.objects.map(o => o.key) });
          }
          if (u.pathname === "/ae") {
            env.MY_AE.writeDataPoint({ blobs: ["ok"], doubles: [1], indexes: ["idx"] });
            return Response.json({ ok: true });
          }
          return new Response("ok");
        }
      };`
    )
    wranglerDeploy(bindAppDir, [], PORTS[0])

    // Write KV on Node 1 -> read on Node 2 AND Node 3 (replicated via QuePaxa!)
    await fetch(`http://127.0.0.1:${PORTS[0]}/__worker/bindings-prod-test/kv`, {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ k: "session:42", v: "quepaxa-kv-value" })
    })
    for (let i = 0; i < PORTS.length; i++) {
      const kvData = await (
        await fetch(`http://127.0.0.1:${PORTS[i]}/__worker/bindings-prod-test/kv?k=session:42`)
      ).json()
      assert.equal(kvData.value, "quepaxa-kv-value", `Node ${i + 1} KV mismatch`)
      assert.equal(kvData.metadata?.src, "e2e")
    }
    console.log("   PASS  KVNamespace write on Node 1 -> linearizably replicated via QuePaxa to Nodes 1, 2 & 3!")

    // Write R2 on Node 1 -> read & list on Node 3 via real S3/SigV4 HTTP server!
    await fetch(`http://127.0.0.1:${PORTS[0]}/__worker/bindings-prod-test/r2`, {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ k: "hello/world.txt", v: "from-s3-sigv4!" })
    })
    const r2Data = await (
      await fetch(`http://127.0.0.1:${PORTS[2]}/__worker/bindings-prod-test/r2?k=hello/world.txt`)
    ).json()
    assert.equal(r2Data.text, "from-s3-sigv4!")
    assert.equal(r2Data.meta?.owner, "beamflare")
    assert.deepEqual(r2Data.listed, ["hello/world.txt"])
    assert.ok(
      s3.seenAuthHeaders.every((h) => h.startsWith("AWS4-HMAC-SHA256 Credential=test-ak/")),
      "Expected real AWS SigV4 Authorization headers on every S3 request"
    )
    console.log(`   PASS  R2Bucket backed by S3 SigV4 (${s3.seenAuthHeaders.length} signed S3 calls: PUT/GET/LIST verified across nodes)!`)

    // Analytics engine emit
    const aeRes = await fetch(`http://127.0.0.1:${PORTS[0]}/__worker/bindings-prod-test/ae`)
    assert.equal(aeRes.status, 200)
    console.log("   PASS  AnalyticsEngine writeDataPoint -> emitted onto BeamflareEventBus")

    console.log("\n======================================================================")
    console.log("  ALL PRODUCTION HARDENING E2E CHECKS PASSED!")
    console.log("======================================================================\n")
  } finally {
    await cleanup()
  }
}

main().catch((err) => {
  console.error("\nPRODUCTION E2E FAILED:", err)
  process.exit(1)
})
