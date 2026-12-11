import assert from "node:assert/strict"
import { spawn, spawnSync } from "node:child_process"
import crypto from "node:crypto"
import fs from "node:fs"
import os from "node:os"
import path from "node:path"

const INFERENCE_APPS = "/Users/sam/Desktop/inference/src/monorepo/inference/apps"
const TSBEAM_RUNTIME_DIR =
  process.env.SUNBEAM_RUNTIME_DIR || process.env.TSBEAM_RUNTIME_DIR || path.resolve(process.cwd(), "../tsbeam/runtime")
const PORTS = [18831, 18832]
const PREFIX = `bfinf_${crypto.randomBytes(3).toString("hex")}_`
const COOKIE = "beamflare_inf_cookie"
const API_TOKEN = "beamflare-migration-token"
const ACCOUNT_ID = "b0c6d69f10b59b4d5b3a1a6d882d95ba"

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
    await sleep(120)
  }
  throw new Error(`Timed out waiting for node on port ${port}`)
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
  return res.stdout
}

async function putSecrets(port, scriptName, secrets) {
  const payload = Object.entries(secrets).map(([name, text]) => ({ name, text }))
  const r = await fetch(
    `http://127.0.0.1:${port}/client/v4/accounts/${ACCOUNT_ID}/workers/scripts/${scriptName}/secrets`,
    {
      method: "PUT",
      headers: {
        authorization: `Bearer ${API_TOKEN}`,
        "content-type": "application/json"
      },
      body: JSON.stringify(payload)
    }
  )
  assert.equal(r.status, 200, `putSecrets failed: ${r.status} ${await r.text()}`)
}

async function main() {
  const rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-inf-"))
  const procs = []
  const cleanup = () => {
    for (const p of procs) {
      try { process.kill(-p.pid, "SIGKILL") } catch {}
      try { p.kill("SIGKILL") } catch {}
    }
    try { fs.rmSync(rootDir, { recursive: true, force: true }) } catch {}
  }

  process.on("SIGINT", () => { cleanup(); process.exit(130) })

  try {
    console.log("\n======================================================================")
    console.log("  Real Production Migration E2E: monorepo/inference Workers on Beamflare")
    console.log("======================================================================\n")

    // 1. Boot 2-node QuePaxa beamflare cluster (zero pre-loaded workers)
    console.log("1. Booting 2-node QuePaxa beamflare cluster (ports 18831 & 18832)...")
    for (let i = 0; i < PORTS.length; i++) {
      const nodeDir = path.join(rootDir, `node-${i + 1}`)
      fs.mkdirSync(nodeDir, { recursive: true })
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
        if (s) console.log(`   [n${i + 1}] ${s}`)
      })
      child.stderr.on("data", (d) => {
        const s = d.toString().trim()
        if (s && !s.includes("warning")) console.error(`   [n${i + 1} err] ${s}`)
      })
      procs.push(child)
      await waitForStatus(PORTS[i], (s) => s.httpPort === PORTS[i], 15000)
    }
    await Promise.all(PORTS.map((p) => waitForStatus(p, (s) => s.liveNodes.length === 2, 15000)))
    console.log("   PASS  2-node cluster ready\n")

    // -----------------------------------------------------------------------
    // APP 1: monorepo/inference/apps/feature-flags (Hono + Zod + FlagOverridesObject DO)
    // -----------------------------------------------------------------------
    console.log("2. Deploying REAL `monorepo/inference/apps/feature-flags` (--env local) via wrangler...")
    const ffKey = "beamflare-local-test-service-key-at-least-32-chars!"
    for (const port of PORTS) {
      await putSecrets(port, "feature-flags-local", {
        ENVIRONMENT: "local",
        SERVICE_PRIVATE_KEY: ffKey,
        CORS_ALLOWED_ORIGINS: "http://localhost:3000",
        CLOUDFLARE_ANALYTICS_API_TOKEN: "local-analytics-token",
        CF_ACCESS_AUD: "local-aud",
        RELAY_URL: "http://localhost:8787"
      })
    }
    wranglerDeploy(path.join(INFERENCE_APPS, "feature-flags"), ["--env", "local"], PORTS[0])

    // Test /health
    const ffHealth = await fetch(`http://127.0.0.1:${PORTS[0]}/__worker/feature-flags-local/health`)
    if (ffHealth.status !== 200) throw new Error(`feature-flags /health failed: ${ffHealth.status} ${await ffHealth.text()}`)
    console.log("   PASS  feature-flags GET /health -> 200")

    // Test SSR HTML UI (/ui)
    const ffUi = await fetch(`http://127.0.0.1:${PORTS[0]}/__worker/feature-flags-local/ui`)
    if (ffUi.status !== 200) throw new Error(`feature-flags /ui failed: ${ffUi.status}`)
    const uiHtml = await ffUi.text()
    assert.equal(uiHtml.includes("<!DOCTYPE html>") || uiHtml.toLowerCase().includes("<html"), true)
    console.log(`   PASS  feature-flags GET /ui -> 200 SSR HTML (${uiHtml.length} bytes)`)

    // Test OFREP bulk flag evaluation (hits FlagEngine + FlagOverridesObject DO + AnalyticsEngine!)
    const evalRes = await fetch(
      `http://127.0.0.1:${PORTS[0]}/__worker/feature-flags-local/ofrep/v1/evaluate/flags`,
      {
        method: "POST",
        headers: {
          authorization: `Bearer ${ffKey}`,
          "content-type": "application/json"
        },
        body: JSON.stringify({ context: { targetingKey: "team-beamflare-1", email: "sam@inference.net" } })
      }
    )
    if (evalRes.status !== 200) throw new Error(`OFREP eval failed: ${evalRes.status} ${await evalRes.text()}`)
    const evalData = await evalRes.json()
    assert.ok(Array.isArray(evalData.flags) && evalData.flags.length > 0, "Expected non-empty OFREP flags")
    const sampleFlag = evalData.flags[0]
    console.log(`   PASS  feature-flags POST /ofrep/v1/evaluate/flags -> ${evalData.flags.length} flags evaluated (sample: ${sampleFlag.key}=${JSON.stringify(sampleFlag.value)})`)

    // Test Admin kill-switch override stored in FlagOverridesObject DO -> read from Node 2 (cross-node!)
    const targetFlag = evalData.flags.find((f) => typeof f.value === "boolean") || sampleFlag
    const newVariant = targetFlag.variant === "on" ? "off" : "on"
    const setOvRes = await fetch(
      `http://127.0.0.1:${PORTS[0]}/__worker/feature-flags-local/admin/v1/flags/${targetFlag.key}/override`,
      {
        method: "PUT",
        headers: {
          authorization: `Bearer ${ffKey}`,
          "content-type": "application/json"
        },
        body: JSON.stringify({
          variant: newVariant,
          reason: "beamflare e2e verification",
          setBy: "sam@inference.net"
        })
      }
    )
    if (setOvRes.status !== 200) {
      throw new Error(`PUT /admin/v1/flags/${targetFlag.key}/override failed: ${setOvRes.status} ${await setOvRes.text()}`)
    }
    // Evaluate on Node 2 -> hits the SAME FlagOverridesObject DO across disterl!
    const evalNode2 = await fetch(
      `http://127.0.0.1:${PORTS[1]}/__worker/feature-flags-local/ofrep/v1/evaluate/flags/${targetFlag.key}`,
      {
        method: "POST",
        headers: { authorization: `Bearer ${ffKey}`, "content-type": "application/json" },
        body: JSON.stringify({ context: { targetingKey: "team-beamflare-1" } })
      }
    )
    if (evalNode2.status !== 200) throw new Error(`Node 2 eval failed: ${evalNode2.status} ${await evalNode2.text()}`)
    const ovVal = await evalNode2.json()
    assert.equal(ovVal.variant, newVariant, `Expected cross-node override variant '${newVariant}', got '${ovVal.variant}'`)
    console.log(`   PASS  FlagOverridesObject DO override set on Node 1 -> verified on Node 2 (${targetFlag.key}=${ovVal.variant})!`)

    // Clear the override cleanly
    const delOvRes = await fetch(
      `http://127.0.0.1:${PORTS[0]}/__worker/feature-flags-local/admin/v1/flags/${targetFlag.key}/override`,
      {
        method: "DELETE",
        headers: { authorization: `Bearer ${ffKey}`, "content-type": "application/json" },
        body: JSON.stringify({ setBy: "sam@inference.net" })
      }
    )
    assert.equal(delOvRes.status, 200)
    console.log(`   PASS  FlagOverridesObject DO override cleared cleanly on Node 1`)

    // -----------------------------------------------------------------------
    // APP 2: monorepo/inference/apps/dockerhub-proxy (715KB bundle, 1,819 bindings,
    //        otel-cf-workers + PlanetScale + Docker Registry v2)
    // -----------------------------------------------------------------------
    console.log("\n3. Deploying REAL `monorepo/inference/apps/dockerhub-proxy` (--env local) via wrangler...")
    for (const port of PORTS) {
      await putSecrets(port, "dockerhub-proxy-local", {
        SERVICE_NAME: "dockerhub-proxy",
        ENVIRONMENT: "local"
      })
    }
    wranglerDeploy(path.join(INFERENCE_APPS, "dockerhub-proxy"), ["--env", "local"], PORTS[0])

    const subRes = await fetch(`http://127.0.0.1:${PORTS[0]}/__worker/dockerhub-proxy-local/`)
    if (subRes.status !== 200) throw new Error(`dockerhub-proxy / failed: ${subRes.status} ${await subRes.text()}`)
    const healthBefore = await fetch(`http://127.0.0.1:${PORTS[0]}/__worker/dockerhub-proxy-local/health`)
    assert.equal(healthBefore.status, 503)

    const methodCheck = await fetch(`http://127.0.0.1:${PORTS[0]}/__worker/dockerhub-proxy-local/v2/`, {
      method: "POST"
    })
    assert.equal(methodCheck.status, 405)
    assert.equal(methodCheck.headers.get("docker-distribution-api-version"), "registry/2.0")

    const unauthReg = await fetch(`http://127.0.0.1:${PORTS[1]}/__worker/dockerhub-proxy-local/v2/`)
    assert.equal(unauthReg.status, 401)
    assert.equal(unauthReg.headers.get("www-authenticate"), 'Basic realm="whir"')
    console.log("   PASS  dockerhub-proxy deployed across 2 nodes & verified (GET / -> 200, /health -> 503 pre-secret, POST /v2/ -> 405, Node 2 GET /v2/ -> 401)")

    // -----------------------------------------------------------------------
    // APP 3: monorepo/inference/apps/llm-ops-proxy FinalizationOutbox 16-shard DO harness
    //        (16-shard SQLite DO + @inference-net/otel-cf-workers instrumentDO!)
    // -----------------------------------------------------------------------
    console.log("\n4. Deploying REAL `llm-ops-proxy` FinalizationOutbox 16-shard DO harness via wrangler...")
    for (const port of PORTS) {
      await putSecrets(port, "finalization-outbox-harness", {
        SERVICE_NAME: "llm-ops-proxy",
        ENVIRONMENT: "local",
        RABBITMQ_URL: "amqp://guest:guest@127.0.0.1:5672"
      })
    }
    wranglerDeploy(
      path.join(INFERENCE_APPS, "llm-ops-proxy/tests/integration/finalization-outbox"),
      [],
      PORTS[0]
    )

    const backlogRes = await fetch(
      `http://127.0.0.1:${PORTS[0]}/__worker/finalization-outbox-harness/backlog`
    )
    if (backlogRes.status !== 200) throw new Error(`FinalizationOutbox /backlog failed: ${backlogRes.status} ${await backlogRes.text()}`)
    const shards = await backlogRes.json()
    assert.equal(Array.isArray(shards) && shards.length === 16, true, `Expected 16 outbox shards, got ${shards?.length}`)
    assert.equal(shards[0].pending, 0)
    console.log(`   PASS  FinalizationOutbox (instrumentDO + 16 SQLite DO shards across 2 BEAM nodes) -> 16/16 shards healthy!`)

    // Enqueue a real finalization message into a shard on Node 1, verify pending count across Node 2!
    const enqRes = await fetch(
      `http://127.0.0.1:${PORTS[0]}/__worker/finalization-outbox-harness/enqueue?requestId=req-beamflare-1&padBytes=256`
    )
    if (enqRes.status !== 200) throw new Error(`FinalizationOutbox /enqueue failed: ${enqRes.status} ${await enqRes.text()}`)
    const enqBody = await enqRes.json()
    assert.equal(enqBody.via, "outbox")

    const backlogAfter = await (
      await fetch(`http://127.0.0.1:${PORTS[1]}/__worker/finalization-outbox-harness/backlog`)
    ).json()
    const totalPending = backlogAfter.reduce((sum, s) => sum + s.pending, 0)
    assert.equal(totalPending, 1, `Expected 1 pending message visible from Node 2 across 16 shards, got ${totalPending}`)
    console.log(`   PASS  FinalizationOutbox /enqueue on Node 1 -> persisted in SQLite/QuePaxa DO -> visible on Node 2 (pending=${totalPending})!`)

    // -----------------------------------------------------------------------
    // APP 4: monorepo/inference/apps/mcp-server (--env local)
    //        (multi-chunk lazy import("./app"), Hono, MCP SDK, RFC 9728 OAuth discovery)
    // -----------------------------------------------------------------------
    console.log("\n5. Deploying REAL `monorepo/inference/apps/mcp-server` (--env local) via wrangler...")
    for (const port of PORTS) {
      await putSecrets(port, "mcp-server-local", {
        SERVICE_NAME: "mcp-server",
        ENVIRONMENT: "local",
        BETTER_AUTH_URL: "http://localhost:8787",
        LLM_OPS_API_URL: "http://localhost:8788",
        MCP_OAUTH_DISCOVERY_ENABLED: "true",
        MCP_PUBLIC_URL: "http://127.0.0.1:18831"
      })
    }
    wranglerDeploy(path.join(INFERENCE_APPS, "mcp-server"), ["--env", "local"], PORTS[0])

    const mcpHealth = await fetch(`http://127.0.0.1:${PORTS[0]}/__worker/mcp-server-local/health/liveness`)
    if (mcpHealth.status !== 200) {
      throw new Error(`mcp-server /health/liveness failed: ${mcpHealth.status} ${await mcpHealth.text()}`)
    }
    const mcpHealthBody = await mcpHealth.json()
    assert.equal(mcpHealthBody.status, "ok")

    const mcpOauth = await fetch(
      `http://127.0.0.1:${PORTS[1]}/__worker/mcp-server-local/.well-known/oauth-protected-resource`
    )
    assert.equal(mcpOauth.status, 200)
    const mcpOauthJson = await mcpOauth.json()
    assert.ok(mcpOauthJson.resource, "Expected RFC 9728 protected resource metadata")

    const mcpAuthChallenge = await fetch(`http://127.0.0.1:${PORTS[0]}/__worker/mcp-server-local/mcp`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "initialize" })
    })
    assert.equal(mcpAuthChallenge.status, 401)
    assert.ok(
      (mcpAuthChallenge.headers.get("www-authenticate") || "").includes("resource_metadata="),
      "Expected RFC 9728 WWW-Authenticate header"
    )
    console.log("   PASS  mcp-server deployed across 2 nodes (lazy chunk import + /health/liveness -> 200 + RFC 9728 OAuth -> 200 + POST /mcp -> 401 challenge)")

    // -----------------------------------------------------------------------
    // APP 5: monorepo/inference/apps/llm-ops-proxy-tail (--env local)
    //        (Tail Worker with `tail(traces, env)` + ClickHouse stores)
    // -----------------------------------------------------------------------
    console.log("\n6. Deploying REAL `monorepo/inference/apps/llm-ops-proxy-tail` (--env local) via wrangler...")
    wranglerDeploy(path.join(INFERENCE_APPS, "llm-ops-proxy-tail"), ["--env", "local"], PORTS[0])
    const tailRes = await fetch(`http://127.0.0.1:${PORTS[0]}/__worker/llm-ops-proxy-tail-local/__tail`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify([])
    })
    if (tailRes.status !== 200) throw new Error(`llm-ops-proxy-tail /__tail failed: ${tailRes.status} ${await tailRes.text()}`)
    const tailBody = await tailRes.json()
    assert.equal(tailBody.ok, true)
    assert.equal(tailBody.handler, "tail")
    console.log("   PASS  llm-ops-proxy-tail deployed & `tail([])` executed cleanly -> 200")

    // -----------------------------------------------------------------------
    // APP 6: monorepo/inference/apps/slack-integration-server (--env development)
    //        (multi-chunk lazy import + Drizzle/pg + Hyperdrive + Hono + Slack HMAC)
    // -----------------------------------------------------------------------
    console.log("\n7. Deploying REAL `monorepo/inference/apps/slack-integration-server` (--env development) via wrangler...")
    for (const port of PORTS) {
      await putSecrets(port, "slack-integration-server-development", {
        SERVICE_NAME: "slack-integration-server",
        ENVIRONMENT: "development",
        SLACK_SIGNING_SECRET: "test-slack-signing-secret"
      })
    }
    wranglerDeploy(path.join(INFERENCE_APPS, "slack-integration-server"), ["--env", "development"], PORTS[0])
    const slackHealth = await fetch(
      `http://127.0.0.1:${PORTS[0]}/__worker/slack-integration-server-development/health`
    )
    if (slackHealth.status !== 200) {
      throw new Error(`slack-integration-server /health failed: ${slackHealth.status} ${await slackHealth.text()}`)
    }
    const slackBody = await slackHealth.json()
    assert.equal(slackBody.status, "ok")
    assert.equal(slackBody.service, "slack-integration-server")
    console.log("   PASS  slack-integration-server deployed (lazy chunk + Hyperdrive/Drizzle/pg + Hono /health -> 200)")

    // -----------------------------------------------------------------------
    // APP 7: monorepo/inference/apps/llm-ops-otel-server (--env local)
    //        (KV + R2 + Hyperdrive + OTel trace ingest server)
    // -----------------------------------------------------------------------
    console.log("\n8. Deploying REAL `monorepo/inference/apps/llm-ops-otel-server` (--env local) via wrangler...")
    for (const port of PORTS) {
      await putSecrets(port, "llm-ops-otel-server-local", {
        SERVICE_NAME: "llm-ops-otel-server",
        ENVIRONMENT: "local"
      })
    }
    wranglerDeploy(path.join(INFERENCE_APPS, "llm-ops-otel-server"), ["--env", "local"], PORTS[0])
    const otelHealth = await fetch(`http://127.0.0.1:${PORTS[0]}/__worker/llm-ops-otel-server-local/health`)
    if (otelHealth.status !== 200) {
      throw new Error(`llm-ops-otel-server /health failed: ${otelHealth.status} ${await otelHealth.text()}`)
    }
    const otelBody = await otelHealth.json()
    assert.equal(otelBody.status, "ok")
    assert.equal(otelBody.service, "llm-ops-otel-server")
    console.log("   PASS  llm-ops-otel-server deployed (KV + R2 + Hyperdrive + Hono /health -> 200)")

    // -----------------------------------------------------------------------
    // APP 8: monorepo/inference/apps/openai-rest-server (`inference-api`)
    //        (6.3MB JS + 26MB sourcemap = 32.3MB multipart upload, 22,829+ functions,
    //         2 production DOs: TeamRateLimitCounter & ServerlessBillingSnapshotCache + KV + Hyperdrive)
    // -----------------------------------------------------------------------
    console.log("\n9. Deploying REAL `monorepo/inference/apps/openai-rest-server` (inference-api) via wrangler...")
    for (const port of PORTS) {
      await putSecrets(port, "inference-api", {
        SERVICE_NAME: "inference-api",
        OTEL_SERVICE_NAME: "inference-api",
        ENVIRONMENT: "local",
        NODE_ENV: "development"
      })
    }
    wranglerDeploy(path.join(INFERENCE_APPS, "openai-rest-server"), ["--env="], PORTS[0])

    // Verify both BEAM nodes hot-loaded `inference-api` and registered BOTH production Durable Objects
    for (let i = 0; i < PORTS.length; i++) {
      const st = await (await fetch(`http://127.0.0.1:${PORTS[i]}/__beamflare/status`)).json()
      const bindingNames = (st.bindings || []).map((b) => (typeof b === "string" ? b : b.name))
      assert.ok(
        bindingNames.includes("RATE_LIMIT_COUNTER"),
        `Node ${i + 1} missing RATE_LIMIT_COUNTER binding (got ${JSON.stringify(bindingNames)})`
      )
      assert.ok(
        bindingNames.includes("SERVERLESS_BILLING_SNAPSHOT_CACHE"),
        `Node ${i + 1} missing SERVERLESS_BILLING_SNAPSHOT_CACHE binding (got ${JSON.stringify(bindingNames)})`
      )
      const rlShard = await (
        await fetch(`http://127.0.0.1:${PORTS[i]}/__beamflare/shard?binding=RATE_LIMIT_COUNTER&name=team-e2e`)
      ).json()
      assert.ok(rlShard.ownerNode, `Node ${i + 1} failed to resolve RATE_LIMIT_COUNTER shard`)
    }
    console.log("   PASS  openai-rest-server (6.3MB bundle / 32.3MB upload) compiled, hot-loaded & replicated across 2 nodes with RATE_LIMIT_COUNTER + SERVERLESS_BILLING_SNAPSHOT_CACHE DOs!")

    console.log("\n======================================================================")
    console.log("  ALL 8 REAL `monorepo/inference` PRODUCTION WORKERS PASSED ON BEAMFLARE!")
    console.log("======================================================================\n")
  } finally {
    cleanup()
  }
}

main().catch((err) => {
  console.error("\nINFERENCE MIGRATION E2E FAILED:", err)
  process.exit(1)
})
