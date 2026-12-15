import assert from "node:assert/strict"
import { spawn, spawnSync } from "node:child_process"
import crypto from "node:crypto"
import fs from "node:fs"
import http from "node:http"
import os from "node:os"
import path from "node:path"
import { createRequire } from "node:module"

const SUNBEAM_RUNTIME_DIR =
  process.env.SUNBEAM_RUNTIME_DIR || process.env.TSBEAM_RUNTIME_DIR || path.resolve(process.cwd(), "../tsbeam/runtime")
const PORT = 18911
const COOKIE = "beamflare_plat_cookie"
const API_TOKEN = "beamflare-plat-token"
const ACCOUNT_ID = "00000000000000000000000000000000"

const CACHE_ROOT = path.join(os.tmpdir(), "beamflare-platform-cache-v1")
const WF_DIR = path.join(CACHE_ROOT, "workflows-app")
const AGENT_MCP_DIR = path.join(CACHE_ROOT, "agents-mcp-app")

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

function runOrThrow(cmd, args, cwd, extraEnv = {}) {
  const res = spawnSync(cmd, args, {
    cwd,
    env: { ...process.env, ...extraEnv },
    encoding: "utf8",
    timeout: 180000
  })
  if (res.status !== 0) {
    console.error(`COMMAND FAILED: ${cmd} ${args.join(" ")} (in ${cwd})`)
    if (res.stdout) console.error("STDOUT:\n", res.stdout.slice(-3000))
    if (res.stderr) console.error("STDERR:\n", res.stderr.slice(-3000))
    throw new Error(`${cmd} exited with ${res.status}`)
  }
  return res.stdout
}

async function waitForReady(port, timeoutMs = 20000) {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    try {
      const r = await fetch(`http://127.0.0.1:${port}/__beamflare/status`)
      if (r.ok) return await r.json()
    } catch {}
    await sleep(100)
  }
  throw new Error(`Timed out waiting for beamflare on port ${port}`)
}

function httpHostReq(port, reqPath, { method = "GET", headers = {}, body = null } = {}) {
  return new Promise((resolve, reject) => {
    const hdrs = { ...headers }
    if (body !== null) hdrs["content-length"] = Buffer.byteLength(body)
    const r = http.request({ hostname: "127.0.0.1", port, path: reqPath, method, headers: hdrs }, (res) => {
      const chunks = []
      res.on("data", (c) => chunks.push(c))
      res.on("end", () => {
        const text = Buffer.concat(chunks).toString("utf8")
        resolve({
          status: res.statusCode || 0,
          ok: (res.statusCode || 0) >= 200 && (res.statusCode || 0) < 300,
          text: async () => text,
          json: async () => JSON.parse(text)
        })
      })
    })
    r.on("error", reject)
    if (body !== null) r.end(body)
    else r.end()
  })
}

async function pollWorkflow(port, id, pred, timeoutMs = 10000) {
  const deadline = Date.now() + timeoutMs
  let last = null
  while (Date.now() < deadline) {
    try {
      const r = await httpHostReq(port, `/workflows/${encodeURIComponent(id)}`, {
        headers: { Host: "workflows.beamflare.test" }
      })
      if (r.ok) {
        last = await r.json()
        if (pred(last)) return last
      }
    } catch {}
    await sleep(40)
  }
  throw new Error(`Timed out polling workflow '${id}'. Last status: ${JSON.stringify(last)}`)
}

function ensureWorkflowsFixture() {
  fs.mkdirSync(WF_DIR, { recursive: true })
  const pkgPath = path.join(WF_DIR, "package.json")
  if (!fs.existsSync(path.join(WF_DIR, "node_modules/.bin/wrangler"))) {
    fs.writeFileSync(
      pkgPath,
      JSON.stringify({
        name: "workflows-beamflare-test",
        private: true,
        type: "module",
        dependencies: {
          wrangler: "4.104.0"
        }
      })
    )
    const pkgMgr = spawnSync("which", ["bun"]).status === 0 ? "bun" : "npm"
    runOrThrow(pkgMgr, ["install"], WF_DIR)
  }

  fs.writeFileSync(
    path.join(WF_DIR, "wrangler.toml"),
    `name = "workflows-e2e"
main = "worker.ts"
compatibility_date = "2026-05-26"
compatibility_flags = ["nodejs_compat"]

[[workflows]]
name = "order-workflow"
binding = "ORDER_WORKFLOW"
class_name = "OrderWorkflow"

[[d1_databases]]
binding = "DB"
database_name = "orders-db"
database_id = "orders-wf-db-1"
`
  )

  fs.writeFileSync(
    path.join(WF_DIR, "worker.ts"),
    `import { WorkflowEntrypoint } from "cloudflare:workers";
import { NonRetryableError } from "cloudflare:workflows";

const attemptCounts: Record<string, number> = {};

export class OrderWorkflow extends WorkflowEntrypoint<any, any> {
  async run(event: any, step: any) {
    const p = event.payload || {};
    const orderId = String(p.orderId || event.instanceId);

    const validated = await step.do("validate", async () => {
      return { orderId, valid: true, amount: Number(p.amount || 0) };
    });

    if (p.failFast) {
      await step.do("non-retryable-check", { retries: { limit: 4, delay: "10 ms" } }, async () => {
        attemptCounts[orderId] = (attemptCounts[orderId] || 0) + 1;
        throw new NonRetryableError("card_declined");
      });
    }

    const charge = await step.do(
      "flaky-charge",
      { retries: { limit: 3, delay: "15 ms", backoff: "exponential" } },
      async () => {
        const n = (attemptCounts[orderId] || 0) + 1;
        attemptCounts[orderId] = n;
        if (p.failTimes && n <= Number(p.failTimes)) {
          throw new Error("transient_gateway_503_" + n);
        }
        return { charged: true, attempts: n };
      }
    );

    if (p.sleepMs) {
      await step.sleep("cooldown", String(p.sleepMs) + " ms");
    }

    let approvedBy: string | null = null;
    if (p.requireApproval) {
      const ev = await step.waitForEvent("approval", {
        type: "order-approved",
        timeout: "5 seconds"
      });
      approvedBy = String(ev?.payload?.approvedBy || "unknown");
    }

    if (p.secondStepDelayMs) {
      await step.sleep("post-step-wait", String(p.secondStepDelayMs) + " ms");
    }

    const receipt = await step.do("persist-d1", async () => {
      await this.env.DB.exec(
        "CREATE TABLE IF NOT EXISTS receipts (id TEXT PRIMARY KEY, order_id TEXT, amount INTEGER, approved_by TEXT, attempts INTEGER)"
      );
      const receiptId = "rcpt_" + orderId;
      await this.env.DB.prepare(
        "INSERT OR REPLACE INTO receipts (id, order_id, amount, approved_by, attempts) VALUES (?1, ?2, ?3, ?4, ?5)"
      )
        .bind(receiptId, validated.orderId, validated.amount, approvedBy || "", charge.attempts)
        .run();
      return { receiptId };
    });

    return {
      orderId: validated.orderId,
      amount: validated.amount,
      attempts: charge.attempts,
      approvedBy,
      receiptId: receipt.receiptId
    };
  }
}

export default {
  async fetch(request: Request, env: any): Promise<Response> {
    const url = new URL(request.url);
    const pathname = url.pathname;

    if (pathname === "/workflows/attempts" && request.method === "GET") {
      return Response.json(attemptCounts);
    }

    if (pathname === "/workflows/receipts" && request.method === "GET") {
      await env.DB.exec(
        "CREATE TABLE IF NOT EXISTS receipts (id TEXT PRIMARY KEY, order_id TEXT, amount INTEGER, approved_by TEXT, attempts INTEGER)"
      );
      const res = await env.DB.prepare("SELECT * FROM receipts ORDER BY id").all();
      return Response.json({ receipts: res.results });
    }

    if (pathname === "/workflows/start" && request.method === "POST") {
      const body = await request.json();
      const inst = await env.ORDER_WORKFLOW.create({ id: body.id, params: body.params });
      return Response.json({ id: inst.id, status: await inst.status() }, { status: 201 });
    }

    if (pathname === "/workflows/batch" && request.method === "POST") {
      const body = await request.json();
      const insts = await env.ORDER_WORKFLOW.createBatch(body.items || []);
      return Response.json({ ids: insts.map((i: any) => i.id) }, { status: 201 });
    }

    const m = pathname.match(/^\\/workflows\\/([^/]+)(?:\\/(event|pause|resume|terminate|restart))?$/);
    if (m) {
      const id = decodeURIComponent(m[1]);
      const action = m[2];
      const inst = await env.ORDER_WORKFLOW.get(id);
      if (!action && request.method === "GET") {
        return Response.json(await inst.status());
      }
      if (action === "event" && request.method === "POST") {
        const body = await request.json();
        await inst.sendEvent({ type: body.type, payload: body.payload });
        return Response.json({ ok: true });
      }
      if (action === "pause" && request.method === "POST") {
        await inst.pause();
        return Response.json({ ok: true, status: await inst.status() });
      }
      if (action === "resume" && request.method === "POST") {
        await inst.resume();
        return Response.json({ ok: true, status: await inst.status() });
      }
      if (action === "terminate" && request.method === "POST") {
        await inst.terminate();
        return Response.json({ ok: true, status: await inst.status() });
      }
      if (action === "restart" && request.method === "POST") {
        await inst.restart();
        return Response.json({ ok: true, status: await inst.status() });
      }
    }

    return new Response("Not Found", { status: 404 });
  }
};
`
  )
}

function ensureAgentsMcpFixture() {
  fs.mkdirSync(AGENT_MCP_DIR, { recursive: true })
  if (
    !fs.existsSync(path.join(AGENT_MCP_DIR, "node_modules/agents")) ||
    !fs.existsSync(path.join(AGENT_MCP_DIR, "node_modules/@modelcontextprotocol/sdk")) ||
    !fs.existsSync(path.join(AGENT_MCP_DIR, "node_modules/.bin/wrangler"))
  ) {
    fs.writeFileSync(
      path.join(AGENT_MCP_DIR, "package.json"),
      JSON.stringify({
        name: "agents-mcp-beamflare-test",
        private: true,
        type: "module",
        dependencies: {
          agents: "0.36.2",
          "@modelcontextprotocol/sdk": "1.32.2",
          zod: "4.6.7",
          wrangler: "4.104.0"
        }
      })
    )
    const pkgMgr = spawnSync("which", ["bun"]).status === 0 ? "bun" : "npm"
    runOrThrow(pkgMgr, ["install"], AGENT_MCP_DIR)
  }

  fs.writeFileSync(
    path.join(AGENT_MCP_DIR, "wrangler.toml"),
    `name = "agents-mcp-e2e"
main = "worker.ts"
compatibility_date = "2026-05-26"
compatibility_flags = ["nodejs_compat"]

[[durable_objects.bindings]]
name = "NOTES_AGENT"
class_name = "NotesAgent"

[[migrations]]
tag = "v1"
new_sqlite_classes = ["NotesAgent"]
`
  )

  fs.writeFileSync(
    path.join(AGENT_MCP_DIR, "worker.ts"),
    `import { Agent, routeAgentRequest } from "agents";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { WebStandardStreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/webStandardStreamableHttp.js";
import { z } from "zod";

export class NotesAgent extends Agent<any, { count: number; lastTitle: string; alarmTag: string }> {
  initialState = { count: 0, lastTitle: "", alarmTag: "" };

  onStart() {
    this.sql\`CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT NOT NULL, body TEXT NOT NULL)\`;
  }

  async onScheduledNote(payload: { tag: string }) {
    this.setState({
      ...this.state,
      alarmTag: String(payload?.tag || "fired")
    });
  }

  onMessage(connection: any, message: string | ArrayBuffer) {
    if (typeof message === "string") {
      try {
        const parsed = JSON.parse(message);
        if (parsed.type === "ping") {
          connection.send(JSON.stringify({ type: "pong", count: this.state.count, echo: parsed.echo }));
        }
      } catch {}
    }
  }

  async onRequest(request: Request): Promise<Response> {
    const url = new URL(request.url);

    if (url.pathname.endsWith("/notes") && request.method === "POST") {
      const body: any = await request.json();
      const title = String(body.title || "untitled");
      const content = String(body.body || "");
      this.sql\`INSERT INTO notes (title, body) VALUES (\${title}, \${content})\`;
      const rows = this.sql\`SELECT id, title, body FROM notes ORDER BY id ASC\`;
      this.setState({
        ...this.state,
        count: rows.length,
        lastTitle: title
      });
      return Response.json({ ok: true, count: rows.length, state: this.state });
    }

    if (url.pathname.endsWith("/notes") && request.method === "GET") {
      const rows = this.sql\`SELECT id, title, body FROM notes ORDER BY id ASC\`;
      return Response.json({ notes: rows, state: this.state });
    }

    if (url.pathname.endsWith("/schedule") && request.method === "POST") {
      const body: any = await request.json();
      const tag = String(body.tag || "alarm-ok");
      const sched = await this.schedule(1, "onScheduledNote", { tag });
      return Response.json({ ok: true, scheduleId: sched.id });
    }

    // Remote MCP over Streamable HTTP backed directly by this Agent's SQLite DO!
    if (url.pathname.endsWith("/mcp")) {
      const server = new McpServer({ name: "beamflare-notes-mcp", version: "1.0.0" });

      server.registerTool(
        "add_note",
        {
          description: "Persist a note into the Agent Durable Object SQLite database",
          inputSchema: {
            title: z.string(),
            body: z.string()
          }
        },
        async ({ title, body }) => {
          this.sql\`INSERT INTO notes (title, body) VALUES (\${title}, \${body})\`;
          const rows = this.sql\`SELECT id, title, body FROM notes ORDER BY id ASC\`;
          this.setState({ ...this.state, count: rows.length, lastTitle: title });
          return {
            content: [{ type: "text", text: JSON.stringify({ saved: true, title, total: rows.length }) }]
          };
        }
      );

      server.registerTool(
        "list_notes",
        {
          description: "List all notes stored in the Agent Durable Object SQLite database",
          inputSchema: {}
        },
        async () => {
          const rows = this.sql\`SELECT id, title, body FROM notes ORDER BY id ASC\`;
          return {
            content: [{ type: "text", text: JSON.stringify({ notes: rows, count: rows.length }) }]
          };
        }
      );

      server.registerTool(
        "sum_numbers",
        {
          description: "Add two numbers",
          inputSchema: { a: z.number(), b: z.number() }
        },
        async ({ a, b }) => ({
          content: [{ type: "text", text: String(a + b) }]
        })
      );

      server.registerResource(
        "all-notes",
        "notes://all",
        { description: "All notes in JSON", mimeType: "application/json" },
        async (uri) => {
          const rows = this.sql\`SELECT id, title, body FROM notes ORDER BY id ASC\`;
          return {
            contents: [{ uri: uri.href, mimeType: "application/json", text: JSON.stringify(rows) }]
          };
        }
      );

      const transport = new WebStandardStreamableHTTPServerTransport({
        sessionIdGenerator: undefined,
        enableJsonResponse: true
      });
      await server.connect(transport);
      return await transport.handleRequest(request);
    }

    return Response.json({ agent: "NotesAgent", state: this.state });
  }
}

export default {
  async fetch(request: Request, env: any, ctx: any): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname === "/health") {
      return Response.json({ ok: true, runtime: "beamflare-agents-mcp" });
    }
    if (url.pathname === "/mcp") {
      const id = env.NOTES_AGENT.idFromName("mcp-shared");
      const stub = env.NOTES_AGENT.get(id);
      return await stub.fetch(request);
    }
    const agentResp = await routeAgentRequest(request, env);
    if (agentResp) return agentResp;
    return new Response("Not Found", { status: 404 });
  }
};
`
  )
}

async function main() {
  const rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-plat-"))
  let serverProc = null

  const cleanup = () => {
    if (serverProc) {
      try { process.kill(-serverProc.pid, "SIGKILL") } catch {}
      try { serverProc.kill("SIGKILL") } catch {}
    }
    try { fs.rmSync(rootDir, { recursive: true, force: true }) } catch {}
  }

  process.on("SIGINT", () => { cleanup(); process.exit(130) })

  try {
    console.log("\n======================================================================")
    console.log("  Beamflare Platform E2E: Cloudflare Workflows + Agents SDK + Remote MCP")
    console.log("======================================================================\n")

    ensureWorkflowsFixture()
    ensureAgentsMcpFixture()

    console.log("1. Booting Beamflare node...")
    serverProc = spawn(
      process.env.SUNBEAM_BIN || "sunbeam",
      ["run", "--name", `bfplat_${crypto.randomBytes(3).toString("hex")}@127.0.0.1`, "--cookie", COOKIE, "src/server.ts"],
      {
        cwd: process.cwd(),
        env: {
          ...process.env,
          SUNBEAM_RUNTIME_DIR,
          TSBEAM_RUNTIME_DIR: SUNBEAM_RUNTIME_DIR,
          PORT: String(PORT),
          HOST: "127.0.0.1",
          DATA_DIR: path.join(rootDir, "data"),
          STORAGE_ENGINE: "sqlite",
          BEAMFLARE_API_TOKEN: API_TOKEN
        },
        stdio: ["ignore", "pipe", "pipe"],
        detached: true
      }
    )
    serverProc.stdout.on("data", (d) => {
      const s = d.toString().trim()
      if (s) console.log(`   [bf] ${s}`)
    })
    serverProc.stderr.on("data", (d) => {
      const s = d.toString().trim()
      if (s && !s.includes("warning")) console.error(`   [bf err] ${s}`)
    })
    await waitForReady(PORT)
    console.log("   PASS  Beamflare node ready\n")

    const deployEnv = {
      CLOUDFLARE_API_BASE_URL: `http://127.0.0.1:${PORT}/client/v4`,
      CLOUDFLARE_ACCOUNT_ID: ACCOUNT_ID,
      CLOUDFLARE_API_TOKEN: API_TOKEN,
      WRANGLER_SEND_METRICS: "false"
    }

    // =========================================================================
    // PART A: CLOUDFLARE WORKFLOWS E2E
    // =========================================================================
    console.log("2. Deploying Cloudflare Workflows Worker via `wrangler deploy`...")
    runOrThrow(path.join(WF_DIR, "node_modules/.bin/wrangler"), ["deploy"], WF_DIR, deployEnv)
    await httpHostReq(PORT, "/client/v4/zones/test-zone/workers/routes", {
      method: "POST",
      headers: { Authorization: `Bearer ${API_TOKEN}`, "content-type": "application/json" },
      body: JSON.stringify({ pattern: "workflows.beamflare.test/*", script: "workflows-e2e" })
    })
    console.log("   PASS  workflows-e2e deployed\n")

    const wfFetch = (p, init = {}) =>
      httpHostReq(PORT, p, {
        method: init.method || "GET",
        headers: { Host: "workflows.beamflare.test", ...(init.headers || {}) },
        body: init.body !== undefined ? init.body : null
      })

    // 2a. Multi-step + exponential retry + sleep + D1 persistence
    console.log("3. Testing Workflows: step.do + retries/backoff + step.sleep + D1...")
    const start1 = await wfFetch("/workflows/start", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        id: "ord-retry-1",
        params: { orderId: "ord-retry-1", amount: 4200, failTimes: 2, sleepMs: 30 }
      })
    })
    assert.equal(start1.status, 201)
    const done1 = await pollWorkflow(PORT, "ord-retry-1", (s) => s.status === "complete")
    assert.equal(done1.output.orderId, "ord-retry-1")
    assert.equal(done1.output.attempts, 3)
    assert.equal(done1.output.receiptId, "rcpt_ord-retry-1")
    const rcpts = await (await wfFetch("/workflows/receipts")).json()
    assert.ok(rcpts.receipts.some((r) => r.id === "rcpt_ord-retry-1" && r.amount === 4200))
    console.log("   PASS  step.do + 2x retry/backoff + step.sleep + D1 receipt persisted")

    // 2b. NonRetryableError short-circuits immediately
    await wfFetch("/workflows/start", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ id: "ord-nonretry-1", params: { orderId: "ord-nonretry-1", failFast: true } })
    })
    const err1 = await pollWorkflow(PORT, "ord-nonretry-1", (s) => s.status === "errored")
    assert.equal(err1.error.name, "NonRetryableError")
    assert.equal(err1.error.message, "card_declined")
    const attemptsMap = await (await wfFetch("/workflows/attempts")).json()
    assert.equal(attemptsMap["ord-nonretry-1"], 1, "NonRetryableError must not retry")
    console.log("   PASS  NonRetryableError short-circuited on attempt 1")

    // 2c. step.waitForEvent + sendEvent
    await wfFetch("/workflows/start", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        id: "ord-event-1",
        params: { orderId: "ord-event-1", amount: 9900, requireApproval: true }
      })
    })
    await pollWorkflow(PORT, "ord-event-1", (s) => s.status === "waiting")
    await wfFetch("/workflows/ord-event-1/event", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ type: "order-approved", payload: { approvedBy: "sam" } })
    })
    const doneEv = await pollWorkflow(PORT, "ord-event-1", (s) => s.status === "complete")
    assert.equal(doneEv.output.approvedBy, "sam")
    console.log("   PASS  step.waitForEvent transitioned waiting -> complete on sendEvent")

    // 2d. pause -> resume, terminate, and restart
    await wfFetch("/workflows/start", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        id: "ord-pause-1",
        params: { orderId: "ord-pause-1", amount: 100, sleepMs: 80, secondStepDelayMs: 10 }
      })
    })
    await wfFetch("/workflows/ord-pause-1/pause", { method: "POST" })
    await pollWorkflow(PORT, "ord-pause-1", (s) => s.status === "paused")
    await wfFetch("/workflows/ord-pause-1/resume", { method: "POST" })
    const donePause = await pollWorkflow(PORT, "ord-pause-1", (s) => s.status === "complete")
    assert.equal(donePause.output.orderId, "ord-pause-1")

    await wfFetch("/workflows/start", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ id: "ord-term-1", params: { orderId: "ord-term-1", requireApproval: true } })
    })
    await pollWorkflow(PORT, "ord-term-1", (s) => s.status === "waiting")
    await wfFetch("/workflows/ord-term-1/terminate", { method: "POST" })
    const termSt = await (await wfFetch("/workflows/ord-term-1")).json()
    assert.equal(termSt.status, "terminated")

    await wfFetch("/workflows/ord-retry-1/restart", { method: "POST" })
    const restarted = await pollWorkflow(PORT, "ord-retry-1", (s) => s.status === "complete")
    assert.equal(restarted.output.orderId, "ord-retry-1")
    console.log("   PASS  pause()/resume(), terminate(), and restart() verified")

    // 2e. createBatch (10 concurrent workflows)
    const batchItems = Array.from({ length: 10 }, (_, i) => ({
      id: `ord-batch-${i}`,
      params: { orderId: `ord-batch-${i}`, amount: 100 + i }
    }))
    const batchRes = await wfFetch("/workflows/batch", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ items: batchItems })
    })
    assert.equal(batchRes.status, 201)
    const batchStatuses = await Promise.all(
      batchItems.map((it) => pollWorkflow(PORT, it.id, (s) => s.status === "complete"))
    )
    assert.equal(batchStatuses.length, 10)
    console.log("   PASS  createBatch(10) concurrent workflow instances completed 10/10\n")

    // =========================================================================
    // PART B: CLOUDFLARE AGENTS SDK + REMOTE MCP SERVER E2E
    // =========================================================================
    console.log("4. Deploying Cloudflare Agents SDK + Remote MCP Worker via `wrangler deploy`...")
    runOrThrow(path.join(AGENT_MCP_DIR, "node_modules/.bin/wrangler"), ["deploy"], AGENT_MCP_DIR, deployEnv)
    await httpHostReq(PORT, "/client/v4/zones/test-zone/workers/routes", {
      method: "POST",
      headers: { Authorization: `Bearer ${API_TOKEN}`, "content-type": "application/json" },
      body: JSON.stringify({ pattern: "agents.beamflare.test/*", script: "agents-mcp-e2e" })
    })
    const healthRes = await httpHostReq(PORT, "/health", {
      headers: { Host: "agents.beamflare.test" }
    })
    assert.equal(healthRes.status, 200)
    console.log("   PASS  agents-mcp-e2e deployed & healthy\n")

    // 4a. Agent DO HTTP + SQLite + WebSocket live state sync + durable schedule()
    console.log("5. Testing Cloudflare Agents SDK (SQLite + WS cf_agent_state sync + schedule alarm)...")
    const agentBase = `http://127.0.0.1:${PORT}/agents/notes-agent/room-alpha`
    const wsReceived = []
    const ws = new WebSocket(`ws://127.0.0.1:${PORT}/agents/notes-agent/room-alpha`, {
      headers: { Host: "agents.beamflare.test" }
    })
    await new Promise((resolve, reject) => {
      const t = setTimeout(() => reject(new Error("Agent WS connect timeout")), 5000)
      ws.addEventListener("open", () => { clearTimeout(t); resolve() })
      ws.addEventListener("error", (e) => { clearTimeout(t); reject(e) })
    })
    ws.addEventListener("message", (ev) => {
      try { wsReceived.push(JSON.parse(String(ev.data))) } catch {}
    })

    // Ping/pong custom message on Agent WS
    ws.send(JSON.stringify({ type: "ping", echo: "beamflare-agent" }))
    // Mutate state via HTTP -> Agent persists in SQLite & broadcasts cf_agent_state to WS!
    const postNote = await fetch(`${agentBase}/notes`, {
      method: "POST",
      headers: { Host: "agents.beamflare.test", "content-type": "application/json" },
      body: JSON.stringify({ title: "first-note", body: "hello from agents sdk" })
    })
    assert.equal(postNote.status, 200)
    const postData = await postNote.json()
    assert.equal(postData.count, 1)
    assert.equal(postData.state.lastTitle, "first-note")

    // Wait briefly for WS messages (pong + cf_agent_state)
    const wsDeadline = Date.now() + 4000
    while (Date.now() < wsDeadline) {
      const hasPong = wsReceived.some((m) => m.type === "pong" && m.echo === "beamflare-agent")
      const hasState = wsReceived.some((m) => m.type === "cf_agent_state" && m.state?.lastTitle === "first-note")
      if (hasPong && hasState) break
      await sleep(30)
    }
    assert.ok(wsReceived.some((m) => m.type === "pong"), `Expected WS pong, got: ${JSON.stringify(wsReceived)}`)
    assert.ok(
      wsReceived.some((m) => m.type === "cf_agent_state" && m.state?.lastTitle === "first-note"),
      `Expected cf_agent_state broadcast, got: ${JSON.stringify(wsReceived)}`
    )
    ws.close()
    console.log("   PASS  Agent DO SQLite + WebSocket pong + live cf_agent_state broadcast verified")

    // Test Agent durable schedule() -> alarm execution
    const schedRes = await fetch(`${agentBase}/schedule`, {
      method: "POST",
      headers: { Host: "agents.beamflare.test", "content-type": "application/json" },
      body: JSON.stringify({ tag: "alarm-fired-otp29" })
    })
    assert.equal(schedRes.status, 200)
    let alarmState = null
    const alarmDeadline = Date.now() + 5000
    while (Date.now() < alarmDeadline) {
      const g = await (await fetch(`${agentBase}/notes`, { headers: { Host: "agents.beamflare.test" } })).json()
      alarmState = g.state
      if (alarmState?.alarmTag === "alarm-fired-otp29") break
      await sleep(100)
    }
    assert.equal(alarmState?.alarmTag, "alarm-fired-otp29")
    console.log("   PASS  Agent this.schedule(1, ...) fired durable DO alarm & updated state\n")

    // 4b. Remote MCP Server tested with REAL @modelcontextprotocol/sdk Client!
    console.log("6. Testing Remote MCP Server with official @modelcontextprotocol/sdk Client...")
    const mcpReq = createRequire(path.join(AGENT_MCP_DIR, "package.json"))
    const { Client } = mcpReq("@modelcontextprotocol/sdk/client/index.js")
    const { StreamableHTTPClientTransport } = mcpReq("@modelcontextprotocol/sdk/client/streamableHttp.js")

    const mcpClient = new Client({ name: "beamflare-e2e-client", version: "1.0.0" })
    const transport = new StreamableHTTPClientTransport(new URL(`http://127.0.0.1:${PORT}/mcp`), {
      requestInit: { headers: { Host: "agents.beamflare.test" } }
    })
    await mcpClient.connect(transport)

    const tools = await mcpClient.listTools()
    const toolNames = tools.tools.map((t) => t.name).sort()
    assert.deepEqual(toolNames, ["add_note", "list_notes", "sum_numbers"])

    const sumOut = await mcpClient.callTool({ name: "sum_numbers", arguments: { a: 19, b: 23 } })
    assert.equal(sumOut.content[0].text, "42")

    const addOut = await mcpClient.callTool({
      name: "add_note",
      arguments: { title: "mcp-otp29", body: "Remote MCP persisted in DO SQLite" }
    })
    assert.equal(JSON.parse(addOut.content[0].text).saved, true)

    const listOut = await mcpClient.callTool({ name: "list_notes", arguments: {} })
    const listed = JSON.parse(listOut.content[0].text)
    assert.ok(listed.notes.some((n) => n.title === "mcp-otp29"))

    const resources = await mcpClient.listResources()
    assert.ok(resources.resources.some((r) => r.uri === "notes://all"))
    const readRes = await mcpClient.readResource({ uri: "notes://all" })
    assert.ok(readRes.contents[0].text.includes("mcp-otp29"))

    // Concurrent MCP tool calls (c=10, 50 calls)
    const concResults = await Promise.all(
      Array.from({ length: 50 }, (_, i) =>
        mcpClient.callTool({ name: "sum_numbers", arguments: { a: i, b: 100 } })
      )
    )
    for (let i = 0; i < 50; i++) {
      assert.equal(concResults[i].content[0].text, String(i + 100))
    }
    await mcpClient.close()
    console.log("   PASS  MCP listTools + callTool (DO SQLite) + readResource + 50/50 concurrent tool calls OK\n")

    // =========================================================================
    // PART C: CRASH / REBOOT DURABILITY (SIGKILL mid-workflow + step memoization!)
    // =========================================================================
    console.log("7. Testing Workflow crash/reboot durability (SIGKILL while waiting -> resume -> memoized replay)...")
    const durStart = await wfFetch("/workflows/start", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        id: "ord-crash-dur-1",
        params: { orderId: "ord-crash-dur-1", amount: 7777, requireApproval: true }
      })
    })
    assert.equal(durStart.status, 201)
    await pollWorkflow(PORT, "ord-crash-dur-1", (s) => s.status === "waiting")

    // SIGKILL the entire Beamflare BEAM VM mid-workflow!
    try { process.kill(-serverProc.pid, "SIGKILL") } catch {}
    try { serverProc.kill("SIGKILL") } catch {}
    await sleep(300)

    // Reboot fresh Beamflare VM on the exact same DATA_DIR!
    serverProc = spawn(
      process.env.SUNBEAM_BIN || "sunbeam",
      ["run", "--name", `bfplat_reboot_${crypto.randomBytes(3).toString("hex")}@127.0.0.1`, "--cookie", COOKIE, "src/server.ts"],
      {
        cwd: process.cwd(),
        env: {
          ...process.env,
          SUNBEAM_RUNTIME_DIR,
          TSBEAM_RUNTIME_DIR: SUNBEAM_RUNTIME_DIR,
          PORT: String(PORT),
          HOST: "127.0.0.1",
          DATA_DIR: path.join(rootDir, "data"),
          STORAGE_ENGINE: "sqlite",
          BEAMFLARE_API_TOKEN: API_TOKEN
        },
        stdio: ["ignore", "pipe", "pipe"],
        detached: true
      }
    )
    await waitForReady(PORT)

    // Verify workflow auto-resumed into `waiting` and did NOT re-execute `flaky-charge` (memoized on disk!)
    await pollWorkflow(PORT, "ord-crash-dur-1", (s) => s.status === "waiting")
    const attemptsAfterReboot = await (await wfFetch("/workflows/attempts")).json()
    assert.equal(
      attemptsAfterReboot["ord-crash-dur-1"] ?? 0,
      0,
      `flaky-charge must be memoized from disk after reboot, not re-executed (got ${JSON.stringify(attemptsAfterReboot)})`
    )
    await wfFetch("/workflows/ord-crash-dur-1/event", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ type: "order-approved", payload: { approvedBy: "reboot-recovery" } })
    })
    const doneAfterReboot = await pollWorkflow(PORT, "ord-crash-dur-1", (s) => s.status === "complete")
    assert.equal(doneAfterReboot.output.approvedBy, "reboot-recovery")
    assert.equal(doneAfterReboot.output.amount, 7777)
    console.log("   PASS  Workflow survived SIGKILL + reboot, replayed memoized steps (0 re-runs), completed on sendEvent!\n")

    console.log("======================================================================")
    console.log("  ALL PLATFORM E2E CHECKS PASSED (Workflows + Agents SDK + Remote MCP)")
    console.log("======================================================================\n")
  } finally {
    cleanup()
  }
}

main().catch((err) => {
  console.error("\nPLATFORM E2E FAILED:", err)
  process.exit(1)
})
