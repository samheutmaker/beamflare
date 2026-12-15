/**
 * Compatibility #2: Worker-to-Worker `WorkerEntrypoint` RPC (default + named
 * entrypoints + `RpcTarget`) AND Workers Static Assets Routing Parity
 * (`not_found_handling`, `html_handling`, `run_worker_first`).
 *
 * Usage:
 *   npm run test:rpc-assets    # Full spec conformance E2E via real `wrangler deploy`
 *   npm run bench:rpc-assets   # E2E + head-to-head Beamflare vs workerd benchmark
 */
import assert from "node:assert/strict"
import { spawn, spawnSync } from "node:child_process"
import crypto from "node:crypto"
import fs from "node:fs"
import http from "node:http"
import os from "node:os"
import path from "node:path"

const SUNBEAM_RUNTIME_DIR =
  process.env.SUNBEAM_RUNTIME_DIR || process.env.TSBEAM_RUNTIME_DIR || path.resolve(process.cwd(), "../tsbeam/runtime")
const RUN_BENCH = process.argv.includes("--bench")

const BF_PORT = 18966
const WD_AUTH_PORT = 18967
const WD_CALLER_PORT = 18968
const COOKIE = "bf_rpc_assets_e2e_cookie"
const API_TOKEN = "bf-rpc-assets-e2e-token"
const ACCOUNT_ID = "00000000000000000000000000000000"

const WRANGLER_CANDIDATES = [
  process.env.WRANGLER_BIN,
  "/Users/sam/Desktop/inference/src/monorepo/inference/node_modules/.bin/wrangler",
  path.join(os.tmpdir(), "beamflare-platform-cache-v1/workflows-app/node_modules/.bin/wrangler")
].filter(Boolean)
const WRANGLER_BIN = WRANGLER_CANDIDATES.find((p) => fs.existsSync(p))
if (!WRANGLER_BIN) {
  console.error("ERROR: Could not find wrangler binary. Set WRANGLER_BIN.")
  process.exit(1)
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))
const agent = new http.Agent({ keepAlive: true, maxSockets: 64 })

function reqHttp(port, reqPath, { method = "GET", headers = {}, body = null, _retried = false } = {}) {
  return new Promise((resolve) => {
    const retried = _retried
    const t0 = performance.now()
    const hdrs = { ...headers }
    const buf = body !== null ? Buffer.from(body, "utf8") : null
    if (buf !== null) hdrs["content-length"] = buf.length
    const r = http.request({ hostname: "127.0.0.1", port, path: reqPath, method, headers: hdrs, agent: retried ? false : agent }, (res) => {
      const chunks = []
      res.on("data", (c) => chunks.push(c))
      res.on("end", () =>
        resolve({
          status: res.statusCode || 0,
          headers: res.headers,
          ms: performance.now() - t0,
          body: Buffer.concat(chunks).toString("utf8")
        })
      )
    })
    r.on("error", (err) => {
      const msg = err?.message || String(err)
      if (!retried && /ECONNRESET|EPIPE|socket hang up/i.test(msg)) {
        resolve(reqHttp(port, reqPath, { method, headers: { ...headers, connection: "close" }, body, _retried: true }))
        return
      }
      resolve({ status: 0, headers: {}, ms: performance.now() - t0, body: "", error: msg })
    })
    if (buf !== null) r.end(buf)
    else r.end()
  })
}

async function waitForHttp(port, reqPath, timeoutMs = 25000) {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    const r = await reqHttp(port, reqPath)
    if (r.status >= 200 && r.status < 500) return
    await sleep(120)
  }
  throw new Error(`Timed out waiting for http://127.0.0.1:${port}${reqPath}`)
}

async function benchHttp(port, total, conc, reqFactory) {
  await Promise.all(
    Array.from({ length: Math.min(conc, 16) }, (_, i) => {
      const opts = reqFactory(-1 - i)
      return reqHttp(port, opts.path, opts)
    })
  )
  let ok = 0
  let next = 0
  const lats = []
  const t0 = performance.now()
  await Promise.all(
    Array.from({ length: conc }, async () => {
      while (true) {
        const idx = next++
        if (idx >= total) break
        const opts = reqFactory(idx)
        const r = await reqHttp(port, opts.path, opts)
        if (r.status >= 200 && r.status < 300) ok++
        lats.push(r.ms)
      }
    })
  )
  const sec = (performance.now() - t0) / 1000
  lats.sort((a, b) => a - b)
  return {
    ok,
    total,
    rps: total / sec,
    p50: lats[Math.floor(lats.length * 0.5)] || 0,
    p95: lats[Math.floor(lats.length * 0.95)] || 0
  }
}

// ---------------------------------------------------------------------------
// Worker sources
// ---------------------------------------------------------------------------

const AUTH_WORKER_SRC = `
import { WorkerEntrypoint, RpcTarget } from "cloudflare:workers";

let auditEvents = [];

class Session extends RpcTarget {
  constructor(user) {
    super();
    this.user = user;
  }
  getRole() {
    return "admin:" + this.user;
  }
  greet(prefix) {
    return String(prefix).toUpperCase() + " " + this.user;
  }
  failRole() {
    throw new Error("session-error:" + this.user);
  }
}

export default class AuthWorker extends WorkerEntrypoint {
  async fetch(request) {
    const url = new URL(request.url);
    return Response.json({
      auth: true,
      method: "default-class",
      path: url.pathname,
      hasSecret: !!this.env.AUTH_SECRET,
      ctxWaitUntil: typeof this.ctx?.waitUntil === "function"
    });
  }
  verifyToken(token) {
    return { valid: token === "good-token", token };
  }
  add(a, b) {
    return a + b;
  }
  failWith(msg) {
    throw new Error(msg);
  }
  createSession(user) {
    return new Session(user);
  }
  getCalleeSecret() {
    return this.env.AUTH_SECRET ?? null;
  }
}

export class AdminEntrypoint extends WorkerEntrypoint {
  getSecretTag() {
    return "tag:" + this.env.AUTH_SECRET;
  }
  async audit(action) {
    this.ctx.waitUntil(
      Promise.resolve().then(() => {
        auditEvents.push(action);
      })
    );
    return { action, hasSecret: !!this.env.AUTH_SECRET, ctxWaitUntil: typeof this.ctx?.waitUntil === "function" };
  }
  getAuditEvents() {
    return auditEvents.slice();
  }
  async fetch(request) {
    return new Response("admin-fetch:" + new URL(request.url).pathname);
  }
}
`

const CALLER_WORKER_SRC = `
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const p = url.pathname;
    try {
      if (p === "/api/rpc/fetch") {
        const res = await env.AUTH_SVC.fetch("https://auth-rpc-worker/default-fetch");
        return Response.json({ status: res.status, body: await res.json() });
      }
      if (p === "/api/rpc/verify") {
        return Response.json(await env.AUTH_SVC.verifyToken(url.searchParams.get("token") || ""));
      }
      if (p === "/api/rpc/add") {
        const a = Number(url.searchParams.get("a") || 0);
        const b = Number(url.searchParams.get("b") || 0);
        const sum = await env.AUTH_SVC.add(a, b);
        return Response.json({ sum, isNumber: typeof sum === "number" });
      }
      if (p === "/api/rpc/fail") {
        try {
          await env.AUTH_SVC.failWith("boom-from-auth");
          return Response.json({ error: "none" });
        } catch (e) {
          return Response.json({ error: e.message, name: e.name });
        }
      }
      if (p === "/api/rpc/session") {
        const session = await env.AUTH_SVC.createSession("alice");
        const role = await session.getRole();
        const greet = await session.greet("hello");
        const disposer = typeof session[Symbol.dispose];
        try { session[Symbol.dispose](); } catch {}
        let failErr = null;
        try { await session.failRole(); } catch (e) { failErr = e.message; }
        return Response.json({ role, greet, disposer, failErr });
      }
      if (p === "/api/rpc/admin") {
        const tag = await env.ADMIN_SVC.getSecretTag();
        const audit = await env.ADMIN_SVC.audit("login");
        const events = await env.ADMIN_SVC.getAuditEvents();
        return Response.json({ tag, audit, events });
      }
      if (p === "/api/rpc/admin-fetch") {
        const res = await env.ADMIN_SVC.fetch("https://auth-rpc-worker/admin");
        return Response.json({ status: res.status, text: await res.text() });
      }
      if (p === "/api/rpc/default-env") {
        const calleeSecret = await env.AUTH_SVC.getCalleeSecret();
        return Response.json({
          calleeSecret,
          callerSecret: env.AUTH_SECRET ?? null,
          callerHasSecret: env.AUTH_SECRET !== undefined
        });
      }
      if (p === "/api/rpc/admin-env-isolation") {
        return Response.json({
          callerSecret: env.AUTH_SECRET ?? null,
          callerHasSecret: env.AUTH_SECRET !== undefined
        });
      }
      if (p === "/api/rpc/missing-method") {
        try {
          await env.AUTH_SVC.doesNotExist(1, 2);
          return Response.json({ error: "none" });
        } catch (e) {
          return Response.json({ error: e.message });
        }
      }
      if (p === "/api/rpc/plain") {
        const pong = await env.PLAIN_SVC.ping("hi");
        const arr = await env.PLAIN_SVC.echoArgs(1, { a: 2 });
        return Response.json({ pong, arr, isArray: Array.isArray(arr) });
      }
      if (p === "/api/rpc/is-thenable") {
        return Response.json({
          authThen: typeof env.AUTH_SVC.then,
          adminThen: typeof env.ADMIN_SVC.then,
          authCatch: typeof env.AUTH_SVC.catch,
          authFinally: typeof env.AUTH_SVC.finally
        });
      }
      if (p === "/api/assets-binding") {
        const res = await env.ASSETS.fetch(new Request("https://caller-spa-worker/"));
        return Response.json({ status: res.status, body: await res.text(), ct: res.headers.get("content-type") });
      }
      if (p.startsWith("/api/")) {
        return Response.json({ worker: true, path: p, method: request.method });
      }
      return Response.json({ worker: true, fallback: true, path: p });
    } catch (err) {
      return Response.json({ topError: err?.message || String(err) }, { status: 500 });
    }
  }
};
`

const SIMPLE_WORKER_SRC = `
export default {
  async fetch(request) {
    const url = new URL(request.url);
    return Response.json({ worker: true, path: url.pathname });
  }
};
`

const PLAIN_WORKER_SRC = `
export default {
  async fetch(request) {
    return Response.json({ plain: true, path: new URL(request.url).pathname });
  },
  ping(x) {
    return "pong:" + x;
  },
  echoArgs(a, b) {
    return [a, b];
  }
};
`

function makeStaticPublic(dir, files) {
  fs.mkdirSync(dir, { recursive: true })
  for (const [rel, content] of Object.entries(files)) {
    const full = path.join(dir, rel)
    fs.mkdirSync(path.dirname(full), { recursive: true })
    fs.writeFileSync(full, content)
  }
}

async function main() {
  const rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-rpc-assets-e2e-"))
  const procs = []
  const cleanup = () => {
    for (const p of procs) {
      if (!p || !p.pid) continue
      try { process.kill(-p.pid, "SIGKILL") } catch {}
      try { p.kill("SIGKILL") } catch {}
    }
    try { fs.rmSync(rootDir, { recursive: true, force: true }) } catch {}
  }
  process.on("SIGINT", () => { cleanup(); process.exit(130) })

  const mkWorkerDir = (name, workerSrc, tomlBody, publicFiles) => {
    const dir = path.join(rootDir, name)
    fs.mkdirSync(dir, { recursive: true })
    fs.writeFileSync(path.join(dir, "worker.js"), workerSrc)
    if (publicFiles) {
      makeStaticPublic(path.join(dir, "public"), publicFiles)
    }
    fs.writeFileSync(path.join(dir, "wrangler.toml"), tomlBody)
    return dir
  }

  const deploy = (name, dir) => {
    console.log(`   deploying ${name} via wrangler deploy...`)
    const dep = spawnSync(WRANGLER_BIN, ["deploy"], {
      cwd: dir,
      env: {
        ...process.env,
        CLOUDFLARE_API_BASE_URL: `http://127.0.0.1:${BF_PORT}/client/v4`,
        CLOUDFLARE_ACCOUNT_ID: ACCOUNT_ID,
        CLOUDFLARE_API_TOKEN: API_TOKEN,
        WRANGLER_SEND_METRICS: "false"
      },
      encoding: "utf8",
      timeout: 120000
    })
    assert.equal(dep.status, 0, `wrangler deploy ${name} failed: ${dep.stderr || dep.stdout}`)
  }

  try {
    console.log("\n======================================================================")
    console.log("  Beamflare WorkerEntrypoint RPC + Static Assets Routing Parity E2E")
    console.log("======================================================================\n")

    // -----------------------------------------------------------------------
    // Fixtures
    // -----------------------------------------------------------------------
    const AUTH_SECRET = "auth-super-secret-123"
    const authDir = mkWorkerDir(
      "auth-rpc-worker",
      AUTH_WORKER_SRC,
      `name = "auth-rpc-worker"
main = "worker.js"
compatibility_date = "2026-05-26"

[vars]
AUTH_SECRET = "${AUTH_SECRET}"
`
    )

    const plainRpcDir = mkWorkerDir(
      "plain-rpc-worker",
      PLAIN_WORKER_SRC,
      `name = "plain-rpc-worker"
main = "worker.js"
compatibility_date = "2026-05-26"
`
    )

    const spaNavDir = mkWorkerDir(
      "spa-nav-worker",
      SIMPLE_WORKER_SRC,
      `name = "spa-nav-worker"
main = "worker.js"
compatibility_date = "2026-05-26"

[assets]
directory = "./public"
binding = "ASSETS"
not_found_handling = "single-page-application"
`,
      {
        "index.html": "<html><body>SPA-NAV-INDEX</body></html>",
        "app.js": "console.log('spa-nav-app')\n"
      }
    )

    const docs404Dir = mkWorkerDir(
      "docs-404-worker",
      SIMPLE_WORKER_SRC,
      `name = "docs-404-worker"
main = "worker.js"
compatibility_date = "2026-05-26"

[assets]
directory = "./public"
binding = "ASSETS"
not_found_handling = "404-page"
run_worker_first = ["/api/*"]
`,
      {
        "404.html": "<html><body>ROOT-404</body></html>",
        "blog/404.html": "<html><body>BLOG-404</body></html>",
        "about.html": "<html><body>ABOUT-HTML</body></html>",
        "docs/index.html": "<html><body>DOCS-INDEX</body></html>"
      }
    )

    const htmlForceDir = mkWorkerDir(
      "html-force-worker",
      SIMPLE_WORKER_SRC,
      `name = "html-force-worker"
main = "worker.js"
compatibility_date = "2026-05-26"

[assets]
directory = "./public"
binding = "ASSETS"
html_handling = "force-trailing-slash"
`,
      {
        "about.html": "<html><body>FORCE-ABOUT</body></html>",
        "docs/index.html": "<html><body>FORCE-DOCS</body></html>"
      }
    )

    const htmlDropDir = mkWorkerDir(
      "html-drop-worker",
      SIMPLE_WORKER_SRC,
      `name = "html-drop-worker"
main = "worker.js"
compatibility_date = "2026-05-26"

[assets]
directory = "./public"
binding = "ASSETS"
html_handling = "drop-trailing-slash"
`,
      {
        "index.html": "<html><body>DROP-INDEX</body></html>",
        "about/index.html": "<html><body>DROP-ABOUT</body></html>",
        "docs.html": "<html><body>DROP-DOCS</body></html>"
      }
    )

    const htmlNoneDir = mkWorkerDir(
      "html-none-worker",
      SIMPLE_WORKER_SRC,
      `name = "html-none-worker"
main = "worker.js"
compatibility_date = "2026-05-26"

[assets]
directory = "./public"
binding = "ASSETS"
html_handling = "none"
`,
      {
        "index.html": "<html><body>NONE-INDEX</body></html>",
        "about.html": "<html><body>NONE-ABOUT</body></html>"
      }
    )

    const callerDir = mkWorkerDir(
      "caller-spa-worker",
      CALLER_WORKER_SRC,
      `name = "caller-spa-worker"
main = "worker.js"
compatibility_date = "2026-05-26"

[[services]]
binding = "AUTH_SVC"
service = "auth-rpc-worker"

[[services]]
binding = "ADMIN_SVC"
service = "auth-rpc-worker"
entrypoint = "AdminEntrypoint"

[[services]]
binding = "PLAIN_SVC"
service = "plain-rpc-worker"

[assets]
directory = "./public"
binding = "ASSETS"
not_found_handling = "single-page-application"
run_worker_first = ["/api/*", "!/api/static.json"]
`,
      {
        "index.html": "<html><body>SPA-INDEX</body></html>",
        "app.js": "console.log('caller-app')\n",
        "about.html": "<html><body>ABOUT-HTML</body></html>",
        "contact/index.html": "<html><body>CONTACT-INDEX</body></html>",
        "api/static.json": '{"static":true}',
        "api/shadowed.txt": "STATIC-SHADOWED"
      }
    )

    // -----------------------------------------------------------------------
    // Boot Beamflare
    // -----------------------------------------------------------------------
    console.log("1. Booting Beamflare node...")
    const bfProc = spawn(
      process.env.SUNBEAM_BIN || "sunbeam",
      ["run", "--name", `bfra_${crypto.randomBytes(3).toString("hex")}@127.0.0.1`, "--cookie", COOKIE, "src/server.ts"],
      {
        cwd: process.cwd(),
        env: {
          ...process.env,
          SUNBEAM_RUNTIME_DIR,
          TSBEAM_RUNTIME_DIR: SUNBEAM_RUNTIME_DIR,
          PORT: String(BF_PORT),
          HOST: "127.0.0.1",
          DATA_DIR: path.join(rootDir, "bf-data"),
          STORAGE_ENGINE: "sqlite",
          BEAMFLARE_API_TOKEN: API_TOKEN
        },
        stdio: ["ignore", "pipe", "pipe"],
        detached: true
      }
    )
    procs.push(bfProc)
    if (process.env.BF_DEBUG === "1") {
      bfProc.stdout.on("data", (d) => process.stderr.write(String(d)))
      bfProc.stderr.on("data", (d) => process.stderr.write(String(d)))
    }
    await waitForHttp(BF_PORT, "/__beamflare/status")
    console.log("   PASS  Beamflare ready")

    // -----------------------------------------------------------------------
    // Deploy all Workers (caller last so it is active for direct bench paths)
    // -----------------------------------------------------------------------
    console.log("2. Deploying Workers via real `wrangler deploy`...")
    deploy("auth-rpc-worker", authDir)
    deploy("plain-rpc-worker", plainRpcDir)
    deploy("spa-nav-worker", spaNavDir)
    deploy("docs-404-worker", docs404Dir)
    deploy("html-force-worker", htmlForceDir)
    deploy("html-drop-worker", htmlDropDir)
    deploy("html-none-worker", htmlNoneDir)
    deploy("caller-spa-worker", callerDir)
    console.log("   PASS  Deployed 8 Workers (WorkerEntrypoint classes + plain object RPC + assets configs)\n")

    const bfGet = (reqPath, opts) => reqHttp(BF_PORT, reqPath, opts)
    const workerPath = (scriptName, reqPath) => `/__worker/${scriptName}${reqPath}`

    // -----------------------------------------------------------------------
    // 3. WorkerEntrypoint RPC (default + named + RpcTarget)
    // -----------------------------------------------------------------------
    console.log("3. Verifying Worker-to-Worker WorkerEntrypoint RPC...")

    // Default WorkerEntrypoint HTTP .fetch() through service binding
    let r = await bfGet("/api/rpc/fetch")
    assert.equal(r.status, 200, r.body)
    let j = JSON.parse(r.body)
    assert.equal(j.status, 200)
    assert.equal(j.body.auth, true)
    assert.equal(j.body.method, "default-class")
    assert.equal(j.body.path, "/default-fetch")
    assert.equal(j.body.hasSecret, true)
    assert.equal(j.body.ctxWaitUntil, true)
    console.log("   PASS  default WorkerEntrypoint class .fetch() via service binding")

    // Direct HTTP route to a WorkerEntrypoint default class export
    r = await bfGet(workerPath("auth-rpc-worker", "/direct-hit"))
    assert.equal(r.status, 200, r.body)
    j = JSON.parse(r.body)
    assert.equal(j.auth, true)
    assert.equal(j.path, "/direct-hit")
    assert.equal(j.hasSecret, true)
    console.log("   PASS  default WorkerEntrypoint class serves direct HTTP requests")

    // RPC methods
    r = await bfGet("/api/rpc/verify?token=good-token")
    j = JSON.parse(r.body)
    assert.deepEqual(j, { valid: true, token: "good-token" })

    r = await bfGet("/api/rpc/add?a=19&b=23")
    j = JSON.parse(r.body)
    assert.equal(j.sum, 42)
    assert.equal(j.isNumber, true)
    console.log("   PASS  default entrypoint RPC .verifyToken() + .add() (sync returns wrapped in Promise)")

    // Error propagation
    r = await bfGet("/api/rpc/fail")
    j = JSON.parse(r.body)
    assert.equal(j.error, "boom-from-auth")
    assert.equal(j.name, "Error")
    console.log("   PASS  RPC thrown error propagates cleanly to caller (message preserved)")

    // RpcTarget return value
    r = await bfGet("/api/rpc/session")
    assert.equal(r.status, 200, r.body)
    j = JSON.parse(r.body)
    assert.equal(j.role, "admin:alice")
    assert.equal(j.greet, "HELLO alice")
    assert.equal(j.disposer, "function")
    assert.equal(j.failErr, "session-error:alice")
    console.log("   PASS  RpcTarget return value (.getRole/.greet/error/Symbol.dispose)")

    // Named entrypoint (entrypoint = "AdminEntrypoint") + callee env + waitUntil
    r = await bfGet("/api/rpc/admin")
    assert.equal(r.status, 200, r.body)
    j = JSON.parse(r.body)
    assert.equal(j.tag, `tag:${AUTH_SECRET}`)
    assert.equal(j.audit.action, "login")
    assert.equal(j.audit.hasSecret, true)
    assert.equal(j.audit.ctxWaitUntil, true)
    assert.deepEqual(j.events, ["login"])
    console.log("   PASS  named AdminEntrypoint RPC .getSecretTag() + .audit() with ctx.waitUntil tracked")

    // Named entrypoint fetch
    r = await bfGet("/api/rpc/admin-fetch")
    j = JSON.parse(r.body)
    assert.equal(j.status, 200)
    assert.equal(j.text, "admin-fetch:/admin")
    console.log("   PASS  named AdminEntrypoint .fetch() via service binding")

    // Strict env isolation
    r = await bfGet("/api/rpc/default-env")
    assert.equal(r.status, 200, r.body)
    j = JSON.parse(r.body)
    assert.equal(j.calleeSecret, AUTH_SECRET)
    assert.equal(j.callerSecret, null)
    assert.equal(j.callerHasSecret, false)

    r = await bfGet("/api/rpc/admin-env-isolation")
    j = JSON.parse(r.body)
    assert.equal(j.callerSecret, null)
    assert.equal(j.callerHasSecret, false)
    console.log("   PASS  strict env isolation (callee sees AUTH_SECRET, caller does not)")

    // Missing method error matches workerd wording
    r = await bfGet("/api/rpc/missing-method")
    j = JSON.parse(r.body)
    assert.equal(j.error, 'The RPC receiver does not implement the method "doesNotExist".')
    console.log("   PASS  missing RPC method rejects cleanly with workerd-compatible message")

    // Stub must not be thenable
    r = await bfGet("/api/rpc/is-thenable")
    j = JSON.parse(r.body)
    assert.equal(j.authThen, "undefined")
    assert.equal(j.adminThen, "undefined")
    assert.equal(j.authCatch, "undefined")
    assert.equal(j.authFinally, "undefined")
    console.log("   PASS  service binding stub .then/.catch/.finally are undefined (never thenable)")

    // Plain object default export RPC methods
    r = await bfGet("/api/rpc/plain")
    assert.equal(r.status, 200, r.body)
    j = JSON.parse(r.body)
    assert.equal(j.pong, "pong:hi")
    assert.deepEqual(j.arr, [1, { a: 2 }])
    assert.equal(j.isArray, true)
    console.log("   PASS  plain object default export RPC methods (.ping/.echoArgs) preserve return values")

    // env.ASSETS binding fetch
    r = await bfGet("/api/assets-binding")
    assert.equal(r.status, 200, r.body)
    j = JSON.parse(r.body)
    assert.equal(j.status, 200)
    assert.ok(j.body.includes("SPA-INDEX"))
    assert.ok(String(j.ct).includes("text/html"))
    console.log("   PASS  env.ASSETS.fetch() binding serves static index.html\n")

    // -----------------------------------------------------------------------
    // 4. Static Assets routing on caller-spa-worker (static routing + SPA)
    // -----------------------------------------------------------------------
    console.log("4. Verifying caller-spa-worker assets (html_handling + run_worker_first + SPA)...")

    r = await bfGet("/app.js")
    assert.equal(r.status, 200, r.body)
    assert.ok(r.body.includes("caller-app"))
    assert.ok(String(r.headers["content-type"]).includes("javascript"))
    const etag = r.headers.etag
    assert.ok(etag && etag.startsWith('"'), `missing etag: ${etag}`)
    assert.ok(String(r.headers["cache-control"]).length > 0)
    console.log("   PASS  exact static asset GET /app.js (Content-Type + ETag + Cache-Control)")

    r = await bfGet("/app.js", { method: "HEAD" })
    assert.equal(r.status, 200)
    assert.equal(r.body, "")

    r = await bfGet("/app.js", { headers: { "If-None-Match": etag } })
    assert.equal(r.status, 304)
    assert.equal(r.body, "")
    console.log("   PASS  HEAD /app.js + If-None-Match 304 Not Modified")

    // html_handling auto-trailing-slash
    r = await bfGet("/about")
    assert.equal(r.status, 200, r.body)
    assert.ok(r.body.includes("ABOUT-HTML"))

    r = await bfGet("/about.html")
    assert.equal(r.status, 307)
    assert.equal(r.headers.location, "/about")

    r = await bfGet("/contact")
    assert.equal(r.status, 307)
    assert.equal(r.headers.location, "/contact/")

    r = await bfGet("/contact/")
    assert.equal(r.status, 200, r.body)
    assert.ok(r.body.includes("CONTACT-INDEX"))

    r = await bfGet("/index.html")
    assert.equal(r.status, 307)
    assert.equal(r.headers.location, "/")
    console.log("   PASS  auto-trailing-slash (/about -> about.html, /about.html -> 307 /about, /contact -> 307 /contact/, /index.html -> 307 /)")

    // run_worker_first glob + negation
    r = await bfGet("/api/shadowed.txt")
    assert.equal(r.status, 200, r.body)
    j = JSON.parse(r.body)
    assert.equal(j.worker, true)
    assert.equal(j.path, "/api/shadowed.txt")
    console.log("   PASS  run_worker_first positive glob /api/* routes /api/shadowed.txt to Worker (beats static file)")

    r = await bfGet("/api/static.json")
    assert.equal(r.status, 200, r.body)
    assert.deepEqual(JSON.parse(r.body), { static: true })
    assert.equal(r.headers.location, undefined)
    console.log("   PASS  run_worker_first negation !/api/static.json serves static /api/static.json directly")

    // SPA fallback with static routing (has_static_routing => not_found_handling applies to all requests)
    r = await bfGet("/dashboard/users/42", { headers: { Accept: "text/html" } })
    assert.equal(r.status, 200, r.body)
    assert.ok(r.body.includes("SPA-INDEX"))
    assert.ok(String(r.headers["content-type"]).includes("text/html"))

    // Parity: with run_worker_first array (static routing), workerd applies not_found_handling
    // regardless of Accept/Sec-Fetch-Mode (verified against live workerd).
    r = await bfGet("/missing.json", { headers: { Accept: "application/json" } })
    assert.equal(r.status, 200, r.body)
    assert.ok(r.body.includes("SPA-INDEX"))
    console.log("   PASS  SPA fallback /dashboard/users/42 -> 200 index.html (static-routing parity)")

    // Worker still runs for unmatched paths when not_found_handling=none etc. tested on other workers
    console.log("")

    // -----------------------------------------------------------------------
    // 5. SPA navigation rule without static routing (exact workerd semantics)
    // -----------------------------------------------------------------------
    console.log("5. Verifying SPA navigation semantics (no run_worker_first)...")

    // Navigation request: Sec-Fetch-Mode: navigate (browser navigation also sends Accept: text/html)
    r = await bfGet(workerPath("spa-nav-worker", "/dashboard/users/42"), {
      headers: { Accept: "text/html", "Sec-Fetch-Mode": "navigate" }
    })
    assert.equal(r.status, 200, r.body)
    assert.ok(r.body.includes("SPA-NAV-INDEX"))
    assert.ok(String(r.headers["content-type"]).includes("text/html"))
    console.log("   PASS  GET /dashboard/users/42 navigation (Accept: text/html + Sec-Fetch-Mode: navigate) -> 200 index.html")

    // Non-navigation fetch falls through to Worker
    r = await bfGet(workerPath("spa-nav-worker", "/missing.json"), {
      headers: { Accept: "application/json" }
    })
    assert.equal(r.status, 200, r.body)
    j = JSON.parse(r.body)
    assert.equal(j.worker, true)
    assert.equal(j.path, "/missing.json")
    console.log("   PASS  GET /missing.json with Accept: application/json falls through to Worker")

    // Accept: text/html alone does NOT trigger SPA fallback in modern workerd (compat flag)
    r = await bfGet(workerPath("spa-nav-worker", "/unknown-route"), {
      headers: { Accept: "text/html" }
    })
    assert.equal(r.status, 200, r.body)
    j = JSON.parse(r.body)
    assert.equal(j.worker, true)
    console.log("   PASS  Accept: text/html alone falls through (parity with live workerd navigation flag)")

    // Static asset still served directly
    r = await bfGet(workerPath("spa-nav-worker", "/app.js"))
    assert.equal(r.status, 200)
    assert.ok(r.body.includes("spa-nav-app"))
    console.log("")

    // -----------------------------------------------------------------------
    // 6. 404-page hierarchy + auto-trailing-slash (docs-404-worker)
    // -----------------------------------------------------------------------
    console.log("6. Verifying 404-page hierarchy + html_handling (docs-404-worker)...")

    r = await bfGet(workerPath("docs-404-worker", "/nope"))
    assert.equal(r.status, 404, r.body)
    assert.ok(r.body.includes("ROOT-404"))

    r = await bfGet(workerPath("docs-404-worker", "/blog/nope"))
    assert.equal(r.status, 404, r.body)
    assert.ok(r.body.includes("BLOG-404"))

    r = await bfGet(workerPath("docs-404-worker", "/blog/deep/nested/nope"))
    assert.equal(r.status, 404, r.body)
    assert.ok(r.body.includes("BLOG-404"))

    r = await bfGet(workerPath("docs-404-worker", "/a/b/nope"))
    assert.equal(r.status, 404, r.body)
    assert.ok(r.body.includes("ROOT-404"))
    console.log("   PASS  404-page nearest ancestor lookup (/nope -> root 404, /blog/nope -> blog/404, /blog/deep/nested/nope -> blog/404, /a/b/nope -> root 404)")

    r = await bfGet(workerPath("docs-404-worker", "/api/ping"))
    assert.equal(r.status, 200, r.body)
    assert.equal(JSON.parse(r.body).worker, true)
    console.log("   PASS  run_worker_first /api/* still routes to Worker despite not_found_handling=404-page")

    r = await bfGet(workerPath("docs-404-worker", "/about"))
    assert.equal(r.status, 200, r.body)
    assert.ok(r.body.includes("ABOUT-HTML"))

    r = await bfGet(workerPath("docs-404-worker", "/about.html"))
    assert.equal(r.status, 307)
    assert.equal(r.headers.location, "/about")

    r = await bfGet(workerPath("docs-404-worker", "/docs"))
    assert.equal(r.status, 307)
    assert.equal(r.headers.location, "/docs/")

    r = await bfGet(workerPath("docs-404-worker", "/docs/"))
    assert.equal(r.status, 200, r.body)
    assert.ok(r.body.includes("DOCS-INDEX"))

    r = await bfGet(workerPath("docs-404-worker", "/docs/index.html"))
    assert.equal(r.status, 307)
    assert.equal(r.headers.location, "/docs/")
    console.log("   PASS  auto-trailing-slash html_handling checks (/about, /about.html, /docs, /docs/, /docs/index.html)")
    console.log("")

    // -----------------------------------------------------------------------
    // 7. force / drop / none html_handling modes
    // -----------------------------------------------------------------------
    console.log("7. Verifying force-trailing-slash / drop-trailing-slash / none html_handling...")

    // force-trailing-slash
    r = await bfGet(workerPath("html-force-worker", "/about.html"))
    assert.equal(r.status, 307)
    assert.equal(r.headers.location, "/about/")

    r = await bfGet(workerPath("html-force-worker", "/about"))
    assert.equal(r.status, 307)
    assert.equal(r.headers.location, "/about/")

    r = await bfGet(workerPath("html-force-worker", "/about/"))
    assert.equal(r.status, 200, r.body)
    assert.ok(r.body.includes("FORCE-ABOUT"))

    r = await bfGet(workerPath("html-force-worker", "/docs"))
    assert.equal(r.status, 307)
    assert.equal(r.headers.location, "/docs/")

    r = await bfGet(workerPath("html-force-worker", "/docs/"))
    assert.equal(r.status, 200, r.body)
    assert.ok(r.body.includes("FORCE-DOCS"))

    r = await bfGet(workerPath("html-force-worker", "/docs/index.html"))
    assert.equal(r.status, 307)
    assert.equal(r.headers.location, "/docs/")
    console.log("   PASS  force-trailing-slash (/about -> 307 /about/, /about.html -> 307 /about/, /docs -> 307 /docs/)")

    // drop-trailing-slash
    r = await bfGet(workerPath("html-drop-worker", "/"))
    assert.equal(r.status, 200, r.body)
    assert.ok(r.body.includes("DROP-INDEX"))

    r = await bfGet(workerPath("html-drop-worker", "/index.html"))
    assert.equal(r.status, 307)
    assert.equal(r.headers.location, "/")

    r = await bfGet(workerPath("html-drop-worker", "/about/"))
    assert.equal(r.status, 307)
    assert.equal(r.headers.location, "/about")

    r = await bfGet(workerPath("html-drop-worker", "/about"))
    assert.equal(r.status, 200, r.body)
    assert.ok(r.body.includes("DROP-ABOUT"))

    r = await bfGet(workerPath("html-drop-worker", "/docs.html"))
    assert.equal(r.status, 307)
    assert.equal(r.headers.location, "/docs")

    r = await bfGet(workerPath("html-drop-worker", "/docs"))
    assert.equal(r.status, 200, r.body)
    assert.ok(r.body.includes("DROP-DOCS"))
    console.log("   PASS  drop-trailing-slash (/about/ -> 307 /about, /index.html -> 307 /, /docs.html -> 307 /docs)")

    // none
    r = await bfGet(workerPath("html-none-worker", "/about.html"))
    assert.equal(r.status, 200, r.body)
    assert.ok(r.body.includes("NONE-ABOUT"))

    r = await bfGet(workerPath("html-none-worker", "/about"))
    assert.equal(r.status, 200, r.body)
    assert.equal(JSON.parse(r.body).worker, true)

    r = await bfGet(workerPath("html-none-worker", "/index.html"))
    assert.equal(r.status, 200, r.body)
    assert.ok(r.body.includes("NONE-INDEX"))

    r = await bfGet(workerPath("html-none-worker", "/"))
    assert.equal(r.status, 200, r.body)
    assert.equal(JSON.parse(r.body).worker, true)
    console.log("   PASS  none html_handling (exact paths only, no redirects / .html magic)")
    console.log("")

    // -----------------------------------------------------------------------
    // 8. Head-to-head benchmark vs workerd
    // -----------------------------------------------------------------------
    if (RUN_BENCH) {
      console.log("8. Head-to-head benchmark: Beamflare (OTP 29) vs workerd (C++/V8)...")
      const wdAuth = spawn(
        WRANGLER_BIN,
        ["dev", "--local", "--port", String(WD_AUTH_PORT), "--inspector-port", "0"],
        {
          cwd: authDir,
          env: { ...process.env, WRANGLER_SEND_METRICS: "false" },
          stdio: ["ignore", "pipe", "pipe"],
          detached: true
        }
      )
      procs.push(wdAuth)
      await waitForHttp(WD_AUTH_PORT, "/direct-wd-probe")
      const wdCaller = spawn(
        WRANGLER_BIN,
        ["dev", "--local", "--port", String(WD_CALLER_PORT), "--inspector-port", "0"],
        {
          cwd: callerDir,
          env: { ...process.env, WRANGLER_SEND_METRICS: "false" },
          stdio: ["ignore", "pipe", "pipe"],
          detached: true
        }
      )
      procs.push(wdCaller)
      await waitForHttp(WD_CALLER_PORT, "/app.js")

      // Sanity checks that workerd parses same fixtures & RPC binding connected
      const wr = await reqHttp(WD_CALLER_PORT, "/api/rpc/add?a=2&b=3")
      assert.equal(wr.status, 200, `workerd /rpc/add failed: ${wr.body}`)
      assert.equal(JSON.parse(wr.body).sum, 5)
      const ws = await reqHttp(WD_CALLER_PORT, "/api/static.json")
      assert.equal(ws.status, 200)
      assert.deepEqual(JSON.parse(ws.body), { static: true })
      const ww = await reqHttp(WD_CALLER_PORT, "/api/shadowed.txt")
      assert.equal(JSON.parse(ww.body).worker, true)
      const wspa = await reqHttp(WD_CALLER_PORT, "/dashboard/users/42", { headers: { Accept: "text/html" } })
      assert.equal(wspa.status, 200)
      assert.ok(wspa.body.includes("SPA-INDEX"))

      // Sanity check beamflare direct paths (caller is active worker)
      const brpc = await bfGet("/api/rpc/add?a=2&b=3")
      assert.equal(brpc.status, 200, brpc.body)
      assert.equal(JSON.parse(brpc.body).sum, 5)
      const bs = await bfGet("/api/static.json")
      assert.deepEqual(JSON.parse(bs.body), { static: true })
      const bw = await bfGet("/api/shadowed.txt")
      assert.equal(JSON.parse(bw.body).worker, true)
      const bspa = await bfGet("/dashboard/users/42", { headers: { Accept: "text/html" } })
      assert.ok(bspa.body.includes("SPA-INDEX"))

      const show = (label, bf, wd) => {
        const ratio = (bf.rps / wd.rps).toFixed(2) + "x"
        console.log(`\n  [${label}]`)
        console.log(
          `    beamflare : ${bf.ok}/${bf.total} OK | ${bf.rps.toFixed(1).padStart(8)} req/s | p50=${bf.p50.toFixed(2)}ms  p95=${bf.p95.toFixed(2)}ms`
        )
        console.log(
          `    workerd   : ${wd.ok}/${wd.total} OK | ${wd.rps.toFixed(1).padStart(8)} req/s | p50=${wd.p50.toFixed(2)}ms  p95=${wd.p95.toFixed(2)}ms  --> ${ratio} (${bf.rps >= wd.rps ? "WIN" : "GAP"})`
        )
      }

      const bfRpc = await benchHttp(BF_PORT, 1000, 20, () => ({ path: "/api/rpc/add?a=2&b=3" }))
      const wdRpc = await benchHttp(WD_CALLER_PORT, 1000, 20, () => ({ path: "/api/rpc/add?a=2&b=3" }))
      show("Benchmark 1: Worker-to-Worker WorkerEntrypoint RPC (default class .add(), c=20, 1,000 reqs)", bfRpc, wdRpc)
      assert.equal(bfRpc.ok, bfRpc.total)
      assert.equal(wdRpc.ok, wdRpc.total)

      const bfAsset = await benchHttp(BF_PORT, 1000, 20, () => ({ path: "/app.js" }))
      const wdAsset = await benchHttp(WD_CALLER_PORT, 1000, 20, () => ({ path: "/app.js" }))
      show("Benchmark 2: Static asset serving (/app.js, c=20, 1,000 reqs)", bfAsset, wdAsset)
      assert.equal(bfAsset.ok, bfAsset.total)
      assert.equal(wdAsset.ok, wdAsset.total)

      const bfSpa = await benchHttp(BF_PORT, 1000, 20, () => ({
        path: "/dashboard/users/42",
        headers: { Accept: "text/html" }
      }))
      const wdSpa = await benchHttp(WD_CALLER_PORT, 1000, 20, () => ({
        path: "/dashboard/users/42",
        headers: { Accept: "text/html" }
      }))
      show("Benchmark 3: SPA fallback serving (/dashboard/users/42 -> index.html, c=20, 1,000 reqs)", bfSpa, wdSpa)
      assert.equal(bfSpa.ok, bfSpa.total)
      assert.equal(wdSpa.ok, wdSpa.total)
      console.log("")
    }

    console.log("======================================================================")
    console.log("  ALL WORKERENTRYPOINT RPC + STATIC ASSETS PARITY CHECKS PASSED!")
    console.log("======================================================================\n")
  } finally {
    cleanup()
  }
}

main().catch((err) => {
  console.error("\nWORKERENTRYPOINT RPC + STATIC ASSETS E2E FAILED:", err)
  process.exit(1)
})