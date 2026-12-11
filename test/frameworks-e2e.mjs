import assert from "node:assert/strict"
import { spawn, spawnSync } from "node:child_process"
import crypto from "node:crypto"
import fs from "node:fs"
import http from "node:http"
import os from "node:os"
import path from "node:path"
import { createRequire } from "node:module"

const TSBEAM_RUNTIME_DIR =
  process.env.SUNBEAM_RUNTIME_DIR || process.env.TSBEAM_RUNTIME_DIR || path.resolve(process.cwd(), "../tsbeam/runtime")
const PORTS = [18891, 18892]
const PREFIX = `bffw_${crypto.randomBytes(3).toString("hex")}_`
const COOKIE = "beamflare_fw_cookie"
const API_TOKEN = "beamflare-fw-token"
const ACCOUNT_ID = "00000000000000000000000000000000"

const FIXTURE_VERSION = "v2-deep"
const CACHE_ROOT = path.join(os.tmpdir(), `beamflare-frameworks-cache-${FIXTURE_VERSION}`)
const TANSTART_DIR = path.join(CACHE_ROOT, "tanstart-app")
const NEXTJS_DIR = path.join(CACHE_ROOT, "nextjs-app")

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

function runOrThrow(cmd, args, cwd, extraEnv = {}) {
  const res = spawnSync(cmd, args, {
    cwd,
    env: { ...process.env, ...extraEnv },
    encoding: "utf8",
    timeout: 180000
  })
  if (res.status !== 0) {
    console.error(`COMMAND FAILED: ${cmd} ${args.join(" ")} (in ${cwd})`)
    if (res.stdout) console.error("STDOUT:\n", res.stdout.slice(-2500))
    if (res.stderr) console.error("STDERR:\n", res.stderr.slice(-2500))
    throw new Error(`${cmd} exited with ${res.status}`)
  }
  return res.stdout
}

function httpGetRaw(urlStr, hostHeader) {
  return new Promise((resolve, reject) => {
    const u = new URL(urlStr)
    const t0 = Date.now()
    const chunks = []
    const req = http.request(
      {
        hostname: u.hostname,
        port: u.port,
        path: u.pathname + u.search,
        method: "GET",
        headers: hostHeader ? { Host: hostHeader } : {}
      },
      (res) => {
        res.on("data", (buf) => {
          chunks.push({ elapsed: Date.now() - t0, text: buf.toString("utf8") })
        })
        res.on("end", () => {
          resolve({
            status: res.statusCode,
            headers: res.headers,
            chunks,
            totalMs: Date.now() - t0,
            body: chunks.map((c) => c.text).join("")
          })
        })
      }
    )
    req.on("error", reject)
    req.end()
  })
}

async function loadPlaywrightChromium() {
  const candidates = [
    "/Users/sam/Desktop/inference/src/monorepo/inference/node_modules/.bun/node_modules/playwright-core/index.js",
    "/Users/sam/Desktop/inference/src/monorepo/inference/node_modules/.bun/node_modules/playwright/index.js"
  ]
  const req = createRequire(import.meta.url)
  let chromium = null
  for (const p of candidates) {
    if (fs.existsSync(p)) {
      const pw = req(p)
      if (pw?.chromium) {
        chromium = pw.chromium
        break
      }
    }
  }
  if (!chromium) {
    try {
      const pw = req("playwright-core")
      if (pw?.chromium) chromium = pw.chromium
    } catch {}
  }
  if (!chromium) return null

  // Find installed Chromium / Chrome binary on this machine
  const cacheDir = path.join(os.homedir(), "Library/Caches/ms-playwright")
  let executablePath
  if (fs.existsSync(cacheDir)) {
    const shells = fs.readdirSync(cacheDir).filter((d) => d.startsWith("chromium_headless_shell-")).sort().reverse()
    for (const s of shells) {
      for (const sub of ["chrome-headless-shell-mac-arm64/chrome-headless-shell", "chrome-headless-shell-mac-x64/chrome-headless-shell"]) {
        const full = path.join(cacheDir, s, sub)
        if (fs.existsSync(full)) { executablePath = full; break }
      }
      if (executablePath) break
    }
  }
  if (!executablePath && fs.existsSync("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome")) {
    executablePath = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
  }
  return { chromium, executablePath }
}

function ensureTanStackStartBuilt() {
  if (fs.existsSync(path.join(TANSTART_DIR, "dist/server/index.js"))) {
    return
  }
  fs.rmSync(TANSTART_DIR, { recursive: true, force: true })
  fs.mkdirSync(path.join(TANSTART_DIR, "src/routes"), { recursive: true })
  fs.mkdirSync(path.join(TANSTART_DIR, "public"), { recursive: true })

  fs.writeFileSync(
    path.join(TANSTART_DIR, "package.json"),
    JSON.stringify({
      name: "tanstart-beamflare-test",
      private: true,
      type: "module",
      scripts: { build: "vite build" },
      dependencies: {
        "@cloudflare/vite-plugin": "1.42.2",
        "@tanstack/react-router": "1.170.41",
        "@tanstack/react-start": "1.168.60",
        "@vitejs/plugin-react": "6.0.3",
        react: "19.2.7",
        "react-dom": "19.2.7",
        vite: "8.1.6",
        wrangler: "4.104.0"
      }
    })
  )
  fs.writeFileSync(
    path.join(TANSTART_DIR, "wrangler.jsonc"),
    JSON.stringify({
      name: "tanstart-beamflare-test",
      main: "@tanstack/react-start/server-entry",
      compatibility_date: "2026-05-26",
      compatibility_flags: ["nodejs_compat"]
    })
  )
  fs.writeFileSync(
    path.join(TANSTART_DIR, "vite.config.ts"),
    `import { cloudflare } from "@cloudflare/vite-plugin";
import { tanstackStart } from "@tanstack/react-start/plugin/vite";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";
export default defineConfig({
  plugins: [cloudflare({ viteEnvironment: { name: "ssr" } }), tanstackStart(), react()]
});`
  )
  fs.writeFileSync(
    path.join(TANSTART_DIR, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: {
        target: "ES2022",
        module: "ESNext",
        moduleResolution: "Bundler",
        jsx: "react-jsx",
        strict: true,
        skipLibCheck: true
      }
    })
  )
  fs.writeFileSync(path.join(TANSTART_DIR, "public/static-check.txt"), "hello-from-tanstart-static-asset\n")
  fs.writeFileSync(
    path.join(TANSTART_DIR, "src/router.tsx"),
    `import { createRouter } from "@tanstack/react-router";
import { routeTree } from "./routeTree.gen";
export function getRouter() { return createRouter({ routeTree, scrollRestoration: true }); }`
  )
  fs.writeFileSync(
    path.join(TANSTART_DIR, "src/routes/__root.tsx"),
    `import { HeadContent, Outlet, Scripts, createRootRoute } from "@tanstack/react-router";
export const Route = createRootRoute({
  head: () => ({ meta: [{ charSet: "utf-8" }, { title: "TanStack Start on Beamflare" }] }),
  component: () => (<html lang="en"><head><HeadContent /></head><body><div id="root"><Outlet /></div><Scripts /></body></html>)
});`
  )
  fs.writeFileSync(
    path.join(TANSTART_DIR, "src/routes/index.tsx"),
    `import { useState, Suspense } from "react";
import { Await, Link, createFileRoute } from "@tanstack/react-router";
import { createServerFn } from "@tanstack/react-start";

const getServerGreeting = createServerFn({ method: "GET" }).handler(async () => ({
  greeting: "Hello from TanStack Start ServerFn on BEAM!"
}));

const echoServerFn = createServerFn({ method: "POST" })
  .inputValidator((d: { text: string }) => d)
  .handler(async ({ data }) => ({
    echoed: "SERVERFN:" + data.text.toUpperCase()
  }));

export const Route = createFileRoute("/")({
  loader: async () => {
    const initial = await getServerGreeting();
    const slowData = new Promise<string>((r) =>
      setTimeout(() => r("Deferred TanStack Streamed Value!"), 140)
    );
    return { initial, slowData };
  },
  component: HomePage
});

function HomePage() {
  const { initial, slowData } = Route.useLoaderData();
  const [rpcResult, setRpcResult] = useState("idle");

  async function runPostFn() {
    const res = await echoServerFn({ data: { text: "beam-rpc" } });
    setRpcResult(res.echoed);
  }

  return (
    <main>
      <h1>TanStack Start SSR</h1>
      <p data-testid="greeting">{initial.greeting}</p>
      <Suspense fallback={<p data-testid="slow-fallback">Loading deferred...</p>}>
        <Await promise={slowData}>
          {(val) => <p data-testid="slow-resolved">{val}</p>}
        </Await>
      </Suspense>
      <button data-testid="post-fn-btn" onClick={runPostFn}>Run POST ServerFn</button>
      <p data-testid="post-fn-result">{rpcResult}</p>
      <Link data-testid="nav-item-link" to="/items/$id" params={{ id: "nav99" }}>Go to nav99</Link>
    </main>
  );
}`
  )
  fs.writeFileSync(
    path.join(TANSTART_DIR, "src/routes/items.$id.tsx"),
    `import { createFileRoute } from "@tanstack/react-router";
export const Route = createFileRoute("/items/$id")({
  loader: ({ params }) => ({ itemId: params.id, upper: params.id.toUpperCase() }),
  component: () => {
    const data = Route.useLoaderData();
    return (<main><h1 data-testid="item-heading">Item: {data.itemId}</h1><p data-testid="item-upper">Upper: {data.upper}</p></main>);
  }
});`
  )
  fs.writeFileSync(
    path.join(TANSTART_DIR, "src/routes/api.cookies.ts"),
    `import { createFileRoute } from "@tanstack/react-router";
export const Route = createFileRoute("/api/cookies")({
  server: {
    handlers: {
      GET: async () => {
        const headers = new Headers({ "content-type": "application/json" });
        headers.append("set-cookie", "ts_sid=abc123; Path=/; HttpOnly; Expires=Thu, 10 Dec 2026 00:00:00 GMT");
        headers.append("set-cookie", "ts_theme=dark; Path=/");
        return new Response(JSON.stringify({ ok: true }), { status: 200, headers });
      }
    }
  }
});`
  )

  console.log("   Building TanStack Start v2 fixture (SSR + Deferred Await + POST ServerFn + Multi-Cookie)...")
  const pkgMgr = spawnSync("which", ["bun"]).status === 0 ? "bun" : "npm"
  runOrThrow(pkgMgr, ["install"], TANSTART_DIR)
  runOrThrow(pkgMgr, ["run", "build"], TANSTART_DIR)
}

function ensureNextJsBuilt() {
  if (fs.existsSync(path.join(NEXTJS_DIR, ".open-next/worker.js"))) {
    return
  }
  fs.rmSync(NEXTJS_DIR, { recursive: true, force: true })
  fs.mkdirSync(path.join(NEXTJS_DIR, "src/app/posts/[id]"), { recursive: true })
  fs.mkdirSync(path.join(NEXTJS_DIR, "src/app/cached"), { recursive: true })
  fs.mkdirSync(path.join(NEXTJS_DIR, "src/app/api/hello"), { recursive: true })
  fs.mkdirSync(path.join(NEXTJS_DIR, "src/app/api/cookies"), { recursive: true })
  fs.mkdirSync(path.join(NEXTJS_DIR, "src/app/api/revalidate"), { recursive: true })
  fs.mkdirSync(path.join(NEXTJS_DIR, "public"), { recursive: true })

  fs.writeFileSync(
    path.join(NEXTJS_DIR, "package.json"),
    JSON.stringify({
      name: "nextjs-beamflare-test",
      private: true,
      scripts: { build: "next build" },
      dependencies: {
        "@opennextjs/cloudflare": "^1.20.0",
        next: "^15.5.0",
        react: "^19.1.0",
        "react-dom": "^19.1.0",
        wrangler: "^4.173.0"
      },
      devDependencies: {
        "@types/node": "^22.0.0",
        "@types/react": "^19.0.0",
        typescript: "^5.8.0"
      }
    })
  )
  fs.writeFileSync(path.join(NEXTJS_DIR, "next.config.ts"), `export default {};\n`)
  // Wire REAL OpenNext Cloudflare ISR overrides: QuePaxa KV incremental cache + DOQueueHandler + DOShardedTagCache!
  fs.writeFileSync(
    path.join(NEXTJS_DIR, "open-next.config.ts"),
    `import { defineCloudflareConfig } from "@opennextjs/cloudflare";
import kvIncrementalCache from "@opennextjs/cloudflare/overrides/incremental-cache/kv-incremental-cache";
import doQueue from "@opennextjs/cloudflare/overrides/queue/do-queue";
import doShardedTagCache from "@opennextjs/cloudflare/overrides/tag-cache/do-sharded-tag-cache";

export default defineCloudflareConfig({
  incrementalCache: kvIncrementalCache,
  queue: doQueue,
  tagCache: doShardedTagCache({ baseShardSize: 4 })
});`
  )
  fs.writeFileSync(
    path.join(NEXTJS_DIR, "wrangler.jsonc"),
    JSON.stringify({
      name: "nextjs-beamflare-test",
      main: ".open-next/worker.js",
      compatibility_date: "2026-05-26",
      compatibility_flags: ["nodejs_compat"],
      assets: { directory: ".open-next/assets", binding: "ASSETS" },
      kv_namespaces: [{ binding: "NEXT_INC_CACHE_KV", id: "nextjs-inc-cache-kv" }],
      durable_objects: {
        bindings: [
          { name: "NEXT_CACHE_DO_QUEUE", class_name: "DOQueueHandler" },
          { name: "NEXT_TAG_CACHE_DO_SHARDED", class_name: "DOShardedTagCache" }
        ]
      },
      migrations: [
        { tag: "v1", new_sqlite_classes: ["DOQueueHandler", "DOShardedTagCache"] }
      ]
    })
  )
  fs.writeFileSync(
    path.join(NEXTJS_DIR, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: {
        target: "ES2022",
        lib: ["dom", "dom.iterable", "esnext"],
        allowJs: true,
        skipLibCheck: true,
        strict: false,
        noEmit: true,
        esModuleInterop: true,
        module: "esnext",
        moduleResolution: "bundler",
        resolveJsonModule: true,
        isolatedModules: true,
        jsx: "preserve",
        incremental: true,
        plugins: [{ name: "next" }]
      },
      include: ["next-env.d.ts", "**/*.ts", "**/*.tsx", ".next/types/**/*.ts"],
      exclude: ["node_modules"]
    })
  )
  fs.writeFileSync(path.join(NEXTJS_DIR, "public/hello-next.txt"), "hello-from-nextjs-public-asset\n")

  // 1. Real Next.js Middleware (redirect + rewrite + custom header)
  fs.writeFileSync(
    path.join(NEXTJS_DIR, "src/middleware.ts"),
    `import { NextResponse, type NextRequest } from "next/server";

export function middleware(request: NextRequest) {
  const { pathname } = request.nextUrl;
  if (pathname === "/old-route") {
    return NextResponse.redirect(new URL("/posts/redirected", request.url));
  }
  if (pathname === "/rewritten") {
    const res = NextResponse.rewrite(new URL("/posts/via-rewrite", request.url));
    res.headers.set("x-middleware-ran", "beamflare");
    return res;
  }
  const res = NextResponse.next();
  res.headers.set("x-middleware-ran", "beamflare");
  return res;
}

export const config = {
  matcher: ["/", "/old-route", "/rewritten", "/posts/:path*", "/api/:path*", "/cached"]
};`
  )

  // 2. Real `"use server"` Server Action
  fs.writeFileSync(
    path.join(NEXTJS_DIR, "src/app/actions.ts"),
    `"use server";

export async function echoServerAction(input: string): Promise<string> {
  return "SERVER_ACTION:" + String(input || "").toUpperCase();
}`
  )

  // 3. Interactive Client Component calling Server Action + Next.js <Link>
  fs.writeFileSync(
    path.join(NEXTJS_DIR, "src/app/action-client.tsx"),
    `"use client";
import { useState } from "react";
import Link from "next/link";
import { echoServerAction } from "./actions";

export function ActionWidget() {
  const [val, setVal] = useState("hello-action");
  const [out, setOut] = useState("idle");

  async function onSubmit(e: React.FormEvent) {
    e.preventDefault();
    const res = await echoServerAction(val);
    setOut(res);
  }

  return (
    <section>
      <form onSubmit={onSubmit}>
        <input data-testid="action-input" value={val} onChange={(e) => setVal(e.target.value)} />
        <button data-testid="action-submit" type="submit">Run Server Action</button>
      </form>
      <p data-testid="action-result">{out}</p>
      <Link data-testid="next-post-link" href="/posts/client42">Go to client42</Link>
    </section>
  );
}`
  )

  fs.writeFileSync(
    path.join(NEXTJS_DIR, "src/app/layout.tsx"),
    `export const metadata = { title: "Next.js on Beamflare" };
export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (<html lang="en"><body>{children}</body></html>);
}`
  )

  // 4. Slow 150ms Streaming <Suspense> RSC + Client Action Widget
  fs.writeFileSync(
    path.join(NEXTJS_DIR, "src/app/page.tsx"),
    `import { Suspense } from "react";
import { ActionWidget } from "./action-client";

export const dynamic = "force-dynamic";

async function SlowAsyncBanner() {
  await new Promise((r) => setTimeout(r, 150));
  return <p data-testid="rsc-async">Streamed RSC on Erlang/OTP 29 BEAM!</p>;
}

export default function HomePage() {
  return (
    <main>
      <h1>Next.js App Router on Beamflare</h1>
      <Suspense fallback={<p data-testid="rsc-fallback">Loading async RSC...</p>}>
        <SlowAsyncBanner />
      </Suspense>
      <ActionWidget />
    </main>
  );
}`
  )

  fs.writeFileSync(
    path.join(NEXTJS_DIR, "src/app/posts/[id]/page.tsx"),
    `export const dynamic = "force-dynamic";
export default async function PostPage({ params }: { params: Promise<{ id: string }> }) {
  const { id } = await params;
  return (<article><h1 data-testid="post-heading">Post ID: {id}</h1><p data-testid="post-upper">Upper: {id.toUpperCase()}</p></article>);
}`
  )

  // 5. Tagged ISR cached page backed by OpenNext QuePaxa KV + DOShardedTagCache!
  fs.writeFileSync(
    path.join(NEXTJS_DIR, "src/app/cached/page.tsx"),
    `import { unstable_cache } from "next/cache";

export const dynamic = "force-dynamic";

const getTaggedToken = unstable_cache(
  async () => {
    return { token: "tok-" + crypto.randomUUID(), ts: Date.now() };
  },
  ["beamflare-tagged-token"],
  { tags: ["beam-tag"], revalidate: 300 }
);

export default async function CachedPage() {
  const data = await getTaggedToken();
  return <main><p data-testid="cached-token">{data.token}</p></main>;
}`
  )

  fs.writeFileSync(
    path.join(NEXTJS_DIR, "src/app/api/revalidate/route.ts"),
    `import { revalidateTag } from "next/cache";
import { NextResponse } from "next/server";

export async function POST() {
  revalidateTag("beam-tag");
  return NextResponse.json({ revalidated: true, tag: "beam-tag" });
}`
  )

  // 6. Multi-Set-Cookie Route Handler
  fs.writeFileSync(
    path.join(NEXTJS_DIR, "src/app/api/cookies/route.ts"),
    `import { NextResponse } from "next/server";

export async function GET() {
  const res = NextResponse.json({ ok: true });
  res.cookies.set("next_sid", "sess_beam_1", {
    path: "/",
    httpOnly: true,
    expires: new Date("2026-12-31T00:00:00.000Z")
  });
  res.cookies.set("next_theme", "dark", { path: "/" });
  return res;
}`
  )

  fs.writeFileSync(
    path.join(NEXTJS_DIR, "src/app/api/hello/route.ts"),
    `import { NextResponse } from "next/server";
export async function GET(request: Request) {
  const name = new URL(request.url).searchParams.get("name") || "world";
  return NextResponse.json({ ok: true, framework: "nextjs", message: \`Hello \${name} from Next.js Route Handler on BEAM!\` });
}
export async function POST(request: Request) {
  const body = await request.json();
  return NextResponse.json({ echoed: body, status: "created" }, { status: 201 });
}`
  )

  console.log("   Building Next.js 15 v2 fixture (Middleware + Cookies + Server Action + Slow Suspense + ISR DOs)...")
  const pkgMgr = spawnSync("which", ["bun"]).status === 0 ? "bun" : "npm"
  runOrThrow(pkgMgr, ["install"], NEXTJS_DIR)
  runOrThrow(path.join(NEXTJS_DIR, "node_modules/.bin/opennextjs-cloudflare"), ["build"], NEXTJS_DIR)
}

async function main() {
  const rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-fw-"))
  const procs = []
  let browser = null

  const cleanup = async () => {
    if (browser) {
      try { await browser.close() } catch {}
    }
    for (const p of procs) {
      try { process.kill(-p.pid, "SIGKILL") } catch {}
      try { p.kill("SIGKILL") } catch {}
    }
    try { fs.rmSync(rootDir, { recursive: true, force: true }) } catch {}
  }

  process.on("SIGINT", () => { void cleanup().then(() => process.exit(130)) })

  try {
    console.log("\n======================================================================")
    console.log("  Beamflare Full-Stack Frameworks Deep E2E: TanStack Start + Next.js 15")
    console.log("  (Middleware, Multi-Set-Cookie, Slow Suspense, Server Actions/Fns,")
    console.log("   OpenNext ISR Durable Objects & Real Chromium Hydration)")
    console.log("======================================================================\n")

    ensureTanStackStartBuilt()
    ensureNextJsBuilt()

    // 1. Boot 2-node QuePaxa cluster
    console.log("1. Booting 2-node QuePaxa beamflare cluster...")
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
    }
    await Promise.all(PORTS.map((p) => waitForStatus(p, (s) => s.liveNodes.length === 2)))
    console.log("   PASS  2-node cluster ready\n")

    // =======================================================================
    // PART A: TANSTACK START DEEP VERIFICATION
    // =======================================================================
    console.log("2. Deploying REAL TanStack Start app via official `wrangler deploy`...")
    runOrThrow(path.join(TANSTART_DIR, "node_modules/.bin/wrangler"), ["deploy"], TANSTART_DIR, {
      CLOUDFLARE_API_BASE_URL: `http://127.0.0.1:${PORTS[0]}/client/v4`,
      CLOUDFLARE_ACCOUNT_ID: ACCOUNT_ID,
      CLOUDFLARE_API_TOKEN: API_TOKEN,
      WRANGLER_SEND_METRICS: "false"
    })

    // 2a. Multi-Set-Cookie verification (raw HTTP headers MUST have 2 separate Set-Cookie lines!)
    const tsCookies = await httpGetRaw(`http://127.0.0.1:${PORTS[0]}/api/cookies`)
    assert.equal(tsCookies.status, 200)
    const tsSc = tsCookies.headers["set-cookie"] || []
    assert.equal(tsSc.length, 2, `Expected 2 separate Set-Cookie headers, got ${JSON.stringify(tsSc)}`)
    assert.ok(tsSc[0].includes("ts_sid=abc123") && tsSc[0].includes("Expires=Thu, 10 Dec 2026"))
    assert.ok(tsSc[1].includes("ts_theme=dark"))
    console.log("   PASS  TanStack Start multi-Set-Cookie emitted 2 separate Set-Cookie headers cleanly!")

    // 2b. Slow Streaming Deferred <Await> SSR verification
    const tsStream = await httpGetRaw(`http://127.0.0.1:${PORTS[0]}/`)
    assert.equal(tsStream.status, 200)
    assert.ok(tsStream.body.includes("TanStack Start SSR"))
    assert.ok(tsStream.body.includes("Hello from TanStack Start ServerFn on BEAM!"))
    assert.ok(tsStream.body.includes("Deferred TanStack Streamed Value!"))
    assert.ok(
      tsStream.chunks.length >= 2 && tsStream.chunks[0].elapsed < tsStream.totalMs - 60,
      `Expected progressive SSR chunks (first=${tsStream.chunks[0]?.elapsed}ms, total=${tsStream.totalMs}ms, chunks=${tsStream.chunks.length})`
    )
    console.log(
      `   PASS  TanStack Start progressive <Suspense>/<Await> streaming: ${tsStream.chunks.length} chunks (first at ${tsStream.chunks[0].elapsed}ms, resolved at ${tsStream.totalMs}ms)`
    )

    // 2c. Cross-node dynamic route & static client assets on Node 2
    const tsItem = await fetch(`http://127.0.0.1:${PORTS[1]}/items/beam42`)
    assert.equal(tsItem.status, 200)
    assert.ok((await tsItem.text()).includes("BEAM42"))
    const tsStatic = await fetch(`http://127.0.0.1:${PORTS[1]}/static-check.txt`)
    assert.equal((await tsStatic.text()).trim(), "hello-from-tanstart-static-asset")
    console.log("   PASS  TanStack Start dynamic route + static assets served on Node 2!")

    // 2d. Real Chromium Browser Hydration + Client POST ServerFn + Client <Link> Navigation!
    const pwInfo = await loadPlaywrightChromium()
    if (pwInfo) {
      browser = await pwInfo.chromium.launch({
        headless: true,
        ...(pwInfo.executablePath ? { executablePath: pwInfo.executablePath } : {})
      })
      const page = await browser.newPage()
      const consoleErrors = []
      const pageErrors = []
      page.on("console", (msg) => {
        if (msg.type() === "error") consoleErrors.push(msg.text())
      })
      page.on("pageerror", (err) => pageErrors.push(String(err)))

      await page.goto(`http://127.0.0.1:${PORTS[0]}/`, { waitUntil: "load" })
      await page.waitForSelector('[data-testid="slow-resolved"]', { timeout: 10000 })
      assert.equal(await page.textContent('[data-testid="greeting"]'), "Hello from TanStack Start ServerFn on BEAM!")
      assert.equal(await page.textContent('[data-testid="slow-resolved"]'), "Deferred TanStack Streamed Value!")

      // Invoke POST createServerFn from hydrated browser!
      await page.click('[data-testid="post-fn-btn"]')
      await page.waitForFunction(
        () => document.querySelector('[data-testid="post-fn-result"]')?.textContent === "SERVERFN:BEAM-RPC",
        { timeout: 10000 }
      )

      // Client-side SPA <Link> navigation!
      await page.click('[data-testid="nav-item-link"]')
      await page.waitForFunction(
        () => document.querySelector('[data-testid="item-upper"]')?.textContent === "Upper: NAV99",
        { timeout: 10000 }
      )
      assert.equal(pageErrors.length, 0, `TanStack Start page errors: ${pageErrors.join("; ")}`)
      assert.equal(consoleErrors.length, 0, `TanStack Start console/hydration errors: ${consoleErrors.join("; ")}`)
      await page.close()
      console.log("   PASS  TanStack Start Playwright Chromium: 0 hydration errors + POST createServerFn + SPA <Link> navigation!")
    }

    // =======================================================================
    // PART B: NEXT.JS 15 APP ROUTER DEEP VERIFICATION
    // =======================================================================
    console.log("\n3. Deploying REAL Next.js 15 App Router (Middleware + ISR DOs + Server Actions)...")
    runOrThrow(path.join(NEXTJS_DIR, "node_modules/.bin/wrangler"), ["deploy"], NEXTJS_DIR, {
      CLOUDFLARE_API_BASE_URL: `http://127.0.0.1:${PORTS[0]}/client/v4`,
      CLOUDFLARE_ACCOUNT_ID: ACCOUNT_ID,
      CLOUDFLARE_API_TOKEN: API_TOKEN,
      WRANGLER_SEND_METRICS: "false"
    })

    // 3a. Middleware redirect + rewrite + custom header!
    const redirRes = await fetch(`http://127.0.0.1:${PORTS[0]}/old-route`, { redirect: "manual" })
    assert.equal(redirRes.status, 307, `Expected 307 redirect from Next middleware, got ${redirRes.status}`)
    assert.ok((redirRes.headers.get("location") || "").endsWith("/posts/redirected"))

    const rewriteRes = await fetch(`http://127.0.0.1:${PORTS[1]}/rewritten`)
    assert.equal(rewriteRes.status, 200)
    assert.equal(rewriteRes.headers.get("x-middleware-ran"), "beamflare")
    const rewriteHtml = await rewriteRes.text()
    assert.ok(rewriteHtml.includes("VIA-REWRITE"), "Expected rewritten route content VIA-REWRITE")
    console.log("   PASS  Next.js Middleware verified (307 redirect, transparent rewrite on Node 2, x-middleware-ran header)!")

    // 3b. Multi-Set-Cookie Route Handler!
    const nxCookies = await httpGetRaw(`http://127.0.0.1:${PORTS[0]}/api/cookies`)
    assert.equal(nxCookies.status, 200)
    const nxSc = nxCookies.headers["set-cookie"] || []
    assert.equal(nxSc.length, 2, `Expected 2 separate Set-Cookie headers from NextResponse, got ${JSON.stringify(nxSc)}`)
    assert.ok(nxSc.some((c) => c.includes("next_sid=sess_beam_1") && c.includes("HttpOnly")))
    assert.ok(nxSc.some((c) => c.includes("next_theme=dark")))
    console.log("   PASS  Next.js multi-Set-Cookie emitted 2 separate Set-Cookie headers cleanly!")

    // 3c. Slow 150ms Streaming <Suspense> RSC timing check (warm request after cold route init)!
    const nxWarm = await fetch(`http://127.0.0.1:${PORTS[0]}/`)
    assert.equal(nxWarm.status, 200)
    await nxWarm.text()

    const nxStream = await httpGetRaw(`http://127.0.0.1:${PORTS[0]}/`)
    assert.equal(nxStream.status, 200)
    assert.equal(nxStream.headers["x-middleware-ran"], "beamflare")
    assert.ok(nxStream.body.includes("Next.js App Router on Beamflare"), "Missing Next.js shell HTML")
    assert.ok(nxStream.body.includes("Streamed RSC on Erlang/OTP 29 BEAM!"), "Missing slow streamed RSC chunk")
    assert.ok(
      nxStream.chunks.length >= 2 && nxStream.chunks[0].elapsed < nxStream.totalMs - 60,
      `Expected progressive Next.js Suspense chunks (first=${nxStream.chunks[0]?.elapsed}ms, total=${nxStream.totalMs}ms, chunks=${nxStream.chunks.length})`
    )
    console.log(
      `   PASS  Next.js 15 progressive <Suspense> RSC streaming: ${nxStream.chunks.length} chunks (shell at ${nxStream.chunks[0].elapsed}ms, async RSC at ${nxStream.totalMs}ms)`
    )

    // 3d. GET + POST Route Handlers + Static Assets on Node 2
    const nxGet = await (await fetch(`http://127.0.0.1:${PORTS[0]}/api/hello?name=sam`)).json()
    assert.equal(nxGet.ok, true)
    const nxPost = await fetch(`http://127.0.0.1:${PORTS[1]}/api/hello`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ ping: 123 })
    })
    assert.equal(nxPost.status, 201)
    assert.deepEqual(await nxPost.json(), { echoed: { ping: 123 }, status: "created" })
    assert.equal((await (await fetch(`http://127.0.0.1:${PORTS[1]}/hello-next.txt`)).text()).trim(), "hello-from-nextjs-public-asset")
    console.log("   PASS  Next.js GET/POST Route Handlers + static assets verified across 2 nodes!")

    // 3e. Next.js ISR + OpenNext Durable Objects (`DOQueueHandler` + `DOShardedTagCache` + QuePaxa KV + `revalidateTag`)!
    const extractTok = (html) => html.match(/tok-[0-9a-f-]+/)?.[0]
    const c1 = extractTok(await (await fetch(`http://127.0.0.1:${PORTS[0]}/cached`)).text())
    assert.ok(c1, "Expected initial cached token from /cached")
    const c2 = extractTok(await (await fetch(`http://127.0.0.1:${PORTS[1]}/cached`)).text())
    assert.equal(c2, c1, `Expected Node 2 to serve identical ISR cached token (${c1}), got ${c2}`)

    const revRes = await fetch(`http://127.0.0.1:${PORTS[0]}/api/revalidate`, { method: "POST" })
    assert.equal(revRes.status, 200)
    const c3 = extractTok(await (await fetch(`http://127.0.0.1:${PORTS[1]}/cached`)).text())
    assert.ok(c3 && c3 !== c1, `Expected new token after revalidateTag("beam-tag") via DOShardedTagCache (old=${c1}, new=${c3})`)
    console.log(`   PASS  Next.js ISR + OpenNext DOShardedTagCache + QuePaxa KV: cached across nodes (${c1.slice(0, 12)}) -> revalidateTag -> fresh (${c3.slice(0, 12)})!`)

    // 3f. Real Chromium Browser Hydration + `"use server"` Server Action + Next.js <Link> Navigation!
    if (browser) {
      const page = await browser.newPage()
      const consoleErrors = []
      const pageErrors = []
      page.on("console", (msg) => {
        if (msg.type() === "error") consoleErrors.push(msg.text())
      })
      page.on("pageerror", (err) => pageErrors.push(String(err)))

      await page.goto(`http://127.0.0.1:${PORTS[0]}/`, { waitUntil: "load" })
      await page.waitForSelector('[data-testid="rsc-async"]', { timeout: 10000 })
      assert.equal(await page.textContent('[data-testid="rsc-async"]'), "Streamed RSC on Erlang/OTP 29 BEAM!")

      // Submit real `"use server"` Server Action from Chromium!
      await page.fill('[data-testid="action-input"]', "beam-action")
      await page.click('[data-testid="action-submit"]')
      await page.waitForFunction(
        () => document.querySelector('[data-testid="action-result"]')?.textContent === "SERVER_ACTION:BEAM-ACTION",
        { timeout: 10000 }
      )

      // Client-side Next.js <Link> navigation!
      await page.click('[data-testid="next-post-link"]')
      await page.waitForFunction(
        () => document.querySelector('[data-testid="post-upper"]')?.textContent === "Upper: CLIENT42",
        { timeout: 10000 }
      )
      assert.equal(pageErrors.length, 0, `Next.js page errors: ${pageErrors.join("; ")}`)
      assert.equal(consoleErrors.length, 0, `Next.js console/hydration errors: ${consoleErrors.join("; ")}`)
      await page.close()
      console.log("   PASS  Next.js 15 Playwright Chromium: 0 hydration errors + \"use server\" Server Action + <Link> navigation!")
    } else {
      console.log("   INFO  Playwright not found locally; skipped headless Chromium checks")
    }

    console.log("\n======================================================================")
    console.log("  ALL DEEP FRAMEWORK COMPATIBILITY CHECKS PASSED (TANSTACK + NEXT.JS)!")
    console.log("======================================================================\n")
  } finally {
    await cleanup()
  }
}

main().catch((err) => {
  console.error("\nFRAMEWORKS DEEP E2E FAILED:", err)
  process.exit(1)
})
