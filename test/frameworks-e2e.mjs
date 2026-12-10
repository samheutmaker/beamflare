import assert from "node:assert/strict"
import { spawn, spawnSync } from "node:child_process"
import crypto from "node:crypto"
import fs from "node:fs"
import os from "node:os"
import path from "node:path"

const TSBEAM_RUNTIME_DIR =
  process.env.TSBEAM_RUNTIME_DIR || path.resolve(process.cwd(), "../tsbeam/runtime")
const PORTS = [18891, 18892]
const PREFIX = `bffw_${crypto.randomBytes(3).toString("hex")}_`
const COOKIE = "beamflare_fw_cookie"
const API_TOKEN = "beamflare-fw-token"
const ACCOUNT_ID = "00000000000000000000000000000000"

const CACHE_ROOT = path.join(os.tmpdir(), "beamflare-frameworks-cache")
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
    if (res.stdout) console.error("STDOUT:\n", res.stdout.slice(-2000))
    if (res.stderr) console.error("STDERR:\n", res.stderr.slice(-2000))
    throw new Error(`${cmd} exited with ${res.status}`)
  }
  return res.stdout
}

function ensureTanStackStartBuilt() {
  if (fs.existsSync(path.join(TANSTART_DIR, "dist/server/index.js"))) {
    return
  }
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
    `import { createFileRoute } from "@tanstack/react-router";
import { createServerFn } from "@tanstack/react-start";
const getServerGreeting = createServerFn({ method: "GET" }).handler(async () => ({
  greeting: "Hello from TanStack Start ServerFn on BEAM!"
}));
export const Route = createFileRoute("/")({
  loader: () => getServerGreeting(),
  component: () => {
    const data = Route.useLoaderData();
    return (<main><h1>TanStack Start SSR</h1><p>{data.greeting}</p></main>);
  }
});`
  )
  fs.writeFileSync(
    path.join(TANSTART_DIR, "src/routes/items.$id.tsx"),
    `import { createFileRoute } from "@tanstack/react-router";
export const Route = createFileRoute("/items/$id")({
  loader: ({ params }) => ({ itemId: params.id, upper: params.id.toUpperCase() }),
  component: () => {
    const data = Route.useLoaderData();
    return (<main><h1>Item: {data.itemId}</h1><p>Upper: {data.upper}</p></main>);
  }
});`
  )
  console.log("   Building TanStack Start fixture (first run only)...")
  const pkgMgr = spawnSync("which", ["bun"]).status === 0 ? "bun" : "npm"
  runOrThrow(pkgMgr, ["install"], TANSTART_DIR)
  runOrThrow(pkgMgr, ["run", "build"], TANSTART_DIR)
}

function ensureNextJsBuilt() {
  if (fs.existsSync(path.join(NEXTJS_DIR, ".open-next/worker.js"))) {
    return
  }
  fs.mkdirSync(path.join(NEXTJS_DIR, "src/app/posts/[id]"), { recursive: true })
  fs.mkdirSync(path.join(NEXTJS_DIR, "src/app/api/hello"), { recursive: true })
  fs.mkdirSync(path.join(NEXTJS_DIR, "public"), { recursive: true })
  fs.writeFileSync(
    path.join(NEXTJS_DIR, "package.json"),
    JSON.stringify({
      name: "nextjs-beamflare-test",
      private: true,
      scripts: { build: "next build" },
      dependencies: {
        "@opennextjs/cloudflare": "^1.9.0",
        next: "^15.5.0",
        react: "^19.1.0",
        "react-dom": "^19.1.0",
        wrangler: "^4.111.0"
      },
      devDependencies: {
        "@types/node": "^22.0.0",
        "@types/react": "^19.0.0",
        typescript: "^5.8.0"
      }
    })
  )
  fs.writeFileSync(path.join(NEXTJS_DIR, "next.config.ts"), `export default {};\n`)
  fs.writeFileSync(
    path.join(NEXTJS_DIR, "open-next.config.ts"),
    `import { defineCloudflareConfig } from "@opennextjs/cloudflare";\nexport default defineCloudflareConfig({});\n`
  )
  fs.writeFileSync(
    path.join(NEXTJS_DIR, "wrangler.jsonc"),
    JSON.stringify({
      name: "nextjs-beamflare-test",
      main: ".open-next/worker.js",
      compatibility_date: "2026-05-26",
      compatibility_flags: ["nodejs_compat"],
      assets: { directory: ".open-next/assets", binding: "ASSETS" }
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
  fs.writeFileSync(
    path.join(NEXTJS_DIR, "src/app/layout.tsx"),
    `export const metadata = { title: "Next.js on Beamflare" };
export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (<html lang="en"><body>{children}</body></html>);
}`
  )
  fs.writeFileSync(
    path.join(NEXTJS_DIR, "src/app/page.tsx"),
    `import { Suspense } from "react";
export const dynamic = "force-dynamic";
async function AsyncBanner() {
  await new Promise((r) => setTimeout(r, 15));
  return <p data-testid="rsc-async">Streamed RSC on Erlang/OTP 29 BEAM!</p>;
}
export default function HomePage() {
  return (<main><h1>Next.js App Router on Beamflare</h1><Suspense fallback={<p>Loading...</p>}><AsyncBanner /></Suspense></main>);
}`
  )
  fs.writeFileSync(
    path.join(NEXTJS_DIR, "src/app/posts/[id]/page.tsx"),
    `export const dynamic = "force-dynamic";
export default async function PostPage({ params }: { params: Promise<{ id: string }> }) {
  const { id } = await params;
  return (<article><h1>Post ID: {id}</h1><p>Upper: {id.toUpperCase()}</p></article>);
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
  console.log("   Building Next.js + @opennextjs/cloudflare fixture (first run only)...")
  const pkgMgr = spawnSync("which", ["bun"]).status === 0 ? "bun" : "npm"
  runOrThrow(pkgMgr, ["install"], NEXTJS_DIR)
  runOrThrow(path.join(NEXTJS_DIR, "node_modules/.bin/opennextjs-cloudflare"), ["build"], NEXTJS_DIR)
}

async function main() {
  const rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-fw-"))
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
    console.log("  Beamflare Full-Stack Frameworks E2E: TanStack Start + Next.js 15")
    console.log("  (React 19 SSR, RSC, Streaming Suspense, API Routes & Workers Assets)")
    console.log("======================================================================\n")

    ensureTanStackStartBuilt()
    ensureNextJsBuilt()

    // 1. Boot 2-node QuePaxa cluster
    console.log("1. Booting 2-node QuePaxa beamflare cluster...")
    for (let i = 0; i < PORTS.length; i++) {
      const nodeDir = path.join(rootDir, `node-${i + 1}`)
      fs.mkdirSync(nodeDir, { recursive: true })
      const child = spawn(
        "tsbeam",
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

    // -----------------------------------------------------------------------
    // 2. TanStack Start (`@tanstack/react-start` + `@cloudflare/vite-plugin`)
    // -----------------------------------------------------------------------
    console.log("2. Deploying REAL TanStack Start app via official `wrangler deploy`...")
    runOrThrow(path.join(TANSTART_DIR, "node_modules/.bin/wrangler"), ["deploy"], TANSTART_DIR, {
      CLOUDFLARE_API_BASE_URL: `http://127.0.0.1:${PORTS[0]}/client/v4`,
      CLOUDFLARE_ACCOUNT_ID: ACCOUNT_ID,
      CLOUDFLARE_API_TOKEN: API_TOKEN,
      WRANGLER_SEND_METRICS: "false"
    })

    // Verify SSR + ServerFn on Node 1
    const tsHome = await fetch(`http://127.0.0.1:${PORTS[0]}/__worker/tanstart-beamflare-test/`)
    assert.equal(tsHome.status, 200)
    const tsHomeHtml = await tsHome.text()
    assert.ok(tsHomeHtml.includes("TanStack Start SSR"), "Missing TanStack Start SSR heading")
    assert.ok(tsHomeHtml.includes("Hello from TanStack Start ServerFn on BEAM!"), "Missing ServerFn loader data")

    // Verify dynamic route + replicated static assets on Node 2!
    const tsItem = await fetch(`http://127.0.0.1:${PORTS[1]}/__worker/tanstart-beamflare-test/items/beam42`)
    assert.equal(tsItem.status, 200)
    const tsItemHtml = await tsItem.text()
    assert.ok(tsItemHtml.includes("BEAM42"), "Missing dynamic route param on Node 2")

    const tsStatic = await fetch(`http://127.0.0.1:${PORTS[1]}/__worker/tanstart-beamflare-test/static-check.txt`)
    assert.equal(tsStatic.status, 200)
    assert.equal((await tsStatic.text()).trim(), "hello-from-tanstart-static-asset")

    // Also verify a hashed JS client asset bundle served with immutable Cache-Control
    const clientAssets = fs.readdirSync(path.join(TANSTART_DIR, "dist/client/assets")).filter((f) => f.endsWith(".js"))
    assert.ok(clientAssets.length > 0)
    const jsAsset = await fetch(
      `http://127.0.0.1:${PORTS[1]}/__worker/tanstart-beamflare-test/assets/${clientAssets[0]}`
    )
    assert.equal(jsAsset.status, 200)
    assert.ok((jsAsset.headers.get("content-type") || "").includes("javascript"))
    assert.ok((jsAsset.headers.get("cache-control") || "").includes("immutable"))
    console.log("   PASS  TanStack Start (React 19 SSR + ServerFn + dynamic route + static assets across 2 BEAM nodes)!")

    // -----------------------------------------------------------------------
    // 3. Next.js 15 App Router (`@opennextjs/cloudflare`)
    // -----------------------------------------------------------------------
    console.log("\n3. Deploying REAL Next.js 15 App Router (`@opennextjs/cloudflare`) via official `wrangler deploy`...")
    runOrThrow(path.join(NEXTJS_DIR, "node_modules/.bin/wrangler"), ["deploy"], NEXTJS_DIR, {
      CLOUDFLARE_API_BASE_URL: `http://127.0.0.1:${PORTS[0]}/client/v4`,
      CLOUDFLARE_ACCOUNT_ID: ACCOUNT_ID,
      CLOUDFLARE_API_TOKEN: API_TOKEN,
      WRANGLER_SEND_METRICS: "false"
    })

    // Verify App Router SSR + Streaming Async Suspense RSC
    const nxHome = await fetch(`http://127.0.0.1:${PORTS[0]}/__worker/nextjs-beamflare-test/`)
    assert.equal(nxHome.status, 200)
    const nxHomeHtml = await nxHome.text()
    assert.ok(nxHomeHtml.includes("Next.js App Router on Beamflare"), "Missing Next.js App Router SSR heading")
    assert.ok(nxHomeHtml.includes("Streamed RSC on Erlang/OTP 29 BEAM!"), "Missing streamed Suspense RSC content")

    // Verify dynamic RSC route on Node 2!
    const nxPost = await fetch(`http://127.0.0.1:${PORTS[1]}/__worker/nextjs-beamflare-test/posts/beam99`)
    assert.equal(nxPost.status, 200)
    const nxPostHtml = await nxPost.text()
    assert.ok(nxPostHtml.includes("BEAM99"), "Missing dynamic Next.js RSC param on Node 2")

    // Verify GET + POST Route Handlers
    const nxApiGet = await fetch(`http://127.0.0.1:${PORTS[0]}/__worker/nextjs-beamflare-test/api/hello?name=sam`)
    assert.equal(nxApiGet.status, 200)
    const getBody = await nxApiGet.json()
    assert.equal(getBody.ok, true)
    assert.equal(getBody.framework, "nextjs")
    assert.ok(getBody.message.includes("Hello sam"))

    const nxApiPost = await fetch(`http://127.0.0.1:${PORTS[1]}/__worker/nextjs-beamflare-test/api/hello`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ ping: 123 })
    })
    assert.equal(nxApiPost.status, 201)
    const postBody = await nxApiPost.json()
    assert.deepEqual(postBody, { echoed: { ping: 123 }, status: "created" })

    // Verify static public/ & /_next/static/* assets served on Node 2!
    const nxPub = await fetch(`http://127.0.0.1:${PORTS[1]}/__worker/nextjs-beamflare-test/hello-next.txt`)
    assert.equal(nxPub.status, 200)
    assert.equal((await nxPub.text()).trim(), "hello-from-nextjs-public-asset")

    const nextChunks = fs
      .readdirSync(path.join(NEXTJS_DIR, ".open-next/assets/_next/static/chunks"))
      .filter((f) => f.endsWith(".js"))
    assert.ok(nextChunks.length > 0)
    const nxChunkRes = await fetch(
      `http://127.0.0.1:${PORTS[1]}/__worker/nextjs-beamflare-test/_next/static/chunks/${nextChunks[0]}`
    )
    assert.equal(nxChunkRes.status, 200)
    assert.ok((nxChunkRes.headers.get("content-type") || "").includes("javascript"))
    assert.ok((nxChunkRes.headers.get("cache-control") || "").includes("immutable"))
    console.log("   PASS  Next.js 15 App Router (Streaming Suspense RSC + dynamic route + GET/POST API + /_next/static/* across 2 BEAM nodes)!")

    console.log("\n======================================================================")
    console.log("  BOTH TANSTACK START & NEXT.JS 15 PASSED END-TO-END ON BEAMFLARE!")
    console.log("======================================================================\n")
  } finally {
    cleanup()
  }
}

main().catch((err) => {
  console.error("\nFRAMEWORKS E2E FAILED:", err)
  process.exit(1)
})
