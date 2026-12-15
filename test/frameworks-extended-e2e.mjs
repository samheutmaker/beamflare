import assert from "node:assert/strict"
import { spawn, spawnSync } from "node:child_process"
import crypto from "node:crypto"
import fs from "node:fs"
import os from "node:os"
import path from "node:path"
import { createRequire } from "node:module"

const SUNBEAM_RUNTIME_DIR =
  process.env.SUNBEAM_RUNTIME_DIR || process.env.TSBEAM_RUNTIME_DIR || path.resolve(process.cwd(), "../tsbeam/runtime")
const PORT = 18921
const COOKIE = "beamflare_fwext_cookie"
const API_TOKEN = "beamflare-fwext-token"
const ACCOUNT_ID = "00000000000000000000000000000000"

const CACHE_ROOT = path.join(os.tmpdir(), "beamflare-frameworks-ext-cache-v1")
const RR_DIR = path.join(CACHE_ROOT, "react-router-app")
const NUXT_DIR = path.join(CACHE_ROOT, "nuxt-app")

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

function runOrThrow(cmd, args, cwd, extraEnv = {}) {
  const res = spawnSync(cmd, args, {
    cwd,
    env: { ...process.env, ...extraEnv },
    encoding: "utf8",
    timeout: 240000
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

  const cacheDir = path.join(os.homedir(), "Library/Caches/ms-playwright")
  let executablePath
  if (fs.existsSync(cacheDir)) {
    const shells = fs.readdirSync(cacheDir).filter((d) => d.startsWith("chromium_headless_shell-")).sort().reverse()
    for (const s of shells) {
      for (const sub of [
        "chrome-headless-shell-mac-arm64/chrome-headless-shell",
        "chrome-headless-shell-mac-x64/chrome-headless-shell"
      ]) {
        const full = path.join(cacheDir, s, sub)
        if (fs.existsSync(full)) {
          executablePath = full
          break
        }
      }
      if (executablePath) break
    }
  }
  if (!executablePath && fs.existsSync("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome")) {
    executablePath = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
  }
  return { chromium, executablePath }
}

function ensureReactRouterBuilt() {
  if (fs.existsSync(path.join(RR_DIR, "build/server/index.js"))) {
    return
  }
  fs.rmSync(RR_DIR, { recursive: true, force: true })
  fs.mkdirSync(path.join(RR_DIR, "app/routes"), { recursive: true })
  fs.mkdirSync(path.join(RR_DIR, "workers"), { recursive: true })
  fs.mkdirSync(path.join(RR_DIR, "public"), { recursive: true })

  fs.writeFileSync(
    path.join(RR_DIR, "package.json"),
    JSON.stringify({
      name: "react-router-beamflare-test",
      private: true,
      type: "module",
      scripts: { build: "react-router build" },
      dependencies: {
        react: "19.2.7",
        "react-dom": "19.2.7",
        "react-router": "8.5.4",
        isbot: "^5.1.0"
      },
      devDependencies: {
        "@cloudflare/vite-plugin": "1.42.2",
        "@react-router/dev": "8.5.4",
        vite: "8.1.6",
        wrangler: "4.104.0"
      }
    })
  )

  fs.writeFileSync(
    path.join(RR_DIR, "wrangler.jsonc"),
    JSON.stringify({
      name: "react-router-e2e",
      main: "./workers/app.ts",
      compatibility_date: "2026-05-26",
      compatibility_flags: ["nodejs_compat"],
      kv_namespaces: [{ binding: "APP_KV", id: "rr-kv-e2e-1" }]
    })
  )

  fs.writeFileSync(
    path.join(RR_DIR, "react-router.config.ts"),
    `import type { Config } from "@react-router/dev/config";
export default {
  ssr: true
} satisfies Config;
`
  )

  fs.writeFileSync(
    path.join(RR_DIR, "vite.config.ts"),
    `import { cloudflare } from "@cloudflare/vite-plugin";
import { reactRouter } from "@react-router/dev/vite";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [
    cloudflare({ viteEnvironment: { name: "ssr" } }),
    reactRouter()
  ]
});
`
  )

  fs.writeFileSync(
    path.join(RR_DIR, "app/context.ts"),
    `import { createContext } from "react-router";
export const cloudflareContext = createContext<{ env: any; ctx: any }>();
`
  )

  fs.writeFileSync(
    path.join(RR_DIR, "workers/app.ts"),
    `import { createRequestHandler, RouterContextProvider } from "react-router";
import { cloudflareContext } from "../app/context";

const requestHandler = createRequestHandler(
  () => import("virtual:react-router/server-build"),
  import.meta.env.MODE
);

export default {
  async fetch(request: Request, env: any, ctx: any) {
    const loadContext = new RouterContextProvider();
    loadContext.set(cloudflareContext, { env, ctx });
    return requestHandler(request, loadContext);
  }
};
`
  )

  fs.writeFileSync(path.join(RR_DIR, "public/rr-static.txt"), "hello-from-react-router-static-asset\n")

  fs.writeFileSync(
    path.join(RR_DIR, "app/routes.ts"),
    `import { type RouteConfig, index, route } from "@react-router/dev/routes";

export default [
  index("routes/home.tsx"),
  route("items/:id", "routes/item.tsx"),
  route("api/ping", "routes/api.ping.ts")
] satisfies RouteConfig;
`
  )

  fs.writeFileSync(
    path.join(RR_DIR, "app/root.tsx"),
    `import { Links, Meta, Outlet, Scripts, ScrollRestoration } from "react-router";

export function Layout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en">
      <head>
        <meta charSet="utf-8" />
        <meta name="viewport" content="width=device-width, initial-scale=1" />
        <title>React Router on Beamflare</title>
        <Meta />
        <Links />
      </head>
      <body>
        {children}
        <ScrollRestoration />
        <Scripts />
      </body>
    </html>
  );
}

export default function App() {
  return <Outlet />;
}
`
  )

  fs.writeFileSync(
    path.join(RR_DIR, "app/routes/home.tsx"),
    `import { Suspense, useState } from "react";
import { Await, Form, Link, useLoaderData, useActionData } from "react-router";
import { cloudflareContext } from "../context";

export async function loader({ context }: any) {
  const { env } = context.get(cloudflareContext);
  const kv = env.APP_KV;
  const saved = (await kv.get("greeting")) || "initial-kv";
  const deferred = new Promise<string>((resolve) =>
    setTimeout(() => resolve("STREAMED_RR_OTP29"), 50)
  );
  return { saved, runtime: "beamflare-react-router", deferred };
}

export async function action({ request, context }: any) {
  const { env } = context.get(cloudflareContext);
  const formData = await request.formData();
  const value = String(formData.get("greeting") || "empty");
  await env.APP_KV.put("greeting", value);
  return { updated: value };
}

export default function Home() {
  const data = useLoaderData() as any;
  const actionData = useActionData() as any;
  const [count, setCount] = useState(0);

  return (
    <main>
      <h1>React Router on Beamflare</h1>
      <p data-testid="rr-kv">{data.saved}</p>
      <p data-testid="rr-action-out">{actionData ? actionData.updated : "none"}</p>
      <Suspense fallback={<p data-testid="rr-fallback">Loading deferred...</p>}>
        <Await resolve={data.deferred}>
          {(val: string) => <p data-testid="rr-streamed">{val}</p>}
        </Await>
      </Suspense>
      <button data-testid="rr-inc" onClick={() => setCount((c) => c + 1)}>
        Count: {count}
      </button>
      <Form method="post">
        <input data-testid="rr-input" name="greeting" defaultValue="from-form-action" />
        <button data-testid="rr-submit" type="submit">Save to KV</button>
      </Form>
      <Link data-testid="rr-item-link" to="/items/42">Go to item 42</Link>
    </main>
  );
}
`
  )

  fs.writeFileSync(
    path.join(RR_DIR, "app/routes/item.tsx"),
    `import { Link, useLoaderData } from "react-router";

export async function loader({ params }: any) {
  return { id: params.id, label: "ITEM_" + String(params.id).toUpperCase() };
}

export default function ItemPage() {
  const data = useLoaderData() as any;
  return (
    <main>
      <h1 data-testid="rr-item-title">{data.label}</h1>
      <Link to="/">Back Home</Link>
    </main>
  );
}
`
  )

  fs.writeFileSync(
    path.join(RR_DIR, "app/routes/api.ping.ts"),
    `import { cloudflareContext } from "../context";

export async function loader({ context }: any) {
  const { env } = context.get(cloudflareContext);
  const saved = (await env.APP_KV.get("greeting")) || "initial-kv";
  return Response.json({ ok: true, framework: "react-router", saved });
}
`
  )

  console.log("   Building real React Router (Remix) Cloudflare Workers app...")
  const pkgMgr = spawnSync("which", ["bun"]).status === 0 ? "bun" : "npm"
  runOrThrow(pkgMgr, ["install"], RR_DIR)
  runOrThrow(path.join(RR_DIR, "node_modules/.bin/react-router"), ["build"], RR_DIR)
}

function ensureNuxtBuilt() {
  if (fs.existsSync(path.join(NUXT_DIR, ".output/server/index.mjs"))) {
    return
  }
  fs.rmSync(NUXT_DIR, { recursive: true, force: true })
  fs.mkdirSync(path.join(NUXT_DIR, "app/pages/items"), { recursive: true })
  fs.mkdirSync(path.join(NUXT_DIR, "server/api"), { recursive: true })
  fs.mkdirSync(path.join(NUXT_DIR, "public"), { recursive: true })

  fs.writeFileSync(
    path.join(NUXT_DIR, "package.json"),
    JSON.stringify({
      name: "nuxt-beamflare-test",
      private: true,
      type: "module",
      scripts: { build: "nuxt build" },
      dependencies: {
        nuxt: "4.7.1",
        vue: "3.5.47",
        "vue-router": "4.6.4"
      },
      devDependencies: {
        wrangler: "4.104.0"
      }
    })
  )

  fs.writeFileSync(
    path.join(NUXT_DIR, "nuxt.config.ts"),
    `export default defineNuxtConfig({
  compatibilityDate: "2026-05-26",
  devtools: { enabled: false },
  telemetry: false,
  nitro: {
    preset: "cloudflare-module"
  }
});
`
  )

  fs.writeFileSync(
    path.join(NUXT_DIR, "wrangler.jsonc"),
    JSON.stringify({
      name: "nuxt-e2e",
      main: "./.output/server/index.mjs",
      compatibility_date: "2026-05-26",
      compatibility_flags: ["nodejs_compat"],
      assets: {
        directory: "./.output/public",
        binding: "ASSETS"
      },
      kv_namespaces: [{ binding: "NUXT_KV", id: "nuxt-kv-e2e-1" }]
    })
  )

  fs.writeFileSync(path.join(NUXT_DIR, "public/nuxt-static.txt"), "hello-from-nuxt-static-asset\n")

  fs.writeFileSync(
    path.join(NUXT_DIR, "server/api/items.get.ts"),
    `export default defineEventHandler(async (event) => {
  const env = (event.context as any)?.cloudflare?.env;
  const saved = env?.NUXT_KV ? (await env.NUXT_KV.get("note")) || "initial-nuxt-kv" : "no-kv";
  return { ok: true, framework: "nuxt-nitro", saved, items: ["alpha", "beta", "gamma"] };
});
`
  )

  fs.writeFileSync(
    path.join(NUXT_DIR, "server/api/items.post.ts"),
    `export default defineEventHandler(async (event) => {
  const body = await readBody(event);
  const env = (event.context as any)?.cloudflare?.env;
  const note = String(body?.note || "empty");
  if (env?.NUXT_KV) {
    await env.NUXT_KV.put("note", note);
  }
  return { ok: true, saved: note };
});
`
  )

  fs.writeFileSync(
    path.join(NUXT_DIR, "app/pages/index.vue"),
    `<script setup lang="ts">
const { data } = await useFetch("/api/items");
const count = ref(0);
</script>

<template>
  <main>
    <h1>Nuxt 4 on Beamflare</h1>
    <p data-testid="nuxt-kv">{{ data?.saved }}</p>
    <p data-testid="nuxt-count">Count: {{ count }}</p>
    <button data-testid="nuxt-inc" @click="count++">Increment</button>
    <NuxtLink data-testid="nuxt-item-link" to="/items/77">Go to item 77</NuxtLink>
  </main>
</template>
`
  )

  fs.writeFileSync(
    path.join(NUXT_DIR, "app/pages/items/[id].vue"),
    `<script setup lang="ts">
const route = useRoute();
const label = computed(() => "NUXT_ITEM_" + String(route.params.id).toUpperCase());
</script>

<template>
  <main>
    <h1 data-testid="nuxt-item-title">{{ label }}</h1>
    <NuxtLink to="/">Back Home</NuxtLink>
  </main>
</template>
`
  )

  console.log("   Building real Nuxt 4 (Nitro cloudflare-module preset) app...")
  const pkgMgr = spawnSync("which", ["bun"]).status === 0 ? "bun" : "npm"
  runOrThrow(pkgMgr, ["install"], NUXT_DIR)
  runOrThrow(path.join(NUXT_DIR, "node_modules/.bin/nuxt"), ["build"], NUXT_DIR, { NUXT_TELEMETRY_DISABLED: "1" })
}

async function main() {
  const rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-fwext-"))
  let serverProc = null
  let browser = null

  const cleanup = async () => {
    if (browser) {
      try { await browser.close() } catch {}
    }
    if (serverProc) {
      try { process.kill(-serverProc.pid, "SIGKILL") } catch {}
      try { serverProc.kill("SIGKILL") } catch {}
    }
    try { fs.rmSync(rootDir, { recursive: true, force: true }) } catch {}
  }

  process.on("SIGINT", () => { void cleanup().then(() => process.exit(130)) })

  try {
    console.log("\n======================================================================")
    console.log("  Beamflare Extended Frameworks E2E: React Router (Remix) + Nuxt 4")
    console.log("  (Loaders, Actions, Streaming Await, Nitro API, KV, Chromium Hydration)")
    console.log("======================================================================\n")

    ensureReactRouterBuilt()
    ensureNuxtBuilt()

    console.log("1. Booting Beamflare node...")
    serverProc = spawn(
      process.env.SUNBEAM_BIN || "sunbeam",
      ["run", "--name", `bffwext_${crypto.randomBytes(3).toString("hex")}@127.0.0.1`, "--cookie", COOKIE, "src/server.ts"],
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
    // PART A: REACT ROUTER (REMIX) ON CLOUDFLARE WORKERS
    // =========================================================================
    console.log("2. Deploying real React Router app via `wrangler deploy`...")
    runOrThrow(path.join(RR_DIR, "node_modules/.bin/wrangler"), ["deploy"], RR_DIR, deployEnv)
    await fetch(`http://127.0.0.1:${PORT}/client/v4/zones/test-zone/workers/routes`, {
      method: "POST",
      headers: { Authorization: `Bearer ${API_TOKEN}`, "content-type": "application/json" },
      body: JSON.stringify({ pattern: "rr.beamflare.test/*", script: "react-router-e2e" })
    })

    const rrHeaders = { Host: "rr.beamflare.test" }
    const rrHome = await fetch(`http://127.0.0.1:${PORT}/`, { headers: rrHeaders })
    assert.equal(rrHome.status, 200)
    const rrHtml = await rrHome.text()
    assert.ok(rrHtml.includes("React Router on Beamflare"), "SSR HTML should include title")
    assert.ok(rrHtml.includes("initial-kv"), "SSR loader should read KV")
    assert.ok(rrHtml.includes("STREAMED_RR_OTP29"), "Streaming <Await> should resolve in HTML")

    const rrStatic = await fetch(`http://127.0.0.1:${PORT}/rr-static.txt`, { headers: rrHeaders })
    assert.equal(rrStatic.status, 200)
    assert.equal((await rrStatic.text()).trim(), "hello-from-react-router-static-asset")

    const rrItem = await fetch(`http://127.0.0.1:${PORT}/items/99`, { headers: rrHeaders })
    assert.equal(rrItem.status, 200)
    assert.ok((await rrItem.text()).includes("ITEM_99"))

    const rrApi = await (await fetch(`http://127.0.0.1:${PORT}/api/ping`, { headers: rrHeaders })).json()
    assert.equal(rrApi.ok, true)
    assert.equal(rrApi.framework, "react-router")
    console.log("   PASS  React Router SSR + streaming <Await> + KV loader + dynamic route + static assets OK\n")

    // =========================================================================
    // PART B: NUXT 4 (NITRO CLOUDFLARE-MODULE)
    // =========================================================================
    console.log("3. Deploying real Nuxt 4 (Nitro) app via `wrangler deploy`...")
    runOrThrow(path.join(NUXT_DIR, "node_modules/.bin/wrangler"), ["deploy"], NUXT_DIR, deployEnv)
    await fetch(`http://127.0.0.1:${PORT}/client/v4/zones/test-zone/workers/routes`, {
      method: "POST",
      headers: { Authorization: `Bearer ${API_TOKEN}`, "content-type": "application/json" },
      body: JSON.stringify({ pattern: "nuxt.beamflare.test/*", script: "nuxt-e2e" })
    })

    const nuxtHeaders = { Host: "nuxt.beamflare.test" }
    const nuxtHome = await fetch(`http://127.0.0.1:${PORT}/`, { headers: nuxtHeaders })
    assert.equal(nuxtHome.status, 200)
    const nuxtHtml = await nuxtHome.text()
    assert.ok(nuxtHtml.includes("Nuxt 4 on Beamflare"), "Nuxt SSR HTML should render h1")
    assert.ok(nuxtHtml.includes("initial-nuxt-kv"), "Nuxt useFetch + Nitro API should read KV during SSR")

    const nuxtPost = await fetch(`http://127.0.0.1:${PORT}/api/items`, {
      method: "POST",
      headers: { ...nuxtHeaders, "content-type": "application/json" },
      body: JSON.stringify({ note: "saved-via-nitro-post" })
    })
    assert.equal(nuxtPost.status, 200)
    assert.equal((await nuxtPost.json()).saved, "saved-via-nitro-post")

    const nuxtGet = await (await fetch(`http://127.0.0.1:${PORT}/api/items`, { headers: nuxtHeaders })).json()
    assert.equal(nuxtGet.saved, "saved-via-nitro-post")

    const nuxtStatic = await fetch(`http://127.0.0.1:${PORT}/nuxt-static.txt`, { headers: nuxtHeaders })
    assert.equal(nuxtStatic.status, 200)
    assert.equal((await nuxtStatic.text()).trim(), "hello-from-nuxt-static-asset")

    const nuxtItem = await fetch(`http://127.0.0.1:${PORT}/items/88`, { headers: nuxtHeaders })
    assert.equal(nuxtItem.status, 200)
    assert.ok((await nuxtItem.text()).includes("NUXT_ITEM_88"))
    console.log("   PASS  Nuxt 4 SSR + Nitro API (GET/POST + KV) + dynamic route + static assets OK\n")

    // =========================================================================
    // PART C: REAL PLAYWRIGHT CHROMIUM HYDRATION (React Router + Nuxt 4)
    // =========================================================================
    const pw = await loadPlaywrightChromium()
    if (pw) {
      console.log("4. Verifying real Chromium hydration & interactive navigation (React Router + Nuxt 4)...")
      browser = await pw.chromium.launch({
        headless: true,
        executablePath: pw.executablePath,
        args: ["--host-resolver-rules=MAP *.beamflare.test 127.0.0.1"]
      })

      // C1. React Router Chromium hydration + counter + Form action -> KV + client <Link>
      {
        const ctx = await browser.newContext()
        const page = await ctx.newPage()
        const errs = []
        page.on("pageerror", (e) => errs.push(String(e)))
        await page.goto(`http://rr.beamflare.test:${PORT}/`, { waitUntil: "networkidle" })
        await page.waitForSelector('[data-testid="rr-streamed"]')
        assert.equal(await page.textContent('[data-testid="rr-streamed"]'), "STREAMED_RR_OTP29")

        await page.click('[data-testid="rr-inc"]')
        await page.click('[data-testid="rr-inc"]')
        assert.equal(await page.textContent('[data-testid="rr-inc"]'), "Count: 2")

        await page.click('[data-testid="rr-submit"]')
        await page.waitForFunction(() => {
          const el = document.querySelector('[data-testid="rr-kv"]')
          return el && el.textContent === "from-form-action"
        })
        assert.equal(await page.textContent('[data-testid="rr-action-out"]'), "from-form-action")

        await page.click('[data-testid="rr-item-link"]')
        await page.waitForSelector('[data-testid="rr-item-title"]')
        assert.equal(await page.textContent('[data-testid="rr-item-title"]'), "ITEM_42")
        assert.equal(errs.length, 0, `React Router pageerrors: ${errs.join("; ")}`)
        await ctx.close()
        console.log("   PASS  React Router Chromium hydration + state + Form action (KV) + <Link> navigation OK")
      }

      // C2. Nuxt 4 Chromium Vue hydration + counter + <NuxtLink> navigation
      {
        const ctx = await browser.newContext()
        const page = await ctx.newPage()
        const errs = []
        page.on("pageerror", (e) => errs.push(String(e)))
        await page.goto(`http://nuxt.beamflare.test:${PORT}/`, { waitUntil: "networkidle" })
        assert.equal(await page.textContent('[data-testid="nuxt-kv"]'), "saved-via-nitro-post")

        await page.click('[data-testid="nuxt-inc"]')
        await page.click('[data-testid="nuxt-inc"]')
        await page.waitForFunction(() => {
          const el = document.querySelector('[data-testid="nuxt-count"]')
          return el && el.textContent?.includes("2")
        })

        await page.click('[data-testid="nuxt-item-link"]')
        await page.waitForSelector('[data-testid="nuxt-item-title"]')
        assert.equal(await page.textContent('[data-testid="nuxt-item-title"]'), "NUXT_ITEM_77")
        assert.equal(errs.length, 0, `Nuxt 4 pageerrors: ${errs.join("; ")}`)
        await ctx.close()
        console.log("   PASS  Nuxt 4 Chromium Vue hydration + state + <NuxtLink> client navigation OK\n")
      }
    } else {
      console.log("   SKIP  Playwright Chromium not found\n")
    }

    console.log("======================================================================")
    console.log("  ALL EXTENDED FRAMEWORKS E2E CHECKS PASSED (React Router + Nuxt 4)")
    console.log("======================================================================\n")
  } finally {
    await cleanup()
  }
}

main().catch((err) => {
  console.error("\nEXTENDED FRAMEWORKS E2E FAILED:", err)
  process.exit(1)
})
