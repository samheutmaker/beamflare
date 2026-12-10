#!/usr/bin/env node
/**
 * Beamflare Developer CLI (`beamflare dev | rollback | versions | inspect | routes | status`)
 *
 * Usage:
 *   beamflare dev [--env local] [--port 8787] [--dir .] [--data-dir .beamflare]
 *   beamflare versions <script> [--url http://127.0.0.1:8787]
 *   beamflare rollback <script> [version] [--url http://127.0.0.1:8787] [--token ...]
 *   beamflare inspect <binding> <name> [--trigger-alarm] [--url ...] [--token ...]
 *   beamflare routes [--url http://127.0.0.1:8787]
 *   beamflare status [--url http://127.0.0.1:8787]
 */
import { spawn, spawnSync } from "node:child_process"
import fs from "node:fs"
import path from "node:path"
import { fileURLToPath } from "node:url"

const __dirname = path.dirname(fileURLToPath(import.meta.url))
const BEAMFLARE_ROOT = path.resolve(__dirname, "..")
const ACCOUNT_ID = process.env.CLOUDFLARE_ACCOUNT_ID || "beamflare-local-account"

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

function parseFlags(argv) {
  const positional = []
  const flags = {}
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]
    if (a.startsWith("--")) {
      const eq = a.indexOf("=")
      if (eq >= 0) {
        flags[a.slice(2, eq)] = a.slice(eq + 1)
      } else if (i + 1 < argv.length && !argv[i + 1].startsWith("--")) {
        flags[a.slice(2)] = argv[++i]
      } else {
        flags[a.slice(2)] = true
      }
    } else {
      positional.push(a)
    }
  }
  return { positional, flags }
}

function stripJsonComments(text) {
  let out = ""
  let inStr = false
  let quote = ""
  for (let i = 0; i < text.length; i++) {
    const ch = text[i]
    if (inStr) {
      out += ch
      if (ch === "\\") {
        out += text[++i] || ""
      } else if (ch === quote) {
        inStr = false
      }
      continue
    }
    if (ch === '"' || ch === "'") {
      inStr = true
      quote = ch
      out += ch
      continue
    }
    if (ch === "/" && text[i + 1] === "/") {
      while (i < text.length && text[i] !== "\n") i++
      out += "\n"
      continue
    }
    if (ch === "/" && text[i + 1] === "*") {
      i += 2
      while (i < text.length && !(text[i] === "*" && text[i + 1] === "/")) i++
      i++
      continue
    }
    out += ch
  }
  return out.replace(/,\s*([}\]])/g, "$1")
}

function readWorkerName(workerDir, envName) {
  for (const fname of ["wrangler.jsonc", "wrangler.json"]) {
    const p = path.join(workerDir, fname)
    if (fs.existsSync(p)) {
      try {
        const cfg = JSON.parse(stripJsonComments(fs.readFileSync(p, "utf8")))
        if (envName && cfg.env?.[envName]?.name) return cfg.env[envName].name
        if (cfg.name) return envName ? `${cfg.name}-${envName}` : cfg.name
      } catch {}
    }
  }
  const tomlPath = path.join(workerDir, "wrangler.toml")
  if (fs.existsSync(tomlPath)) {
    const raw = fs.readFileSync(tomlPath, "utf8")
    const m = raw.match(/^\s*name\s*=\s*"([^"]+)"/m)
    if (m) return envName ? `${m[1]}-${envName}` : m[1]
  }
  return path.basename(workerDir)
}

function parseDevVarsFile(filePath) {
  if (!fs.existsSync(filePath)) return {}
  const out = {}
  const lines = fs.readFileSync(filePath, "utf8").split(/\r?\n/)
  for (const line of lines) {
    const trimmed = line.trim()
    if (!trimmed || trimmed.startsWith("#")) continue
    const eq = trimmed.indexOf("=")
    if (eq <= 0) continue
    const k = trimmed.slice(0, eq).trim()
    let v = trimmed.slice(eq + 1).trim()
    if ((v.startsWith('"') && v.endsWith('"')) || (v.startsWith("'") && v.endsWith("'"))) {
      v = v.slice(1, -1)
    }
    out[k] = v
  }
  return out
}

function findWranglerBin(startDir) {
  let cur = path.resolve(startDir)
  for (let i = 0; i < 8; i++) {
    const candidate = path.join(cur, "node_modules/.bin/wrangler")
    if (fs.existsSync(candidate)) return candidate
    const parent = path.dirname(cur)
    if (parent === cur) break
    cur = parent
  }
  return null
}

async function syncDevVars(baseUrl, apiToken, scriptName, workerDir, envName) {
  const vars = {
    ...parseDevVarsFile(path.join(workerDir, ".dev.vars")),
    ...(envName ? parseDevVarsFile(path.join(workerDir, `.dev.vars.${envName}`)) : {})
  }
  const entries = Object.entries(vars)
  if (entries.length === 0) return 0
  const res = await fetch(
    `${baseUrl}/client/v4/accounts/${ACCOUNT_ID}/workers/scripts/${encodeURIComponent(scriptName)}/secrets`,
    {
      method: "PUT",
      headers: {
        authorization: `Bearer ${apiToken}`,
        "content-type": "application/json"
      },
      body: JSON.stringify(entries.map(([name, text]) => ({ name, text })))
    }
  )
  if (!res.ok) {
    throw new Error(`Failed to sync .dev.vars: ${res.status} ${await res.text()}`)
  }
  return entries.length
}

function runWranglerDeploy(workerDir, baseUrl, apiToken, envName) {
  const bin = findWranglerBin(workerDir)
  const cmd = bin || "npx"
  const args = bin ? ["deploy"] : ["--yes", "wrangler", "deploy"]
  if (envName) args.push("--env", envName)
  const res = spawnSync(cmd, args, {
    cwd: workerDir,
    env: {
      ...process.env,
      CLOUDFLARE_API_BASE_URL: `${baseUrl}/client/v4`,
      CLOUDFLARE_ACCOUNT_ID: ACCOUNT_ID,
      CLOUDFLARE_API_TOKEN: apiToken,
      WRANGLER_SEND_METRICS: "false"
    },
    encoding: "utf8",
    timeout: 120000
  })
  if (res.status !== 0) {
    console.error("[beamflare dev] wrangler deploy failed:")
    if (res.stdout) console.error(res.stdout)
    if (res.stderr) console.error(res.stderr)
    return false
  }
  return true
}

async function waitForReady(baseUrl, timeoutMs = 20000) {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    try {
      const r = await fetch(`${baseUrl}/__beamflare/status`)
      if (r.ok) return await r.json()
    } catch {}
    await sleep(120)
  }
  throw new Error(`Timed out waiting for beamflare server at ${baseUrl}`)
}

async function cmdDev(flags) {
  const workerDir = path.resolve(String(flags.dir || process.cwd()))
  const port = Number(flags.port || process.env.PORT || 8787)
  const host = String(flags.host || "127.0.0.1")
  const envName = typeof flags.env === "string" ? flags.env : undefined
  const apiToken = String(flags.token || process.env.BEAMFLARE_API_TOKEN || "beamflare-dev-token")
  const dataDir = path.resolve(workerDir, String(flags["data-dir"] || ".beamflare"))
  const scriptName = readWorkerName(workerDir, envName)
  const baseUrl = `http://${host}:${port}`
  const runtimeDir =
    process.env.TSBEAM_RUNTIME_DIR ||
    (fs.existsSync(path.resolve(BEAMFLARE_ROOT, "../tsbeam/runtime"))
      ? path.resolve(BEAMFLARE_ROOT, "../tsbeam/runtime")
      : undefined)

  fs.mkdirSync(dataDir, { recursive: true })

  console.log(`\n[beamflare dev] starting local BEAM runtime for '${scriptName}'`)
  console.log(`[beamflare dev] worker dir : ${workerDir}`)
  console.log(`[beamflare dev] data dir   : ${dataDir}`)

  const serverChild = spawn("tsbeam", ["run", "src/server.ts"], {
    cwd: BEAMFLARE_ROOT,
    env: {
      ...process.env,
      ...(runtimeDir ? { TSBEAM_RUNTIME_DIR: runtimeDir } : {}),
      PORT: String(port),
      HOST: host,
      DATA_DIR: dataDir,
      STORAGE_ENGINE: "quepaxa",
      BEAMFLARE_API_TOKEN: apiToken
    },
    stdio: ["ignore", "pipe", "pipe"]
  })

  serverChild.stdout.on("data", (d) => process.stdout.write(d))
  serverChild.stderr.on("data", (d) => {
    const s = d.toString()
    if (!s.includes("warning")) process.stderr.write(s)
  })

  const watchers = []
  const shutdown = () => {
    for (const w of watchers) {
      try { w.close() } catch {}
    }
    try { process.kill(-serverChild.pid, "SIGKILL") } catch {}
    try { serverChild.kill("SIGKILL") } catch {}
  }

  process.on("SIGINT", () => { shutdown(); process.exit(0) })
  process.on("SIGTERM", () => { shutdown(); process.exit(0) })

  await waitForReady(baseUrl)

  const secretCount = await syncDevVars(baseUrl, apiToken, scriptName, workerDir, envName)
  if (secretCount > 0) {
    console.log(`[beamflare dev] loaded ${secretCount} secret(s) from .dev.vars`)
  }

  const t0 = Date.now()
  const ok = runWranglerDeploy(workerDir, baseUrl, apiToken, envName)
  if (ok) {
    console.log(`[beamflare dev] ready in ${Date.now() - t0}ms!`)
    console.log(`[beamflare dev] Worker    : ${baseUrl}`)
    console.log(`[beamflare dev] Dashboard : ${baseUrl}/__beamflare/dashboard`)
    console.log(`[beamflare dev] Metrics   : ${baseUrl}/metrics\n`)
  }

  if (flags["no-watch"]) {
    await new Promise(() => {})
    return
  }

  let deploying = false
  let pendingDeploy = false
  let debounceTimer = null

  const triggerReload = (changedFile) => {
    if (changedFile && changedFile.includes(".dev.vars")) {
      void syncDevVars(baseUrl, apiToken, scriptName, workerDir, envName)
        .then((n) => console.log(`[beamflare dev] live-reloaded ${n} secret(s) from .dev.vars (0ms downtime)`))
        .catch((err) => console.error("[beamflare dev] .dev.vars reload error:", err))
      return
    }
    if (debounceTimer) clearTimeout(debounceTimer)
    debounceTimer = setTimeout(() => {
      if (deploying) {
        pendingDeploy = true
        return
      }
      deploying = true
      const start = Date.now()
      console.log(`[beamflare dev] change detected (${changedFile || "source"}) -> hot-reloading .beam...`)
      const reloaded = runWranglerDeploy(workerDir, baseUrl, apiToken, envName)
      if (reloaded) {
        console.log(`[beamflare dev] hot-reloaded '${scriptName}' in ${Date.now() - start}ms`)
      }
      deploying = false
      if (pendingDeploy) {
        pendingDeploy = false
        triggerReload("queued")
      }
    }, 180)
  }

  // Watch worker directory (skipping .beamflare, node_modules, .git, dist)
  const watchTargets = [workerDir]
  const srcSub = path.join(workerDir, "src")
  if (fs.existsSync(srcSub)) watchTargets.push(srcSub)

  for (const target of watchTargets) {
    try {
      const w = fs.watch(target, { recursive: target === srcSub }, (_ev, filename) => {
        if (!filename) return
        const str = String(filename)
        if (
          str.startsWith(".beamflare") ||
          str.startsWith("node_modules") ||
          str.startsWith(".git") ||
          str.startsWith(".wrangler")
        ) {
          return
        }
        if (
          str.includes(".dev.vars") ||
          /\.(ts|tsx|js|jsx|mjs|cjs|json|jsonc|toml)$/.test(str)
        ) {
          triggerReload(str)
        }
      })
      watchers.push(w)
    } catch {}
  }

  // Keep CLI alive until interrupted
  await new Promise((resolve) => serverChild.on("exit", resolve))
}

async function main() {
  const { positional, flags } = parseFlags(process.argv.slice(2))
  const cmd = positional[0] || "help"
  const baseUrl = String(flags.url || process.env.BEAMFLARE_URL || "http://127.0.0.1:8787").replace(/\/+$/, "")
  const token = flags.token || process.env.BEAMFLARE_API_TOKEN
  const headers = {
    "content-type": "application/json",
    ...(token ? { authorization: `Bearer ${token}` } : {})
  }

  if (cmd === "dev") {
    await cmdDev(flags)
    return
  }
  if (cmd === "status") {
    const r = await fetch(`${baseUrl}/__beamflare/status`)
    console.log(JSON.stringify(await r.json(), null, 2))
    return
  }
  if (cmd === "routes") {
    const r = await fetch(`${baseUrl}/__beamflare/routes`)
    console.log(JSON.stringify(await r.json(), null, 2))
    return
  }
  if (cmd === "versions") {
    const script = positional[1]
    if (!script) throw new Error("Usage: beamflare versions <script>")
    const r = await fetch(`${baseUrl}/__beamflare/versions/${encodeURIComponent(script)}`)
    console.log(JSON.stringify(await r.json(), null, 2))
    return
  }
  if (cmd === "rollback") {
    const script = positional[1]
    if (!script) throw new Error("Usage: beamflare rollback <script> [version]")
    const version = positional[2] !== undefined ? Number(positional[2]) : undefined
    const r = await fetch(`${baseUrl}/__beamflare/rollback/${encodeURIComponent(script)}`, {
      method: "POST",
      headers,
      body: JSON.stringify(version !== undefined ? { version } : {})
    })
    const out = await r.json()
    console.log(JSON.stringify(out, null, 2))
    if (!r.ok) process.exit(1)
    return
  }
  if (cmd === "inspect") {
    const binding = positional[1]
    const name = positional[2]
    if (!binding || !name) throw new Error("Usage: beamflare inspect <binding> <name> [--trigger-alarm]")
    const endpoint = flags["trigger-alarm"]
      ? `${baseUrl}/__beamflare/inspect/${encodeURIComponent(binding)}/${encodeURIComponent(name)}/trigger-alarm`
      : `${baseUrl}/__beamflare/inspect/${encodeURIComponent(binding)}/${encodeURIComponent(name)}`
    const r = await fetch(endpoint, {
      method: flags["trigger-alarm"] ? "POST" : "GET",
      headers
    })
    const out = await r.json()
    console.log(JSON.stringify(out, null, 2))
    if (!r.ok) process.exit(1)
    return
  }

  console.log(`beamflare CLI

Commands:
  beamflare dev [--env <env>] [--port 8787] [--dir .]   Watch, load .dev.vars & hot-reload .beam
  beamflare status [--url ...]                          Show node status, scripts, routes & DOs
  beamflare routes [--url ...]                          List active Host + path routes
  beamflare versions <script> [--url ...]               List retained .beam versions for a script
  beamflare rollback <script> [version] [--token ...]   Instant cluster-wide .beam rollback
  beamflare inspect <binding> <name> [--trigger-alarm]  Inspect live DO KV/SQLite/alarm state`)
}

main().catch((err) => {
  console.error("[beamflare]", err?.message || err)
  process.exit(1)
})
