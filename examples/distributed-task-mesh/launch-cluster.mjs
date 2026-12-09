import { spawn } from "node:child_process"
import fs from "node:fs"
import path from "node:path"

const TSBEAM_RUNTIME_DIR =
  process.env.TSBEAM_RUNTIME_DIR || path.resolve(process.cwd(), "../tsbeam/runtime")
const DATA_DIR = process.env.DATA_DIR || path.resolve(process.cwd(), ".beamflare-data")
fs.mkdirSync(DATA_DIR, { recursive: true })

const PORTS = [8781, 8782, 8783]
const PREFIX = "bf_demo_"
const COOKIE = "beamflare_demo_cookie"

console.log(`Launching 3-node beamflare cluster (dataDir=${DATA_DIR})...`)
console.log(`Dashboard: http://127.0.0.1:8781/__beamflare/dashboard`)
const children = PORTS.map((port, idx) => {
  const nodeName = `${PREFIX}${idx + 1}@127.0.0.1`
  const nodeDataDir = path.join(DATA_DIR, `node-${idx + 1}`)
  fs.mkdirSync(nodeDataDir, { recursive: true })
  const p = spawn(
    "tsbeam",
    ["run", "--name", nodeName, "--cookie", COOKIE, "examples/distributed-task-mesh/node.ts"],
    {
      cwd: process.cwd(),
      env: {
        ...process.env,
        TSBEAM_RUNTIME_DIR,
        PORT: String(port),
        HOST: "127.0.0.1",
        DATA_DIR: nodeDataDir,
        STORAGE_ENGINE: "quepaxa",
        CLUSTER_PREFIX: PREFIX
      },
      stdio: "inherit",
      detached: true
    }
  )
  return p
})

const shutdown = () => {
  for (const p of children) {
    try { process.kill(-p.pid, "SIGINT") } catch {}
    try { p.kill("SIGINT") } catch {}
  }
  process.exit(0)
}

process.on("SIGINT", shutdown)
process.on("SIGTERM", shutdown)
