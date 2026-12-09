import { execFileSync } from "node:child_process"
import crypto from "node:crypto"
import fs from "node:fs"
import os from "node:os"
import path from "node:path"
import { HotReload as RawHotReload } from "tsbeam"
import type { DurableObjectBindingConfig, WorkerHandler } from "../types"

export interface MultipartPart {
  readonly name: string
  readonly filename?: string
  readonly contentType: string
  readonly data: Buffer
}

export interface DeployedScriptRecord {
  readonly scriptName: string
  readonly version: number
  readonly etag: string
  readonly deploymentId: string
  readonly mainModule: string
  readonly worker: WorkerHandler<any>
  readonly durableObjects: ReadonlyArray<DurableObjectBindingConfig>
  readonly vars: Record<string, unknown>
  readonly beamDir: string
  readonly beamFiles: ReadonlyArray<{ readonly name: string; readonly bytesBase64: string }>
  readonly entryModAtom: string
  readonly deployedAt: number
}

export interface WranglerDeployCallbacks {
  readonly onDeployed: (record: DeployedScriptRecord) => Promise<void>
  readonly getDeployed: (scriptName: string) => DeployedScriptRecord | undefined
  readonly listDeployed: () => ReadonlyArray<DeployedScriptRecord>
  readonly getTailWsUrl: (tailId: string, scriptName: string) => string
}

// ===========================================================================
// Multipart Form-Data Parser (handles wrangler's Undici multipart uploads)
// ===========================================================================

export const parseMultipartFormData = (
  body: Buffer,
  contentType: string
): Array<MultipartPart> => {
  const match = contentType.match(/boundary=(?:"([^"]+)"|([^\s;]+))/i)
  if (!match) {
    throw new Error(`Missing multipart boundary in Content-Type: ${contentType}`)
  }
  const boundary = match[1] || match[2]
  const delimiter = Buffer.from(`--${boundary}`)
  const parts: Array<MultipartPart> = []

  let pos = body.indexOf(delimiter)
  while (pos !== -1) {
    let start = pos + delimiter.length
    if (body[start] === 0x2d && body[start + 1] === 0x2d) {
      // Closing `--boundary--`
      break
    }
    if (body[start] === 0x0d && body[start + 1] === 0x0a) start += 2
    else if (body[start] === 0x0a) start += 1

    const nextPos = body.indexOf(delimiter, start)
    if (nextPos === -1) break

    let end = nextPos
    if (body[end - 2] === 0x0d && body[end - 1] === 0x0a) end -= 2
    else if (body[end - 1] === 0x0a) end -= 1

    const rawPart = body.subarray(start, end)
    const headSep = rawPart.indexOf("\r\n\r\n")
    if (headSep !== -1) {
      const headStr = rawPart.subarray(0, headSep).toString("utf8")
      const data = Buffer.from(rawPart.subarray(headSep + 4))
      let name = ""
      let filename: string | undefined
      let partCt = "application/octet-stream"

      for (const line of headStr.split("\r\n")) {
        const lower = line.toLowerCase()
        if (lower.startsWith("content-disposition:")) {
          const nMatch = line.match(/name="([^"]+)"/)
          if (nMatch) name = nMatch[1]
          const fMatch = line.match(/filename="([^"]+)"/)
          if (fMatch) filename = fMatch[1]
        } else if (lower.startsWith("content-type:")) {
          partCt = line.slice(line.indexOf(":") + 1).trim()
        }
      }
      parts.push({ name, filename, contentType: partCt, data })
    }

    pos = nextPos
  }

  return parts
}

// ===========================================================================
// Live Compilation (Uploaded JS -> OTP 29 .beam Bytecode -> HotReload)
// ===========================================================================

const CF_WORKERS_SHIM = `
export class DurableObject {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
  }
}
`

const compileAndLoadUploadedWorker = async (options: {
  readonly scriptName: string
  readonly version: number
  readonly metadata: any
  readonly moduleParts: ReadonlyArray<MultipartPart>
}): Promise<DeployedScriptRecord> => {
  const safeName = options.scriptName.replace(/[^a-zA-Z0-9_]/g, "_")
  const nonce = crypto.randomBytes(4).toString("hex")
  const stageRoot = path.join(os.tmpdir(), "beamflare-deploys", `${safeName}_v${options.version}_${nonce}`)
  const srcDir = path.join(stageRoot, "src")
  const beamDir = path.join(stageRoot, "beam")
  fs.mkdirSync(srcDir, { recursive: true })
  fs.mkdirSync(beamDir, { recursive: true })

  // Provide drop-in `cloudflare:workers` shim right inside the staging bundle
  fs.writeFileSync(path.join(srcDir, "__bf_cloudflare_workers.mjs"), CF_WORKERS_SHIM, "utf8")

  const mainModuleName: string = options.metadata.main_module || "index.js"
  const rewrittenNames = new Set<string>()

  for (const part of options.moduleParts) {
    const fileName = part.filename || part.name
    if (!fileName || fileName === "metadata" || fileName.endsWith(".map")) continue
    const targetPath = path.join(srcDir, fileName)
    fs.mkdirSync(path.dirname(targetPath), { recursive: true })

    if (
      part.contentType.includes("javascript") ||
      fileName.endsWith(".js") ||
      fileName.endsWith(".mjs") ||
      fileName.endsWith(".cjs")
    ) {
      let code = part.data.toString("utf8")
      // Rewrite `cloudflare:workers` to our local shim (relative path)
      const relDepth = path.dirname(fileName) === "." ? "./" : "../".repeat(path.dirname(fileName).split("/").length)
      code = code.replace(/from\s+["']cloudflare:workers["']/g, `from "${relDepth}__bf_cloudflare_workers.mjs"`)
      // Strip sourceMappingURL comments to keep compile clean
      code = code.replace(/\/\/# sourceMappingURL=.*$/gm, "")
      fs.writeFileSync(targetPath, code, "utf8")
      rewrittenNames.add(fileName)
    } else if (fileName.endsWith(".html") || fileName.endsWith(".txt")) {
      // Wrangler uploads text/data assets as synthetic modules
      fs.writeFileSync(
        targetPath + ".mjs",
        `export default ${JSON.stringify(part.data.toString("utf8"))};\n`,
        "utf8"
      )
    } else {
      fs.writeFileSync(targetPath, part.data)
    }
  }

  // Unique entry filename per deploy version ensures a distinct BEAM module atom so
  // re-deployments load cleanly alongside/replacing previous versions with zero conflicts!
  const versionedEntryBase = `bf_entry_${safeName}_v${options.version}_${nonce}`
  const versionedEntryName = `${versionedEntryBase}.mjs`
  const versionedEntryPath = path.join(srcDir, versionedEntryName)
  fs.writeFileSync(
    versionedEntryPath,
    `export * from "./${mainModuleName}";\nexport { default } from "./${mainModuleName}";\n`,
    "utf8"
  )

  // Compile uploaded ES module bundle -> genuine OTP 29 .beam bytecode via `tsbeam build`!
  execFileSync("tsbeam", ["build", versionedEntryPath, "-o", beamDir], {
    env: process.env,
    stdio: "pipe"
  })

  const beamFileNames = fs.readdirSync(beamDir).filter((f) => f.endsWith(".beam"))
  const beamFiles = beamFileNames.map((name) => ({
    name,
    bytesBase64: fs.readFileSync(path.join(beamDir, name)).toString("base64")
  }))

  // Atomically hot-load compiled .beam modules into the running BEAM VM!
  const reloadRes = RawHotReload.upgradeFromDir(beamDir)
  const entryModAtom = reloadRes.upgradedModules.find((m) => m.includes(versionedEntryBase))
  if (!entryModAtom) {
    throw new Error(`Failed to locate compiled entry module atom in ${reloadRes.upgradedModules.join(", ")}`)
  }

  // Dynamically import the freshly hot-loaded BEAM module via tsbeam's module atom resolver!
  const modExports: Record<string, any> = await import(entryModAtom)
  const worker: WorkerHandler<any> = modExports.default
  if (!worker || typeof worker.fetch !== "function") {
    throw new Error(`Deployed script '${options.scriptName}' default export must implement fetch(request, env, ctx)`)
  }

  const durableObjects: Array<DurableObjectBindingConfig> = []
  const vars: Record<string, unknown> = {}
  const bindings: Array<any> = Array.isArray(options.metadata.bindings) ? options.metadata.bindings : []

  for (const b of bindings) {
    if (b.type === "durable_object_namespace" && b.name && b.class_name) {
      const ctor = modExports[b.class_name]
      if (typeof ctor !== "function") {
        throw new Error(
          `Durable Object class '${b.class_name}' (binding '${b.name}') was not exported by '${options.scriptName}'`
        )
      }
      durableObjects.push({
        name: b.name,
        className: b.class_name,
        constructor: ctor
      })
    } else if (b.type === "plain_text" && b.name) {
      vars[b.name] = b.text
    } else if (b.type === "json" && b.name) {
      vars[b.name] = b.json
    }
  }

  return {
    scriptName: options.scriptName,
    version: options.version,
    etag: crypto.createHash("sha256").update(JSON.stringify(beamFileNames) + nonce).digest("hex").slice(0, 32),
    deploymentId: crypto.randomUUID(),
    mainModule: mainModuleName,
    worker,
    durableObjects,
    vars,
    beamDir,
    beamFiles,
    entryModAtom,
    deployedAt: Date.now()
  }
}

// ===========================================================================
// Cloudflare Workers v4 API Handler (for `CLOUDFLARE_API_BASE_URL=... wrangler deploy`)
// ===========================================================================

const jsonResponse = (status: number, body: unknown): Response =>
  new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" }
  })

const ok = (result: unknown) =>
  jsonResponse(200, { success: true, errors: [], messages: [], result })

const errResp = (status: number, code: number, message: string) =>
  jsonResponse(status, { success: false, errors: [{ code, message }], messages: [], result: null })

export const handleWranglerApiRequest = async (
  method: string,
  pathname: string,
  contentType: string,
  body: Buffer | null,
  callbacks: WranglerDeployCallbacks
): Promise<Response | null> => {
  // Match `/client/v4/accounts/:accountId/workers/...` (or `/accounts/:accountId/workers/...`)
  const normalized = pathname.startsWith("/client/v4") ? pathname.slice("/client/v4".length) : pathname
  const m = normalized.match(/^\/accounts\/[^/]+\/workers\/(.*)$/)
  if (!m) return null
  const sub = m[1]

  // GET /workers/subdomain
  if (method === "GET" && sub === "subdomain") {
    return ok({ subdomain: "beamflare" })
  }

  // GET /workers/services/:name
  const svcMatch = sub.match(/^services\/([^/]+)$/)
  if (method === "GET" && svcMatch) {
    const name = decodeURIComponent(svcMatch[1])
    const existing = callbacks.getDeployed(name)
    if (!existing) {
      return errResp(404, 10090, "workers.api.error.service_not_found")
    }
    return ok({
      id: name,
      default_environment: {
        environment: "production",
        script: {
          id: name,
          etag: existing.etag,
          handlers: ["fetch"],
          modified_on: new Date(existing.deployedAt).toISOString()
        }
      }
    })
  }

  // GET /workers/workers/:name  (wrangler 4.x post-upload check)
  const workerInfoMatch = sub.match(/^workers\/([^/]+)$/)
  if (method === "GET" && workerInfoMatch) {
    const name = decodeURIComponent(workerInfoMatch[1])
    return ok({
      id: name,
      name,
      subdomain: { enabled: true, previews_enabled: false }
    })
  }

  // GET /workers/scripts/:name/secrets
  if (method === "GET" && /^scripts\/[^/]+\/secrets$/.test(sub)) {
    return ok([])
  }

  // GET /workers/scripts/:name/schedules
  if (method === "GET" && /^scripts\/[^/]+\/schedules$/.test(sub)) {
    return ok({ schedules: [] })
  }

  // GET /workers/scripts/:name/deployments
  if (method === "GET" && /^scripts\/[^/]+\/deployments$/.test(sub)) {
    return ok({ deployments: [] })
  }

  // GET /workers/scripts/:name/settings
  const settingsMatch = sub.match(/^scripts\/([^/]+)\/settings$/)
  if (method === "GET" && settingsMatch) {
    const name = decodeURIComponent(settingsMatch[1])
    const existing = callbacks.getDeployed(name)
    if (!existing) {
      return errResp(404, 10007, "workers.api.error.script_not_found")
    }
    return ok({ bindings: [] })
  }

  // GET|POST /workers/scripts/:name/subdomain
  if (/^scripts\/[^/]+\/subdomain$/.test(sub)) {
    return ok({ enabled: true, previews_enabled: false })
  }

  // POST /workers/scripts/:name/tails  (official `wrangler tail` session creation!)
  const createTailMatch = sub.match(/^scripts\/([^/]+)\/tails$/)
  if (method === "POST" && createTailMatch) {
    const scriptName = decodeURIComponent(createTailMatch[1])
    const tailId = `tail-${crypto.randomBytes(8).toString("hex")}`
    const url = callbacks.getTailWsUrl(tailId, scriptName)
    return ok({
      id: tailId,
      url,
      expires_at: new Date(Date.now() + 6 * 3600 * 1000).toISOString()
    })
  }

  // DELETE /workers/scripts/:name/tails/:tailId  (official `wrangler tail` cleanup!)
  if (method === "DELETE" && /^scripts\/[^/]+\/tails\/[^/]+$/.test(sub)) {
    return ok(null)
  }

  // GET /workers/scripts/:name/routes
  if (/^scripts\/[^/]+\/routes$/.test(sub)) {
    return ok([])
  }

  // PUT /workers/scripts/:name  -> ACTUAL LIVE DEPLOYMENT TO BEAM!!
  const uploadMatch = sub.match(/^scripts\/([^/]+)$/)
  if (method === "PUT" && uploadMatch) {
    const scriptName = decodeURIComponent(uploadMatch[1])
    const t0 = Date.now()
    try {
      if (!body || body.length === 0) {
        return errResp(400, 10001, "Empty upload payload")
      }
      const parts = parseMultipartFormData(body, contentType)
      const metaPart = parts.find((p) => p.name === "metadata")
      if (!metaPart) {
        return errResp(400, 10001, "Missing metadata part in multipart upload")
      }
      const metadata = JSON.parse(metaPart.data.toString("utf8"))
      const prev = callbacks.getDeployed(scriptName)
      const version = prev ? prev.version + 1 : 1

      const record = await compileAndLoadUploadedWorker({
        scriptName,
        version,
        metadata,
        moduleParts: parts
      })

      await callbacks.onDeployed(record)

      const startupMs = Math.max(1, Date.now() - t0)
      console.log(
        `[beamflare] wrangler deploy '${scriptName}' v${version} -> compiled ${record.beamFiles.length} .beam module(s) & hot-loaded in ${startupMs}ms (DOs: ${record.durableObjects.map((d) => `${d.name}:${d.className}`).join(", ") || "none"})`
      )

      return ok({
        id: scriptName,
        etag: record.etag,
        deployment_id: record.deploymentId,
        startup_time_ms: startupMs,
        handlers: ["fetch"]
      })
    } catch (err: any) {
      console.error(`[beamflare] wrangler deploy '${scriptName}' failed:`, err)
      return errResp(500, 10021, err?.message || String(err))
    }
  }

  // Catch-all for auxiliary wrangler endpoints (tags, versions, etc.)
  return ok({})
}
