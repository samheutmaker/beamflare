import crypto from "node:crypto"
import fs from "node:fs"
import path from "node:path"

export interface AssetManifestEntry {
  readonly hash: string
  readonly size: number
}

export interface AssetsConfig {
  readonly html_handling?: "auto-trailing-slash" | "force-trailing-slash" | "drop-trailing-slash" | "none" | string
  readonly not_found_handling?: "none" | "single-page-application" | "404-page" | string
  readonly run_worker_first?: boolean | ReadonlyArray<string>
  readonly compatibility_date?: string
  readonly compatibility_flags?: ReadonlyArray<string>
}

export interface ScriptAssetsBundle {
  readonly scriptName: string
  readonly manifest: Record<string, AssetManifestEntry>
  readonly config: AssetsConfig
}

export interface AssetsSyncPayload {
  readonly scriptName: string
  readonly manifest: Record<string, AssetManifestEntry>
  readonly config: AssetsConfig
  readonly blobs: ReadonlyArray<{ readonly hash: string; readonly bytesBase64: string }>
}

interface PendingUploadSession {
  readonly scriptName: string
  readonly manifest: Record<string, AssetManifestEntry>
  readonly neededHashes: Set<string>
  readonly completionJwt: string
  readonly createdAt: number
}

const MIME_TYPES: Record<string, string> = {
  ".html": "text/html; charset=utf-8",
  ".htm": "text/html; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".mjs": "text/javascript; charset=utf-8",
  ".cjs": "text/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".json": "application/json",
  ".map": "application/json",
  ".svg": "image/svg+xml",
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".gif": "image/gif",
  ".webp": "image/webp",
  ".avif": "image/avif",
  ".ico": "image/x-icon",
  ".woff": "font/woff",
  ".woff2": "font/woff2",
  ".ttf": "font/ttf",
  ".otf": "font/otf",
  ".eot": "application/vnd.ms-fontobject",
  ".txt": "text/plain; charset=utf-8",
  ".md": "text/markdown; charset=utf-8",
  ".xml": "application/xml; charset=utf-8",
  ".wasm": "application/wasm",
  ".pdf": "application/pdf",
  ".mp4": "video/mp4",
  ".webm": "video/webm",
  ".mp3": "audio/mpeg",
  ".webmanifest": "application/manifest+json"
}

const contentTypeForPath = (assetPath: string): string => {
  const ext = path.extname(assetPath).toLowerCase()
  return MIME_TYPES[ext] || "application/octet-stream"
}

const matchesGlobRule = (rule: string, pathname: string): boolean => {
  try {
    const escaped = rule
      .replace(/[.+?^${}()|[\]\\]/g, "\\$&")
      .replace(/\*/g, ".*")
    return new RegExp(`^${escaped}$`).test(pathname)
  } catch {
    return false
  }
}

const decodeAssetPath = (pathname: string): string =>
  pathname
    .split("/")
    .map((segment) => {
      try {
        return decodeURIComponent(segment)
      } catch {
        return segment
      }
    })
    .join("/")
    .replace(/\/+/g, "/")

const encodeAssetPath = (pathname: string): string =>
  pathname
    .split("/")
    .map((segment) => {
      try {
        return encodeURIComponent(segment)
      } catch {
        return segment
      }
    })
    .join("/")

const navigationPrefersAssetServing = (config: AssetsConfig): boolean => {
  const flags = config.compatibility_flags ?? []
  if (flags.includes("assets_navigation_prefers_asset_serving")) return true
  if (flags.includes("assets_navigation_has_no_effect")) return false
  const date = config.compatibility_date ?? "2021-11-02"
  return date >= "2025-04-01"
}

interface AssetIntent {
  readonly asset?: {
    readonly path: string
    readonly entry: AssetManifestEntry
    readonly status: number
  }
  readonly redirect?: string
}

export class AssetsStore {
  private readonly blobs = new Map<string, Buffer>()
  private cachedBlobBytes = 0
  private readonly maxCachedBlobBytes = 16 * 1024 * 1024
  private readonly scripts = new Map<string, ScriptAssetsBundle>()
  private readonly uploadSessions = new Map<string, PendingUploadSession>() // uploadJwt -> session
  private readonly completionSessions = new Map<string, PendingUploadSession>() // completionJwt -> session
  private readonly blobsDir: string | null
  private readonly scriptsDir: string | null

  constructor(dataDir: string) {
    if (dataDir !== ":memory:") {
      this.blobsDir = path.join(dataDir, "assets", "blobs")
      this.scriptsDir = path.join(dataDir, "assets", "scripts")
      fs.mkdirSync(this.blobsDir, { recursive: true })
      fs.mkdirSync(this.scriptsDir, { recursive: true })
      this.loadFromDisk()
    } else {
      this.blobsDir = null
      this.scriptsDir = null
    }
  }

  private loadFromDisk(): void {
    if (!this.scriptsDir || !this.blobsDir) return
    try {
      for (const file of fs.readdirSync(this.scriptsDir)) {
        if (!file.endsWith(".json")) continue
        try {
          const bundle = JSON.parse(fs.readFileSync(path.join(this.scriptsDir, file), "utf8")) as ScriptAssetsBundle
          if (bundle?.scriptName && bundle?.manifest) {
            this.scripts.set(bundle.scriptName, bundle)
          }
        } catch {}
      }
    } catch {}
  }

  hasBlob(hash: string): boolean {
    if (this.blobs.has(hash)) return true
    if (this.blobsDir) {
      const p = path.join(this.blobsDir, hash.replace(/[^a-zA-Z0-9_-]/g, "_"))
      if (fs.existsSync(p)) return true
    }
    return false
  }

  private cacheBlobInMemory(hash: string, buf: Buffer): void {
    if (!this.blobsDir) {
      // `:memory:` mode must keep all blobs in RAM
      this.blobs.set(hash, buf)
      return
    }
    if (buf.length > 2 * 1024 * 1024) return
    const prev = this.blobs.get(hash)
    if (prev) {
      this.cachedBlobBytes -= prev.length
      this.blobs.delete(hash)
    }
    while (this.cachedBlobBytes + buf.length > this.maxCachedBlobBytes && this.blobs.size > 0) {
      const oldestKey = this.blobs.keys().next().value
      if (oldestKey === undefined) break
      const oldestBuf = this.blobs.get(oldestKey)
      this.blobs.delete(oldestKey)
      if (oldestBuf) this.cachedBlobBytes -= oldestBuf.length
    }
    this.blobs.set(hash, buf)
    this.cachedBlobBytes += buf.length
  }

  getBlob(hash: string): Buffer | undefined {
    const cached = this.blobs.get(hash)
    if (cached) {
      if (this.blobsDir) {
        this.blobs.delete(hash)
        this.blobs.set(hash, cached)
      }
      return cached
    }
    if (this.blobsDir) {
      const p = path.join(this.blobsDir, hash.replace(/[^a-zA-Z0-9_-]/g, "_"))
      if (fs.existsSync(p)) {
        const buf = fs.readFileSync(p)
        this.cacheBlobInMemory(hash, buf)
        return buf
      }
    }
    return undefined
  }

  putBlob(hash: string, data: Buffer): void {
    if (this.blobsDir) {
      const safe = hash.replace(/[^a-zA-Z0-9_-]/g, "_")
      const p = path.join(this.blobsDir, safe)
      if (!fs.existsSync(p)) {
        fs.writeFileSync(p, data)
      }
      this.cacheBlobInMemory(hash, data)
      return
    }
    this.blobs.set(hash, data)
  }

  isValidUploadJwt(jwt: string): boolean {
    return this.uploadSessions.has(jwt)
  }

  /**
   * Step 1 of Wrangler Workers Assets upload:
   * `POST /accounts/:id/workers/scripts/:name/assets-upload-session`
   */
  createUploadSession(
    scriptName: string,
    manifest: Record<string, AssetManifestEntry>
  ): { readonly jwt: string; readonly buckets: ReadonlyArray<ReadonlyArray<string>> } {
    const uniqueHashes = new Set<string>()
    for (const entry of Object.values(manifest)) {
      if (entry?.hash) uniqueHashes.add(entry.hash)
    }

    const missing: Array<string> = []
    for (const h of uniqueHashes) {
      if (!this.hasBlob(h)) missing.push(h)
    }

    const uploadJwt = `bf_au_${crypto.randomBytes(20).toString("hex")}`
    const completionJwt = `bf_ac_${crypto.randomBytes(20).toString("hex")}`
    const session: PendingUploadSession = {
      scriptName,
      manifest,
      neededHashes: new Set(missing),
      completionJwt,
      createdAt: Date.now()
    }
    this.completionSessions.set(completionJwt, session)

    if (missing.length === 0) {
      return { jwt: completionJwt, buckets: [] }
    }

    this.uploadSessions.set(uploadJwt, session)
    const buckets: Array<Array<string>> = []
    const BUCKET_SIZE = 50
    for (let i = 0; i < missing.length; i += BUCKET_SIZE) {
      buckets.push(missing.slice(i, i + BUCKET_SIZE))
    }
    return { jwt: uploadJwt, buckets }
  }

  /**
   * Step 2 of Wrangler Workers Assets upload:
   * `POST /accounts/:id/workers/assets/upload?base64=true`
   */
  receiveUploadBucket(
    uploadJwt: string,
    items: ReadonlyArray<{ readonly hash: string; readonly data: Buffer }>,
    isBase64: boolean
  ): { readonly jwt: string | null } {
    const session = this.uploadSessions.get(uploadJwt)
    for (const item of items) {
      const raw = isBase64 ? Buffer.from(item.data.toString("utf8").trim(), "base64") : item.data
      this.putBlob(item.hash, raw)
      session?.neededHashes.delete(item.hash)
    }
    if (!session) {
      return { jwt: null }
    }
    // Verify completion against persisted blobs (race-free under concurrent multi-bucket uploads!)
    let allPresent = true
    for (const entry of Object.values(session.manifest)) {
      if (entry?.hash && !this.hasBlob(entry.hash)) {
        allPresent = false
        break
      }
    }
    if (allPresent) {
      return { jwt: session.completionJwt }
    }
    return { jwt: null }
  }

  /**
   * Step 3 (during `PUT /scripts/:name` or `POST /scripts/:name/versions`):
   * Bind finalized manifest + config to `scriptName` and persist to disk.
   */
  finalizeForScript(
    scriptName: string,
    completionJwt: string,
    config?: AssetsConfig
  ): AssetsSyncPayload | null {
    const session = this.completionSessions.get(completionJwt)
    if (!session) return null
    this.completionSessions.delete(completionJwt)
    const bundle: ScriptAssetsBundle = {
      scriptName,
      manifest: session.manifest,
      config: config ?? {}
    }
    this.saveBundle(bundle)
    return this.buildSyncPayload(bundle)
  }

  applySyncPayload(payload: AssetsSyncPayload): void {
    for (const b of payload.blobs) {
      this.putBlob(b.hash, Buffer.from(b.bytesBase64, "base64"))
    }
    this.saveBundle({
      scriptName: payload.scriptName,
      manifest: payload.manifest,
      config: payload.config
    })
  }

  private saveBundle(bundle: ScriptAssetsBundle): void {
    this.scripts.set(bundle.scriptName, bundle)
    if (this.scriptsDir) {
      const safe = bundle.scriptName.replace(/[^a-zA-Z0-9._-]/g, "_")
      const p = path.join(this.scriptsDir, `${safe}.json`)
      const tmp = `${p}.tmp.${Date.now()}`
      fs.writeFileSync(tmp, JSON.stringify(bundle), "utf8")
      fs.renameSync(tmp, p)
    }
  }

  getSyncPayload(scriptName: string): AssetsSyncPayload | undefined {
    const bundle = this.scripts.get(scriptName)
    return bundle ? this.buildSyncPayload(bundle) : undefined
  }

  listAllSyncPayloads(): ReadonlyArray<AssetsSyncPayload> {
    return [...this.scripts.values()].map((b) => this.buildSyncPayload(b))
  }

  private buildSyncPayload(bundle: ScriptAssetsBundle): AssetsSyncPayload {
    const seen = new Set<string>()
    const blobs: Array<{ readonly hash: string; readonly bytesBase64: string }> = []
    for (const entry of Object.values(bundle.manifest)) {
      if (!entry?.hash || seen.has(entry.hash)) continue
      seen.add(entry.hash)
      const buf = this.getBlob(entry.hash)
      if (buf) blobs.push({ hash: entry.hash, bytesBase64: buf.toString("base64") })
    }
    return {
      scriptName: bundle.scriptName,
      manifest: bundle.manifest,
      config: bundle.config,
      blobs
    }
  }

  getScriptBundle(scriptName: string): ScriptAssetsBundle | undefined {
    return this.scripts.get(scriptName)
  }

  /**
   * Determines whether the Worker should run before static asset lookup for `pathname`.
   */
  shouldRunWorkerFirst(scriptName: string, pathname: string): boolean {
    const bundle = this.scripts.get(scriptName)
    if (!bundle) return true
    const rwf = bundle.config.run_worker_first
    if (rwf === true) return true
    if (!rwf || !Array.isArray(rwf) || rwf.length === 0) return false
    const assetRules: Array<string> = []
    const userRules: Array<string> = []
    for (const rawRule of rwf) {
      const rule = String(rawRule)
      if (rule.startsWith("!/")) assetRules.push(rule.slice(1))
      else if (rule.startsWith("/")) userRules.push(rule)
    }
    if (assetRules.some((rule) => matchesGlobRule(rule, pathname))) return false
    return userRules.some((rule) => matchesGlobRule(rule, pathname))
  }

  private computeIntent(
    pathname: string,
    config: AssetsConfig,
    manifest: Record<string, AssetManifestEntry>,
    skipRedirects: boolean
  ): AssetIntent | null {
    const exists = (p: string): AssetManifestEntry | undefined => manifest[p]
    const mkAsset = (p: string, status = 200): AssetIntent | null => {
      const entry = exists(p)
      return entry ? { asset: { path: p, entry, status } } : null
    }
    const safeRedirect = (file: string, destination: string, skip: boolean): AssetIntent | null => {
      if (skip) return null
      if (!exists(destination)) {
        const intent = this.computeIntent(destination, config, manifest, true)
        const fileEntry = exists(file)
        if (intent?.asset && fileEntry && intent.asset.entry.hash === fileEntry.hash) {
          return { redirect: destination }
        }
      }
      return null
    }
    const notFound = (p: string): AssetIntent | null => {
      const nfh = config.not_found_handling ?? "none"
      if (nfh === "single-page-application") {
        const idx = exists("/index.html")
        return idx ? { asset: { path: "/index.html", entry: idx, status: 200 } } : null
      }
      if (nfh === "404-page") {
        let cwd = p
        while (cwd) {
          cwd = cwd.slice(0, cwd.lastIndexOf("/"))
          const page = exists(`${cwd}/404.html`)
          if (page) return { asset: { path: `${cwd}/404.html`, entry: page, status: 404 } }
        }
        return null
      }
      return null
    }

    const htmlHandling = config.html_handling ?? "auto-trailing-slash"
    const exact = exists(pathname)

    if (htmlHandling === "auto-trailing-slash") {
      if (pathname.endsWith("/index")) {
        if (exact) return mkAsset(pathname)
        let r = safeRedirect(`${pathname}.html`, pathname.slice(0, -5), skipRedirects)
        if (r) return r
        r = safeRedirect(`${pathname.slice(0, -6)}.html`, pathname.slice(0, -6), skipRedirects)
        if (r) return r
      } else if (pathname.endsWith("/index.html")) {
        let r = safeRedirect(pathname, pathname.slice(0, -10), skipRedirects)
        if (r) return r
        r = safeRedirect(`${pathname.slice(0, -11)}.html`, pathname.slice(0, -11), skipRedirects)
        if (r) return r
      } else if (pathname.endsWith("/")) {
        const idx = mkAsset(`${pathname}index.html`)
        if (idx) return idx
        const r = safeRedirect(`${pathname.slice(0, -1)}.html`, pathname.slice(0, -1), skipRedirects)
        if (r) return r
      } else if (pathname.endsWith(".html")) {
        let r = safeRedirect(pathname, pathname.slice(0, -5), skipRedirects)
        if (r) return r
        r = safeRedirect(`${pathname.slice(0, -5)}/index.html`, `${pathname.slice(0, -5)}/`, skipRedirects)
        if (r) return r
      }
      if (exact) return mkAsset(pathname)
      const htmlFile = mkAsset(`${pathname}.html`)
      if (htmlFile) return htmlFile
      const r = safeRedirect(`${pathname}/index.html`, `${pathname}/`, skipRedirects)
      if (r) return r
      return notFound(pathname)
    }

    if (htmlHandling === "force-trailing-slash") {
      if (pathname.endsWith("/index")) {
        if (exact) return mkAsset(pathname)
        let r = safeRedirect(`${pathname}.html`, pathname.slice(0, -5), skipRedirects)
        if (r) return r
        r = safeRedirect(`${pathname.slice(0, -6)}.html`, pathname.slice(0, -5), skipRedirects)
        if (r) return r
      } else if (pathname.endsWith("/index.html")) {
        let r = safeRedirect(pathname, pathname.slice(0, -10), skipRedirects)
        if (r) return r
        r = safeRedirect(`${pathname.slice(0, -11)}.html`, pathname.slice(0, -10), skipRedirects)
        if (r) return r
      } else if (pathname.endsWith("/")) {
        const idx = mkAsset(`${pathname}index.html`)
        if (idx) return idx
        const htmlFile = mkAsset(`${pathname.slice(0, -1)}.html`)
        if (htmlFile) return htmlFile
      } else if (pathname.endsWith(".html")) {
        let r = safeRedirect(pathname, `${pathname.slice(0, -5)}/`, skipRedirects)
        if (r) return r
        if (exact) return mkAsset(pathname)
        r = safeRedirect(`${pathname.slice(0, -5)}/index.html`, `${pathname.slice(0, -5)}/`, skipRedirects)
        if (r) return r
      }
      if (exact) return mkAsset(pathname)
      const r1 = safeRedirect(`${pathname}.html`, `${pathname}/`, skipRedirects)
      if (r1) return r1
      const r2 = safeRedirect(`${pathname}/index.html`, `${pathname}/`, skipRedirects)
      if (r2) return r2
      return notFound(pathname)
    }

    if (htmlHandling === "drop-trailing-slash") {
      if (pathname.endsWith("/index")) {
        if (exact) return mkAsset(pathname)
        if (pathname === "/index") {
          const r = safeRedirect("/index.html", "/", skipRedirects)
          if (r) return r
        } else {
          let r = safeRedirect(`${pathname.slice(0, -6)}.html`, pathname.slice(0, -6), skipRedirects)
          if (r) return r
          r = safeRedirect(`${pathname}.html`, pathname.slice(0, -6), skipRedirects)
          if (r) return r
        }
      } else if (pathname.endsWith("/index.html")) {
        if (pathname === "/index.html") {
          const r = safeRedirect("/index.html", "/", skipRedirects)
          if (r) return r
        } else {
          let r = safeRedirect(pathname, pathname.slice(0, -11), skipRedirects)
          if (r) return r
          if (exact) return mkAsset(pathname)
          r = safeRedirect(`${pathname.slice(0, -11)}.html`, pathname.slice(0, -11), skipRedirects)
          if (r) return r
        }
      } else if (pathname.endsWith("/")) {
        if (pathname === "/") {
          const idx = mkAsset("/index.html")
          if (idx) return idx
        } else {
          let r = safeRedirect(`${pathname.slice(0, -1)}.html`, pathname.slice(0, -1), skipRedirects)
          if (r) return r
          r = safeRedirect(`${pathname.slice(0, -1)}/index.html`, pathname.slice(0, -1), skipRedirects)
          if (r) return r
        }
      } else if (pathname.endsWith(".html")) {
        let r = safeRedirect(pathname, pathname.slice(0, -5), skipRedirects)
        if (r) return r
        r = safeRedirect(`${pathname.slice(0, -5)}/index.html`, pathname.slice(0, -5), skipRedirects)
        if (r) return r
      }
      if (exact) return mkAsset(pathname)
      const htmlFile = mkAsset(`${pathname}.html`)
      if (htmlFile) return htmlFile
      const idxFile = mkAsset(`${pathname}/index.html`)
      if (idxFile) return idxFile
      return notFound(pathname)
    }

    // html_handling === "none"
    if (exact) return mkAsset(pathname)
    return notFound(pathname)
  }

  private serveIntent(
    bundle: ScriptAssetsBundle,
    request: Request,
    rawPathname: string,
    decodedPathname: string,
    search: string,
    effectiveNotFoundHandling: string | undefined
  ): Response | null {
    const config: AssetsConfig = {
      ...bundle.config,
      not_found_handling: effectiveNotFoundHandling ?? bundle.config.not_found_handling ?? "none"
    }
    const intent = this.computeIntent(decodedPathname, config, bundle.manifest, false)
    if (!intent) return null

    const decodedDestination = intent.redirect ?? decodedPathname
    const encodedDestination = encodeAssetPath(decodedDestination)
    if ((encodedDestination !== rawPathname && intent.asset) || intent.redirect) {
      return new Response(null, {
        status: 307,
        statusText: "Temporary Redirect",
        headers: { location: `${encodedDestination}${search}` }
      })
    }
    if (!intent.asset) return null

    const { entry, status, path: matchedPath } = intent.asset
    const bytes = this.getBlob(entry.hash)
    if (!bytes) return null

    const method = (request.method || "GET").toUpperCase()
    const etag = `"${entry.hash}"`
    const ct = contentTypeForPath(matchedPath)
    const isImmutable =
      matchedPath.startsWith("/_next/static/") ||
      matchedPath.startsWith("/assets/") ||
      /\.[a-f0-9]{8,}\.(js|css|woff2?|png|svg|webp)$/i.test(matchedPath)
    const cacheControl = isImmutable
      ? "public, max-age=31536000, immutable"
      : ct.startsWith("text/html")
      ? "public, max-age=0, must-revalidate"
      : "public, max-age=3600"

    const ifNoneMatch = request.headers.get("if-none-match") || ""
    if (ifNoneMatch === etag || ifNoneMatch === `W/${etag}`) {
      return new Response(null, {
        status: 304,
        statusText: "Not Modified",
        headers: {
          "content-type": ct,
          etag,
          "cache-control": cacheControl
        }
      })
    }

    return new Response(method === "HEAD" ? null : new Uint8Array(bytes), {
      status,
      headers: {
        "content-type": ct,
        "content-length": String(bytes.length),
        etag,
        "cache-control": cacheControl
      }
    })
  }

  /**
   * Attempts to match and serve a static asset for `scriptName` (asset-worker semantics).
   * Returns `null` when no asset matches (caller should fall through to Worker or return 404).
   */
  matchAsset(
    scriptName: string,
    request: Request,
    options?: { readonly allowNotFoundFallback?: boolean }
  ): Response | null {
    const bundle = this.scripts.get(scriptName)
    if (!bundle) return null
    const method = (request.method || "GET").toUpperCase()
    if (method !== "GET" && method !== "HEAD") return null

    const url = new URL(request.url)
    const rawPathname = url.pathname
    const decodedPathname = decodeAssetPath(rawPathname)
    const nfh =
      options?.allowNotFoundFallback === false
        ? "none"
        : bundle.config.not_found_handling ?? "none"
    return this.serveIntent(bundle, request, rawPathname, decodedPathname, url.search, nfh)
  }

  /**
   * Router-level assets parity (`run_worker_first`, `html_handling`, `not_found_handling`,
   * `Sec-Fetch-Mode: navigate` compatibility). Mirrors workerd's router-worker + asset-worker:
   * returns a Response when assets should handle the request, or `null` when the Worker should run.
   */
  tryServe(scriptName: string, request: Request): Response | null {
    const bundle = this.scripts.get(scriptName)
    if (!bundle) return null
    const method = (request.method || "GET").toUpperCase()
    if (method !== "GET" && method !== "HEAD") return null

    const url = new URL(request.url)
    const pathname = url.pathname
    const decodedPathname = decodeAssetPath(pathname)
    const config = bundle.config
    const rwf = config.run_worker_first

    if (Array.isArray(rwf)) {
      // Static routing (`run_worker_first` glob array): !assets rules win, then worker rules.
      const assetRules: Array<string> = []
      const userRules: Array<string> = []
      for (const rawRule of rwf) {
        const rule = String(rawRule)
        if (rule.startsWith("!/")) assetRules.push(rule.slice(1))
        else if (rule.startsWith("/")) userRules.push(rule)
      }
      if (assetRules.some((rule) => matchesGlobRule(rule, pathname))) {
        const hit = this.serveIntent(
          bundle,
          request,
          pathname,
          decodedPathname,
          url.search,
          config.not_found_handling ?? "none"
        )
        return hit ?? new Response(null, { status: 404, statusText: "Not Found" })
      }
      if (userRules.some((rule) => matchesGlobRule(rule, pathname))) {
        return null
      }
      // `has_static_routing` makes not_found_handling apply regardless of Sec-Fetch-Mode.
      return this.serveIntent(
        bundle,
        request,
        pathname,
        decodedPathname,
        url.search,
        config.not_found_handling ?? "none"
      )
    }

    if (rwf === true) return null

    const isNav =
      navigationPrefersAssetServing(config) && request.headers.get("sec-fetch-mode") === "navigate"
    const nfh = isNav ? config.not_found_handling ?? "none" : "none"
    return this.serveIntent(bundle, request, pathname, decodedPathname, url.search, nfh)
  }

  /**
   * Creates the Cloudflare `env.ASSETS` Fetcher binding (`env.ASSETS.fetch(req)`).
   */
  createBinding(scriptName: string): {
    fetch(requestOrUrl: Request | URL | string, init?: RequestInit): Promise<Response>
  } {
    return {
      fetch: async (requestOrUrl: Request | URL | string, init?: RequestInit): Promise<Response> => {
        const req =
          requestOrUrl instanceof Request
            ? init
              ? new Request(requestOrUrl, init)
              : requestOrUrl
            : new Request(
                requestOrUrl instanceof URL ? requestOrUrl.toString() : String(requestOrUrl),
                init
              )
        const hit = this.matchAsset(scriptName, req, { allowNotFoundFallback: true })
        if (hit) return hit
        return new Response(null, { status: 404, statusText: "Not Found" })
      }
    }
  }
}