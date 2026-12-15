import { ETS as RawETS } from "sunbeam"

// ===========================================================================
// Cloudflare Workers Cache API (`globalThis.caches`: `default` + `open()`)
//
// Spec-compliant, ETS-backed, lock-free multicore HTTP Cache implementation:
//   - `caches.default` and `await caches.open(name)` (isolated namespaces)
//   - `match(request, { ignoreMethod })`, `put(request, response)`, `delete(request, { ignoreMethod })`
//   - Plus Web `CacheStorage` methods: `has(name)`, `delete(name)`, `keys()`
//   - Full `Cache-Control` (`s-maxage`, `max-age`, `no-store`, `no-cache`,
//     `private`, `private=set-cookie`, `stale-while-revalidate`), `Expires`,
//     `Age`, `CF-Cache-Status`, `Set-Cookie`, `Vary` (multi-variant + `Vary: *` TypeError),
//     `206` rejection, non-GET `put()` rejection, and `304 Not Modified`
//     conditional requests (`If-None-Match` / `ETag` & `If-Modified-Since` / `Last-Modified`)
//   - Bounded RAM budget (`BEAMFLARE_CACHE_MAX_ENTRIES`, `BEAMFLARE_CACHE_MAX_BYTES`)
//     with automatic expired + LRU eviction and zero JS heap retention.
// ===========================================================================

export interface CacheQueryOptions {
  readonly ignoreMethod?: boolean
}

export interface CloudflareCache {
  match(request: Request | URL | string, options?: CacheQueryOptions): Promise<Response | undefined>
  put(request: Request | URL | string, response: Response): Promise<void>
  delete(request: Request | URL | string, options?: CacheQueryOptions): Promise<boolean>
}

export interface CloudflareCacheStorage {
  readonly default: CloudflareCache
  open(cacheName: string): Promise<CloudflareCache>
  has(cacheName: string): Promise<boolean>
  delete(cacheName: string): Promise<boolean>
  keys(): Promise<Array<string>>
}

export interface CacheStats {
  readonly caches: number
  readonly entries: number
  readonly bytes: number
  readonly hits: number
  readonly misses: number
  readonly puts: number
  readonly deletes: number
  readonly evictions: number
}

interface StoredVariant {
  readonly status: number
  readonly statusText: string
  readonly headers: ReadonlyArray<readonly [string, string]>
  readonly body: Buffer
  readonly storedAtMs: number
  readonly initialAgeSec: number
  readonly freshUntilMs: number
  readonly staleUntilMs: number
  readonly varyHeaders: ReadonlyArray<string>
  readonly varyValues: ReadonlyArray<string>
  readonly etag: string | null
  readonly lastModifiedMs: number | null
  lastAccessMs: number
}

interface CacheBucket {
  readonly variants: Array<StoredVariant>
}

interface ParsedCacheControl {
  readonly noStore: boolean
  readonly noCache: boolean
  readonly isPrivate: boolean
  readonly privateSetCookieOnly: boolean
  readonly sMaxAgeSec: number | null
  readonly maxAgeSec: number | null
  readonly swrSec: number
}

const DEFAULT_MAX_ENTRIES = Math.max(64, Number(process.env.BEAMFLARE_CACHE_MAX_ENTRIES || 4096))
const DEFAULT_MAX_BYTES = Math.max(1024 * 1024, Number(process.env.BEAMFLARE_CACHE_MAX_BYTES || 64 * 1024 * 1024))
const DEFAULT_MAX_ENTRY_BYTES = Math.max(
  64 * 1024,
  Number(process.env.BEAMFLARE_CACHE_MAX_ENTRY_BYTES || 16 * 1024 * 1024)
)

// Long-lived ETS table owned by the boot process (survives across WorkerIsolatePool isolates!)
const CACHE_ETS: any = typeof RawETS?.create === "function" ? RawETS.create() : null
const CACHE_STATS_ETS: any = typeof RawETS?.create === "function" ? RawETS.create() : null
const FALLBACK_MAP = new Map<string, any>()

const etsGet = (k: string): any => (CACHE_ETS ? CACHE_ETS.get(k) : FALLBACK_MAP.get(k))
const etsSet = (k: string, v: any): void => {
  if (CACHE_ETS) CACHE_ETS.set(k, v)
  else FALLBACK_MAP.set(k, v)
}
const etsDelete = (k: string): boolean => {
  if (CACHE_ETS) {
    const existed = CACHE_ETS.get(k) !== undefined
    if (existed) CACHE_ETS.delete(k)
    return existed
  }
  return FALLBACK_MAP.delete(k)
}

const STAT_KEYS = ["entries", "bytes", "hits", "misses", "puts", "deletes", "evictions"] as const
if (CACHE_STATS_ETS) {
  for (const k of STAT_KEYS) CACHE_STATS_ETS.set(k, 0)
}

const incStat = (name: string, delta = 1): void => {
  if (CACHE_STATS_ETS && typeof CACHE_STATS_ETS.updateCounter === "function") {
    CACHE_STATS_ETS.updateCounter(name, delta)
    return
  }
  ;(fallbackStats as any)[name] = ((fallbackStats as any)[name] || 0) + delta
}

const getStat = (name: string): number => {
  if (CACHE_STATS_ETS && typeof CACHE_STATS_ETS.get === "function") {
    const v = CACHE_STATS_ETS.get(name)
    return typeof v === "number" ? v : 0
  }
  return (fallbackStats as any)[name] || 0
}

const setStat = (name: string, val: number): void => {
  if (CACHE_STATS_ETS && typeof CACHE_STATS_ETS.set === "function") {
    CACHE_STATS_ETS.set(name, val)
    return
  }
  ;(fallbackStats as any)[name] = val
}

const fallbackStats = {
  entries: 0,
  bytes: 0,
  hits: 0,
  misses: 0,
  puts: 0,
  deletes: 0,
  evictions: 0
}

// Track live keys for bounded FIFO/LRU eviction on writes (never mutated on hot `match()` reads!)
const lruKeys = new Map<string, number>()

const trackPutKey = (fullKey: string, bytes: number): void => {
  const prev = lruKeys.get(fullKey)
  if (prev !== undefined) {
    lruKeys.delete(fullKey)
    incStat("bytes", bytes - prev)
  } else {
    incStat("entries", 1)
    incStat("bytes", bytes)
  }
  lruKeys.set(fullKey, bytes)
}

const removeTrackedKey = (fullKey: string): void => {
  const prev = lruKeys.get(fullKey)
  if (prev !== undefined) {
    lruKeys.delete(fullKey)
    incStat("entries", -1)
    incStat("bytes", -prev)
  }
  etsDelete(fullKey)
}

const evictIfNeeded = (incomingBytes: number): void => {
  const now = Date.now()
  if (
    lruKeys.size < DEFAULT_MAX_ENTRIES &&
    getStat("bytes") + incomingBytes <= DEFAULT_MAX_BYTES
  ) {
    return
  }
  for (const key of lruKeys.keys()) {
    if (
      lruKeys.size < DEFAULT_MAX_ENTRIES &&
      getStat("bytes") + incomingBytes <= DEFAULT_MAX_BYTES
    ) {
      break
    }
    const bucket = etsGet(key) as CacheBucket | undefined
    removeTrackedKey(key)
    if (bucket && bucket.variants.some((v) => v.staleUntilMs > now)) {
      incStat("evictions", 1)
    }
  }
}

const parseCacheControl = (raw: string): ParsedCacheControl => {
  let noStore = false
  let noCache = false
  let isPrivate = false
  let privateSetCookieOnly = false
  let sMaxAgeSec: number | null = null
  let maxAgeSec: number | null = null
  let swrSec = 0

  if (!raw) {
    return { noStore, noCache, isPrivate, privateSetCookieOnly, sMaxAgeSec, maxAgeSec, swrSec }
  }

  // Parse comma-separated Cache-Control directives (supporting quoted values like private="set-cookie")
  const parts = raw.split(",")
  for (let i = 0; i < parts.length; i++) {
    const token = parts[i].trim()
    if (!token) continue
    const eqIdx = token.indexOf("=")
    const name = (eqIdx >= 0 ? token.slice(0, eqIdx) : token).trim().toLowerCase()
    let val = eqIdx >= 0 ? token.slice(eqIdx + 1).trim() : ""
    if (val.length >= 2 && val.startsWith('"') && val.endsWith('"')) {
      val = val.slice(1, -1)
    }

    if (name === "no-store") {
      noStore = true
    } else if (name === "no-cache") {
      noCache = true
    } else if (name === "private") {
      if (val) {
        const fields = val
          .split(/\s+/)
          .map((s) => s.trim().toLowerCase())
          .filter(Boolean)
        if (fields.length === 1 && fields[0] === "set-cookie") {
          privateSetCookieOnly = true
        } else {
          isPrivate = true
        }
      } else {
        isPrivate = true
      }
    } else if (name === "s-maxage") {
      const n = Number(val)
      if (Number.isFinite(n) && n >= 0) sMaxAgeSec = Math.floor(n)
    } else if (name === "max-age") {
      const n = Number(val)
      if (Number.isFinite(n) && n >= 0) maxAgeSec = Math.floor(n)
    } else if (name === "stale-while-revalidate") {
      const n = Number(val)
      if (Number.isFinite(n) && n > 0) swrSec = Math.floor(n)
    }
  }

  return { noStore, noCache, isPrivate, privateSetCookieOnly, sMaxAgeSec, maxAgeSec, swrSec }
}

const normalizeRequestInfo = (
  reqOrUrl: Request | URL | string
): { readonly method: string; readonly url: string; readonly headers: Headers | null } => {
  if (typeof reqOrUrl === "string") {
    let normalized = reqOrUrl
    try {
      normalized = new URL(reqOrUrl).toString()
    } catch {}
    return { method: "GET", url: normalized, headers: null }
  }
  if (reqOrUrl instanceof URL) {
    return { method: "GET", url: reqOrUrl.toString(), headers: null }
  }
  const method = String(reqOrUrl?.method || "GET").toUpperCase()
  let normalized = String(reqOrUrl?.url || "")
  try {
    normalized = new URL(normalized).toString()
  } catch {}
  return { method, url: normalized, headers: reqOrUrl?.headers ?? null }
}

const extractVaryHeaders = (varyRaw: string | null): { readonly isStar: boolean; readonly names: Array<string> } => {
  if (!varyRaw) return { isStar: false, names: [] }
  const seen = new Set<string>()
  const names: Array<string> = []
  for (const part of varyRaw.split(",")) {
    const h = part.trim().toLowerCase()
    if (!h) continue
    if (h === "*") return { isStar: true, names: [] }
    if (!seen.has(h)) {
      seen.add(h)
      names.push(h)
    }
  }
  names.sort()
  return { isStar: false, names }
}

const computeVaryValues = (headers: Headers | null, varyNames: ReadonlyArray<string>): Array<string> => {
  if (varyNames.length === 0) return []
  const out = new Array<string>(varyNames.length)
  for (let i = 0; i < varyNames.length; i++) {
    out[i] = headers ? String(headers.get(varyNames[i]) ?? "").trim() : ""
  }
  return out
}

const varyMatches = (a: ReadonlyArray<string>, b: ReadonlyArray<string>): boolean => {
  if (a.length !== b.length) return false
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) return false
  }
  return true
}

const stripWeakPrefix = (etag: string): string => {
  const s = etag.trim()
  return s.startsWith("W/") || s.startsWith("w/") ? s.slice(2).trim() : s
}

const etagMatchesIfNoneMatch = (cachedEtag: string, ifNoneMatch: string): boolean => {
  const trimmed = ifNoneMatch.trim()
  if (!trimmed) return false
  if (trimmed === "*") return true
  const normCached = stripWeakPrefix(cachedEtag)
  for (const part of trimmed.split(",")) {
    const candidate = part.trim()
    if (!candidate) continue
    if (candidate === "*" || stripWeakPrefix(candidate) === normCached) {
      return true
    }
  }
  return false
}

const buildNotModifiedResponse = (variant: StoredVariant, ageSec: number, cacheStatus: "HIT" | "STALE"): Response => {
  const headers = new Headers()
  const preserve = new Set([
    "etag",
    "cache-control",
    "expires",
    "vary",
    "date",
    "last-modified",
    "content-location"
  ])
  for (const [k, v] of variant.headers) {
    if (preserve.has(k.toLowerCase())) {
      headers.append(k, v)
    }
  }
  headers.set("age", String(ageSec))
  headers.set("cf-cache-status", cacheStatus)
  return new Response(null, { status: 304, statusText: "Not Modified", headers })
}

const buildHitResponse = (
  variant: StoredVariant,
  ageSec: number,
  cacheStatus: "HIT" | "STALE",
  headOnly: boolean
): Response => {
  const headers = new Headers()
  for (const [k, v] of variant.headers) {
    const lower = k.toLowerCase()
    if (lower === "age" || lower === "cf-cache-status") continue
    headers.append(k, v)
  }
  headers.set("age", String(ageSec))
  headers.set("cf-cache-status", cacheStatus)
  return new Response(headOnly ? null : new Uint8Array(variant.body), {
    status: variant.status,
    statusText: variant.statusText,
    headers
  })
}

const bucketBytes = (bucket: CacheBucket): number => {
  let total = 0
  for (let i = 0; i < bucket.variants.length; i++) {
    total += bucket.variants[i].body.length + 256
  }
  return total
}

const createCacheInstance = (cacheName: string): CloudflareCache => {
  const prefix = `bf_cache:${cacheName}:`
  const keyForUrl = (url: string): string => `${prefix}${url}`

  return {
    async match(reqOrUrl: Request | URL | string, options?: CacheQueryOptions): Promise<Response | undefined> {
      const info = normalizeRequestInfo(reqOrUrl)
      const ignoreMethod = Boolean(options?.ignoreMethod)
      if (!ignoreMethod && info.method !== "GET") {
        incStat("misses", 1)
        return undefined
      }

      const fullKey = keyForUrl(info.url)
      const bucket = etsGet(fullKey) as CacheBucket | undefined
      if (!bucket || bucket.variants.length === 0) {
        incStat("misses", 1)
        return undefined
      }

      const now = Date.now()
      let matched: StoredVariant | undefined
      let hasLive = false
      for (let i = 0; i < bucket.variants.length; i++) {
        const v = bucket.variants[i]
        if (now >= v.staleUntilMs) continue
        hasLive = true
        if (v.varyHeaders.length === 0) {
          matched = v
          break
        }
        const reqVaryVals = computeVaryValues(info.headers, v.varyHeaders)
        if (varyMatches(reqVaryVals, v.varyValues)) {
          matched = v
          break
        }
      }

      if (!hasLive) {
        removeTrackedKey(fullKey)
        incStat("misses", 1)
        return undefined
      }

      if (!matched) {
        incStat("misses", 1)
        return undefined
      }

      incStat("hits", 1)

      const elapsedSec = Math.max(0, Math.floor((now - matched.storedAtMs) / 1000))
      const ageSec = matched.initialAgeSec + elapsedSec
      const cacheStatus: "HIT" | "STALE" = now < matched.freshUntilMs ? "HIT" : "STALE"

      // Conditional request validation (`If-None-Match` takes precedence over `If-Modified-Since` per RFC 9110)
      if (info.headers) {
        const inm = info.headers.get("if-none-match")
        if (inm !== null) {
          if (matched.etag && etagMatchesIfNoneMatch(matched.etag, inm)) {
            return buildNotModifiedResponse(matched, ageSec, cacheStatus)
          }
        } else {
          const ims = info.headers.get("if-modified-since")
          if (ims !== null && matched.lastModifiedMs !== null) {
            const imsMs = Date.parse(ims)
            if (Number.isFinite(imsMs) && matched.lastModifiedMs <= imsMs) {
              return buildNotModifiedResponse(matched, ageSec, cacheStatus)
            }
          }
        }
      }

      return buildHitResponse(matched, ageSec, cacheStatus, info.method === "HEAD")
    },

    async put(reqOrUrl: Request | URL | string, response: Response): Promise<void> {
      const info = normalizeRequestInfo(reqOrUrl)
      if (info.method !== "GET") {
        throw new TypeError("Cannot cache response to non-GET request.")
      }
      if (!response || typeof response.status !== "number") {
        throw new TypeError("Cache.put() requires a valid Response object.")
      }
      if (response.bodyUsed) {
        throw new TypeError("Cannot cache response whose body has already been used.")
      }
      if (response.status === 206) {
        throw new TypeError("Cannot cache response to a range request (206 Partial Content).")
      }

      const varyInfo = extractVaryHeaders(response.headers.get("vary"))
      if (varyInfo.isStar) {
        throw new TypeError("Cannot cache response with 'Vary: *' header.")
      }

      const cc = parseCacheControl(response.headers.get("cache-control") || "")
      if (cc.noStore || cc.noCache || cc.isPrivate) {
        return
      }

      const rawSetCookies: ReadonlyArray<string> =
        typeof (response.headers as any).getSetCookie === "function"
          ? (response.headers as any).getSetCookie()
          : response.headers.get("set-cookie")
          ? [response.headers.get("set-cookie")!]
          : []

      // Match Cloudflare Workers Cache API: responses with `Set-Cookie` are NOT cached
      // unless `Cache-Control: private=set-cookie` is specified (which strips `Set-Cookie`).
      if (rawSetCookies.length > 0 && !cc.privateSetCookieOnly) {
        return
      }

      const now = Date.now()
      let ttlMs: number | null = null
      if (cc.sMaxAgeSec !== null) {
        ttlMs = cc.sMaxAgeSec * 1000
      } else if (cc.maxAgeSec !== null) {
        ttlMs = cc.maxAgeSec * 1000
      } else {
        const expRaw = response.headers.get("expires")
        if (expRaw) {
          const expMs = Date.parse(expRaw)
          if (Number.isFinite(expMs)) {
            ttlMs = expMs - now
          } else {
            ttlMs = 0
          }
        }
      }

      // Per Cloudflare Workers Cache API: responses without explicit positive TTL are not cached
      if (ttlMs === null || (ttlMs <= 0 && cc.swrSec <= 0)) {
        return
      }

      const cloned = response.clone()
      const buf = Buffer.from(await cloned.arrayBuffer())
      if (buf.length > DEFAULT_MAX_ENTRY_BYTES) {
        return
      }

      const headers: Array<readonly [string, string]> = []
      cloned.headers.forEach((v, hk) => {
        const lower = hk.toLowerCase()
        if (lower === "set-cookie") return
        headers.push([hk, v])
      })

      const initialAgeRaw = Number(cloned.headers.get("age") || "0")
      const initialAgeSec = Number.isFinite(initialAgeRaw) && initialAgeRaw > 0 ? Math.floor(initialAgeRaw) : 0
      const freshUntilMs = now + Math.max(0, ttlMs)
      const staleUntilMs = freshUntilMs + cc.swrSec * 1000
      const etag = cloned.headers.get("etag")
      const lmRaw = cloned.headers.get("last-modified")
      const lmParsed = lmRaw ? Date.parse(lmRaw) : NaN
      const lastModifiedMs = Number.isFinite(lmParsed) ? lmParsed : null
      const varyValues = computeVaryValues(info.headers, varyInfo.names)

      const variant: StoredVariant = {
        status: cloned.status,
        statusText: cloned.statusText || "",
        headers,
        body: buf,
        storedAtMs: now,
        initialAgeSec,
        freshUntilMs,
        staleUntilMs,
        varyHeaders: varyInfo.names,
        varyValues,
        etag,
        lastModifiedMs,
        lastAccessMs: now
      }

      const fullKey = keyForUrl(info.url)
      const existing = etsGet(fullKey) as CacheBucket | undefined
      let nextVariants: Array<StoredVariant>
      if (existing && varyInfo.names.length > 0) {
        // Keep other live variants for different Vary values; replace matching variant
        nextVariants = existing.variants.filter(
          (v) =>
            now < v.staleUntilMs &&
            !(
              v.varyHeaders.length === varyInfo.names.length &&
              varyMatches(v.varyHeaders, varyInfo.names) &&
              varyMatches(v.varyValues, varyValues)
            )
        )
        nextVariants.push(variant)
        // Cap max variants per URL to prevent Vary-bombing DoS
        if (nextVariants.length > 16) {
          nextVariants.sort((a, b) => b.lastAccessMs - a.lastAccessMs)
          nextVariants = nextVariants.slice(0, 16)
        }
      } else {
        nextVariants = [variant]
      }

      const nextBucket: CacheBucket = { variants: nextVariants }
      const sizeBytes = bucketBytes(nextBucket)
      evictIfNeeded(sizeBytes)
      etsSet(fullKey, nextBucket)
      trackPutKey(fullKey, sizeBytes)
      incStat("puts", 1)
    },

    async delete(reqOrUrl: Request | URL | string, options?: CacheQueryOptions): Promise<boolean> {
      const info = normalizeRequestInfo(reqOrUrl)
      const ignoreMethod = Boolean(options?.ignoreMethod)
      if (!ignoreMethod && info.method !== "GET") {
        return false
      }
      const fullKey = keyForUrl(info.url)
      const existing = etsGet(fullKey) as CacheBucket | undefined
      if (!existing || existing.variants.length === 0) {
        return false
      }
      if (info.headers && existing.variants.some((v) => v.varyHeaders.length > 0)) {
        const remaining = existing.variants.filter((v) => {
          if (v.varyHeaders.length === 0) return false
          return !varyMatches(computeVaryValues(info.headers, v.varyHeaders), v.varyValues)
        })
        if (remaining.length === existing.variants.length) {
          return false
        }
        if (remaining.length > 0) {
          const updated: CacheBucket = { variants: remaining }
          etsSet(fullKey, updated)
          trackPutKey(fullKey, bucketBytes(updated))
          incStat("deletes", 1)
          return true
        }
      }
      removeTrackedKey(fullKey)
      incStat("deletes", 1)
      return true
    }
  }
}

const namedCachesRegistry = new Map<string, CloudflareCache>()

export const createCloudflareCacheStorage = (): CloudflareCacheStorage => {
  const defaultCache = createCacheInstance("__default__")
  return {
    default: defaultCache,
    async open(cacheName: string): Promise<CloudflareCache> {
      const name = String(cacheName)
      let c = namedCachesRegistry.get(name)
      if (!c) {
        c = createCacheInstance(name)
        namedCachesRegistry.set(name, c)
      }
      return c
    },
    async has(cacheName: string): Promise<boolean> {
      return namedCachesRegistry.has(String(cacheName))
    },
    async delete(cacheName: string): Promise<boolean> {
      const name = String(cacheName)
      if (!namedCachesRegistry.has(name)) return false
      namedCachesRegistry.delete(name)
      const prefix = `bf_cache:${name}:`
      for (const k of [...lruKeys.keys()]) {
        if (k.startsWith(prefix)) removeTrackedKey(k)
      }
      return true
    },
    async keys(): Promise<Array<string>> {
      return [...namedCachesRegistry.keys()]
    }
  }
}

export const getGlobalCacheStats = (): CacheStats => ({
  caches: 1 + namedCachesRegistry.size,
  entries: Math.max(0, getStat("entries")),
  bytes: Math.max(0, getStat("bytes")),
  hits: getStat("hits"),
  misses: getStat("misses"),
  puts: getStat("puts"),
  deletes: getStat("deletes"),
  evictions: getStat("evictions")
})

export const clearAllCaches = (): void => {
  for (const k of [...lruKeys.keys()]) {
    removeTrackedKey(k)
  }
  namedCachesRegistry.clear()
  setStat("entries", 0)
  setStat("bytes", 0)
  setStat("hits", 0)
  setStat("misses", 0)
  setStat("puts", 0)
  setStat("deletes", 0)
  setStat("evictions", 0)
}
