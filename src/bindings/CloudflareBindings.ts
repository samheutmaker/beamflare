import { ETS as RawETS } from "tsbeam"
import type { ExecutionContext, WorkerHandler } from "../types"

// ===========================================================================
// 1. Cloudflare Rate Limiter Binding (`ratelimits`: `{ limit, period }`)
// ===========================================================================

export interface CloudflareRateLimit {
  limit(options: { readonly key: string }): Promise<{ readonly success: boolean }>
}

export const createRateLimitBinding = (
  limit: number,
  periodSeconds: number
): CloudflareRateLimit => {
  const counters = RawETS.create<string, number>({
    type: "set",
    access: "public",
    readConcurrency: true,
    writeConcurrency: true
  })
  const periodMs = Math.max(1, periodSeconds) * 1000

  return {
    async limit({ key }: { readonly key: string }): Promise<{ readonly success: boolean }> {
      const bucket = Math.floor(Date.now() / periodMs)
      const composite = `${bucket}:${key}`
      const count = counters.updateCounter(composite, 1, 0)
      return { success: count <= limit }
    }
  }
}

// ===========================================================================
// 2. Cloudflare Analytics Engine Dataset (`analytics_engine_datasets`)
// ===========================================================================

export interface AnalyticsEngineDataPoint {
  readonly blobs?: ReadonlyArray<string | ArrayBuffer | null>
  readonly doubles?: ReadonlyArray<number>
  readonly indexes?: ReadonlyArray<string | ArrayBuffer | null>
}

export interface CloudflareAnalyticsEngine {
  writeDataPoint(event?: AnalyticsEngineDataPoint): void
}

export const createAnalyticsEngineBinding = (
  dataset: string,
  onPoint?: (dataset: string, point: AnalyticsEngineDataPoint) => void
): CloudflareAnalyticsEngine => ({
  writeDataPoint(event?: AnalyticsEngineDataPoint): void {
    if (event && onPoint) {
      onPoint(dataset, event)
    }
  }
})

// ===========================================================================
// 3. Cloudflare Service Binding (`services`: `{ binding, service }`)
// ===========================================================================

export interface CloudflareServiceBinding {
  fetch(requestOrUrl: Request | URL | string, init?: RequestInit): Promise<Response>
}

export const createServiceBinding = (
  serviceName: string,
  resolveService: (name: string) => {
    readonly worker: WorkerHandler<any>
    readonly env: Record<string, unknown>
  } | undefined
): CloudflareServiceBinding => ({
  async fetch(requestOrUrl: Request | URL | string, init?: RequestInit): Promise<Response> {
    const target = resolveService(serviceName)
    if (!target) {
      return new Response(
        JSON.stringify({ error: `Service binding '${serviceName}' is not deployed on this beamflare cluster` }),
        { status: 503, headers: { "content-type": "application/json" } }
      )
    }
    const req =
      requestOrUrl instanceof Request
        ? init
          ? new Request(requestOrUrl, init)
          : requestOrUrl
        : new Request(requestOrUrl instanceof URL ? requestOrUrl.toString() : requestOrUrl, init)
    const ctx: ExecutionContext = {
      waitUntil(p) {
        p.catch(() => {})
      },
      passThroughOnException() {}
    }
    return await target.worker.fetch(req, target.env, ctx)
  }
})

// ===========================================================================
// 4. Cloudflare Workers KV Namespace (`kv_namespaces`) — ETS-backed
// ===========================================================================

interface KvEntry {
  readonly value: string
  readonly metadata?: unknown
  readonly expiresAt?: number
}

export interface CloudflareKVNamespace {
  get(key: string, options?: "text" | "json" | "arrayBuffer" | "stream" | { readonly type?: string }): Promise<any>
  getWithMetadata(key: string, options?: any): Promise<{ readonly value: any; readonly metadata: any }>
  put(key: string, value: string | ArrayBuffer | ArrayBufferView, options?: { readonly expiration?: number; readonly expirationTtl?: number; readonly metadata?: unknown }): Promise<void>
  delete(key: string): Promise<void>
  list(options?: { readonly prefix?: string; readonly limit?: number }): Promise<{ readonly keys: Array<{ readonly name: string; readonly expiration?: number; readonly metadata?: unknown }>; readonly list_complete: boolean }>
}

export const createKVNamespaceBinding = (): CloudflareKVNamespace => {
  const tbl = RawETS.create<string, KvEntry>({
    type: "ordered_set",
    access: "public",
    readConcurrency: true,
    writeConcurrency: true
  })

  const readValid = (key: string): KvEntry | undefined => {
    const entry = tbl.get(key)
    if (!entry) return undefined
    if (entry.expiresAt !== undefined && Date.now() >= entry.expiresAt) {
      tbl.delete(key)
      return undefined
    }
    return entry
  }

  const decodeType = (raw: string, typeOpt?: string): any => {
    if (typeOpt === "json") return JSON.parse(raw)
    if (typeOpt === "arrayBuffer") {
      const b = Buffer.from(raw, "utf8")
      return b.buffer.slice(b.byteOffset, b.byteOffset + b.byteLength)
    }
    return raw
  }

  return {
    async get(key, options) {
      const entry = readValid(key)
      if (!entry) return null
      const t = typeof options === "string" ? options : options?.type
      return decodeType(entry.value, t)
    },
    async getWithMetadata(key, options) {
      const entry = readValid(key)
      if (!entry) return { value: null, metadata: null }
      const t = typeof options === "string" ? options : options?.type
      return { value: decodeType(entry.value, t), metadata: entry.metadata ?? null }
    },
    async put(key, value, options) {
      const str =
        typeof value === "string"
          ? value
          : value instanceof ArrayBuffer
          ? Buffer.from(value).toString("utf8")
          : Buffer.from(value.buffer, value.byteOffset, value.byteLength).toString("utf8")
      const expiresAt =
        options?.expiration !== undefined
          ? options.expiration * 1000
          : options?.expirationTtl !== undefined
          ? Date.now() + options.expirationTtl * 1000
          : undefined
      tbl.set(key, { value: str, metadata: options?.metadata, expiresAt })
    },
    async delete(key) {
      tbl.delete(key)
    },
    async list(options) {
      const now = Date.now()
      const keys: Array<{ readonly name: string; readonly expiration?: number; readonly metadata?: unknown }> = []
      for (const [k, entry] of tbl.entries()) {
        if (entry.expiresAt !== undefined && now >= entry.expiresAt) {
          tbl.delete(k)
          continue
        }
        if (options?.prefix && !k.startsWith(options.prefix)) continue
        keys.push({
          name: k,
          ...(entry.expiresAt ? { expiration: Math.floor(entry.expiresAt / 1000) } : {}),
          ...(entry.metadata !== undefined ? { metadata: entry.metadata } : {})
        })
        if (options?.limit && keys.length >= options.limit) break
      }
      return { keys, list_complete: true }
    }
  }
}

// ===========================================================================
// 5. Cloudflare R2 Bucket (`r2_buckets`) — ETS-backed
// ===========================================================================

interface R2StoredObject {
  readonly key: string
  readonly bytes: Buffer
  readonly httpMetadata?: Record<string, string>
  readonly customMetadata?: Record<string, string>
  readonly uploaded: Date
  readonly etag: string
}

export const createR2BucketBinding = () => {
  const tbl = RawETS.create<string, R2StoredObject>({
    type: "ordered_set",
    access: "public",
    readConcurrency: true,
    writeConcurrency: true
  })

  const toBodyObject = (obj: R2StoredObject) => ({
    key: obj.key,
    size: obj.bytes.length,
    etag: obj.etag,
    httpEtag: `"${obj.etag}"`,
    uploaded: obj.uploaded,
    httpMetadata: obj.httpMetadata ?? {},
    customMetadata: obj.customMetadata ?? {},
    async text() {
      return obj.bytes.toString("utf8")
    },
    async json() {
      return JSON.parse(obj.bytes.toString("utf8"))
    },
    async arrayBuffer() {
      return obj.bytes.buffer.slice(obj.bytes.byteOffset, obj.bytes.byteOffset + obj.bytes.byteLength)
    }
  })

  return {
    async head(key: string) {
      const obj = tbl.get(key)
      if (!obj) return null
      return {
        key: obj.key,
        size: obj.bytes.length,
        etag: obj.etag,
        httpEtag: `"${obj.etag}"`,
        uploaded: obj.uploaded,
        httpMetadata: obj.httpMetadata ?? {},
        customMetadata: obj.customMetadata ?? {}
      }
    },
    async get(key: string) {
      const obj = tbl.get(key)
      return obj ? toBodyObject(obj) : null
    },
    async put(key: string, value: string | ArrayBuffer | ArrayBufferView | null, options?: any) {
      const bytes =
        value === null
          ? Buffer.alloc(0)
          : typeof value === "string"
          ? Buffer.from(value, "utf8")
          : value instanceof ArrayBuffer
          ? Buffer.from(value)
          : Buffer.from(value.buffer, value.byteOffset, value.byteLength)
      const obj: R2StoredObject = {
        key,
        bytes,
        httpMetadata: options?.httpMetadata,
        customMetadata: options?.customMetadata,
        uploaded: new Date(),
        etag: `${bytes.length}-${Date.now()}`
      }
      tbl.set(key, obj)
      return toBodyObject(obj)
    },
    async delete(keyOrKeys: string | ReadonlyArray<string>) {
      if (Array.isArray(keyOrKeys)) {
        for (const k of keyOrKeys) tbl.delete(k)
      } else {
        tbl.delete(keyOrKeys as string)
      }
    },
    async list(options?: { readonly prefix?: string; readonly limit?: number }) {
      const objects: Array<any> = []
      for (const [k, obj] of tbl.entries()) {
        if (options?.prefix && !k.startsWith(options.prefix)) continue
        objects.push({
          key: obj.key,
          size: obj.bytes.length,
          etag: obj.etag,
          uploaded: obj.uploaded
        })
        if (options?.limit && objects.length >= options.limit) break
      }
      return { objects, truncated: false, delimitedPrefixes: [] }
    }
  }
}

// ===========================================================================
// 6. Cloudflare Workers Cache API (`globalThis.caches`: `default` + `open()`)
// ===========================================================================

interface CachedHttpEntry {
  readonly status: number
  readonly statusText: string
  readonly headers: Array<[string, string]>
  readonly body: Buffer
  readonly expiresAt?: number
}

const createCacheInstance = () => {
  const tbl = RawETS.create<string, CachedHttpEntry>({
    type: "set",
    access: "public",
    readConcurrency: true,
    writeConcurrency: true
  })

  const keyFor = (reqOrUrl: Request | URL | string): string => {
    if (typeof reqOrUrl === "string") return reqOrUrl
    if (reqOrUrl instanceof URL) return reqOrUrl.toString()
    return `${reqOrUrl.method || "GET"}:${reqOrUrl.url}`
  }

  return {
    async match(reqOrUrl: Request | URL | string): Promise<Response | undefined> {
      const k = keyFor(reqOrUrl)
      const entry = tbl.get(k)
      if (!entry) return undefined
      if (entry.expiresAt !== undefined && Date.now() >= entry.expiresAt) {
        tbl.delete(k)
        return undefined
      }
      return new Response(new Uint8Array(entry.body), {
        status: entry.status,
        statusText: entry.statusText,
        headers: entry.headers
      })
    },
    async put(reqOrUrl: Request | URL | string, response: Response): Promise<void> {
      const k = keyFor(reqOrUrl)
      const cloned = response.clone()
      const buf = Buffer.from(await cloned.arrayBuffer())
      const headers: Array<[string, string]> = []
      cloned.headers.forEach((v, hk) => headers.push([hk, v]))
      const cc = cloned.headers.get("cache-control") || ""
      const maxAgeMatch = cc.match(/max-age=(\d+)/i)
      const expiresAt = maxAgeMatch ? Date.now() + Number(maxAgeMatch[1]) * 1000 : undefined
      tbl.set(k, {
        status: cloned.status,
        statusText: cloned.statusText,
        headers,
        body: buf,
        expiresAt
      })
    },
    async delete(reqOrUrl: Request | URL | string): Promise<boolean> {
      return tbl.delete(keyFor(reqOrUrl))
    }
  }
}

export const createCachesGlobal = () => {
  const defaultCache = createCacheInstance()
  const named = new Map<string, ReturnType<typeof createCacheInstance>>()
  return {
    default: defaultCache,
    async open(name: string) {
      let c = named.get(name)
      if (!c) {
        c = createCacheInstance()
        named.set(name, c)
      }
      return c
    }
  }
}

