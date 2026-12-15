import crypto from "node:crypto"
import fs from "node:fs"
import path from "node:path"
import type { QuePaxaEngine } from "../consensus/QuePaxa"
import type { QuePaxaStateMachine } from "../storage/ReplicatedStorage"
import type { ExecutionContext, WorkerHandler } from "../types"

// ===========================================================================
// 1. Cloudflare Rate Limiter Binding (`ratelimits`: `{ limit, period }`)
//    Sliding-window counter with automatic expired-bucket pruning
// ===========================================================================

export interface CloudflareRateLimit {
  limit(options: { readonly key: string }): Promise<{ readonly success: boolean }>
}

export const createRateLimitBinding = (
  limit: number,
  periodSeconds: number
): CloudflareRateLimit => {
  const counters = new Map<string, number>()
  const periodMs = Math.max(1, periodSeconds) * 1000
  let lastPrunedBucket = Math.floor(Date.now() / periodMs)

  return {
    async limit({ key }: { readonly key: string }): Promise<{ readonly success: boolean }> {
      const bucket = Math.floor(Date.now() / periodMs)
      if (bucket > lastPrunedBucket) {
        const prev = lastPrunedBucket
        lastPrunedBucket = bucket
        for (const k of counters.keys()) {
          const colon = k.indexOf(":")
          if (colon > 0 && Number(k.slice(0, colon)) <= prev) {
            counters.delete(k)
          }
        }
      }
      const composite = `${bucket}:${key}`
      const count = (counters.get(composite) ?? 0) + 1
      counters.set(composite, count)
      return { success: count <= limit }
    }
  }
}

// ===========================================================================
// 2. Cloudflare Analytics Engine Dataset (`analytics_engine_datasets`)
//    Streams points onto BeamflareEventBus & optional webhook/ClickHouse sink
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
): CloudflareAnalyticsEngine => {
  const webhookUrl = process.env.BEAMFLARE_ANALYTICS_WEBHOOK_URL
  return {
    writeDataPoint(event?: AnalyticsEngineDataPoint): void {
      if (!event) return
      if (onPoint) {
        try {
          onPoint(dataset, event)
        } catch {}
      }
      if (webhookUrl) {
        void fetch(webhookUrl, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ dataset, timestamp: Date.now(), ...event })
        }).catch(() => {})
      }
    }
  }
}

// ===========================================================================
// 3. Cloudflare Service Binding (`services`: `{ binding, service, entrypoint? }`)
//    Supports Fetcher `.fetch()` AND Worker-to-Worker `WorkerEntrypoint` RPC
//    (default + named entrypoints via `entrypoint`, class instances with strict
//    callee env isolation, `RpcTarget` return values, `ctx.waitUntil` tracking).
// ===========================================================================

export interface CloudflareServiceBinding {
  fetch(requestOrUrl: Request | URL | string, init?: RequestInit): Promise<Response>
  [methodName: string]: any
}

export interface ServiceBindingTarget {
  readonly worker: WorkerHandler<any>
  readonly env: Record<string, unknown>
  readonly entrypoints?: Record<string, any>
  readonly otelRegistry?: Record<string, unknown>
}

const SERVICE_OTEL_GLOBAL_SYM = Symbol.for("opentelemetry.js.api.1")
const SERVICE_DISPOSE_SYM: symbol =
  typeof (Symbol as any).dispose === "symbol" ? (Symbol as any).dispose : Symbol.for("Symbol.dispose")

const runWithServiceOtel = <T>(registry: Record<string, unknown> | undefined, fn: () => T): T => {
  if (!registry) return fn()
  const prev = (globalThis as any)[SERVICE_OTEL_GLOBAL_SYM]
  if (prev === registry) return fn()
  ;(globalThis as any)[SERVICE_OTEL_GLOBAL_SYM] = registry
  try {
    const out = fn()
    if (out && typeof (out as any).then === "function") {
      return Promise.resolve(out).finally(() => {
        ;(globalThis as any)[SERVICE_OTEL_GLOBAL_SYM] = prev
      }) as any
    }
    ;(globalThis as any)[SERVICE_OTEL_GLOBAL_SYM] = prev
    return out
  } catch (err) {
    ;(globalThis as any)[SERVICE_OTEL_GLOBAL_SYM] = prev
    throw err
  }
}

const makeRpcExecutionContext = (): {
  readonly ctx: ExecutionContext
  readonly drain: () => Promise<void>
} => {
  const pending: Array<Promise<unknown>> = []
  const ctx: ExecutionContext & { props?: Record<string, unknown> } = {
    waitUntil(promise: Promise<unknown>) {
      const p = Promise.resolve(promise)
      pending.push(p)
      p.catch(() => {})
    },
    passThroughOnException() {},
    props: {}
  }
  const drain = async (): Promise<void> => {
    if (pending.length === 0) return
    const batch = pending.splice(0, pending.length)
    await Promise.allSettled(batch)
  }
  return { ctx, drain }
}

const BUILTIN_OBJECT_PROTOS = new Set([
  "Array",
  "Object",
  "Date",
  "Map",
  "Set",
  "WeakMap",
  "WeakSet",
  "RegExp",
  "Error",
  "Promise",
  "URL",
  "URLSearchParams",
  "Headers",
  "Request",
  "Response",
  "ArrayBuffer",
  "Uint8Array"
])

const isRpcTargetLike = (val: any): boolean => {
  if (!val || (typeof val !== "object" && typeof val !== "function")) return false
  if (Array.isArray(val)) return false
  try {
    let cur = Object.getPrototypeOf(val)
    while (cur && cur !== Object.prototype) {
      const ctorName = cur.constructor?.name
      if (ctorName === "RpcTarget") return true
      if (ctorName && BUILTIN_OBJECT_PROTOS.has(ctorName)) return false
      cur = Object.getPrototypeOf(cur)
    }
    const proto = Object.getPrototypeOf(val)
    if (proto === null || proto === Object.prototype) {
      for (const key of Reflect.ownKeys(val)) {
        if (typeof key === "string" && key !== "constructor" && typeof val[key] === "function") return true
      }
      return false
    }
    for (const key of Object.getOwnPropertyNames(proto)) {
      if (key !== "constructor" && typeof val[key] === "function") return true
    }
  } catch {}
  return false
}

const wrapRpcTargetResult = (
  val: any,
  otelRegistry: Record<string, unknown> | undefined
): any => {
  if (!isRpcTargetLike(val)) return val
  try {
    if (typeof val[SERVICE_DISPOSE_SYM] !== "function") {
      Object.defineProperty(val, SERVICE_DISPOSE_SYM, {
        value: () => {},
        configurable: true,
        writable: true,
        enumerable: false
      })
    }
  } catch {}
  return new Proxy(val, {
    get(target, prop, receiver) {
      if (prop === SERVICE_DISPOSE_SYM) {
        const own = Reflect.get(target, prop, target)
        if (typeof own === "function") return own.bind(target)
        return () => {}
      }
      if (prop === "then" || prop === "catch" || prop === "finally") {
        const own = Reflect.get(target, prop, target)
        return own === undefined ? undefined : own
      }
      if (typeof prop === "symbol") return Reflect.get(target, prop, target)
      const value = Reflect.get(target, prop, target)
      if (typeof value === "function") {
        return (...args: any[]) => {
          const out = runWithServiceOtel(otelRegistry, () => value.apply(target, args))
          if (out && typeof (out as any).then === "function") {
            return Promise.resolve(out).then((res) => wrapRpcTargetResult(res, otelRegistry))
          }
          return wrapRpcTargetResult(out, otelRegistry)
        }
      }
      return value
    },
    has(target, prop) {
      if (prop === SERVICE_DISPOSE_SYM) return true
      return Reflect.has(target, prop)
    },
    getOwnPropertyDescriptor(target, prop) {
      const desc = Reflect.getOwnPropertyDescriptor(target, prop)
      if (desc) return desc
      if (prop === SERVICE_DISPOSE_SYM) {
        return { configurable: true, enumerable: false, writable: true, value: () => {} }
      }
      return undefined
    }
  })
}

const resolveServiceEntrypoint = (
  target: ServiceBindingTarget,
  entrypointName?: string
): any => {
  const name = entrypointName ?? "default"
  if (
    target.entrypoints &&
    Object.prototype.hasOwnProperty.call(target.entrypoints, name)
  ) {
    return target.entrypoints[name]
  }
  if (name === "default") return target.entrypoints?.default ?? target.worker
  return undefined
}

const invokeEntrypointFetch = async (
  entrypoint: any,
  req: Request,
  env: Record<string, unknown>,
  ctx: ExecutionContext
): Promise<Response> => {
  if (typeof entrypoint === "function") {
    const inst = new entrypoint(ctx, env)
    if (typeof inst?.fetch === "function") return await inst.fetch(req)
    if (typeof entrypoint.prototype?.fetch === "function") return await entrypoint.prototype.fetch.call(inst, req)
  } else if (entrypoint && typeof entrypoint === "object") {
    if (typeof entrypoint.fetch === "function") return await entrypoint.fetch(req, env, ctx)
  }
  throw new Error("The RPC receiver does not implement the method \"fetch\".")
}

export const createServiceBinding = (
  serviceName: string,
  resolveService: (name: string) => ServiceBindingTarget | undefined,
  entrypointName?: string
): CloudflareServiceBinding => {
  const normalizeRequest = (
    requestOrUrl: Request | URL | string,
    init?: RequestInit
  ): Request =>
    requestOrUrl instanceof Request
      ? init
        ? new Request(requestOrUrl, init)
        : requestOrUrl
      : new Request(
          requestOrUrl instanceof URL ? requestOrUrl.toString() : String(requestOrUrl),
          init
        )

  const fetchImpl = async (
    requestOrUrl: Request | URL | string,
    init?: RequestInit
  ): Promise<Response> => {
    const target = resolveService(serviceName)
    if (!target) {
      return new Response(
        JSON.stringify({ error: `Service binding '${serviceName}' is not deployed on this beamflare cluster` }),
        { status: 503, headers: { "content-type": "application/json" } }
      )
    }
    const req = normalizeRequest(requestOrUrl, init)
    const { ctx } = makeRpcExecutionContext()
    if (!entrypointName) {
      return await runWithServiceOtel(target.otelRegistry, () => target.worker.fetch(req, target.env, ctx))
    }
    const entrypoint = resolveServiceEntrypoint(target, entrypointName)
    if (entrypoint === undefined) {
      return new Response(
        JSON.stringify({
          error: `Entrypoint '${entrypointName}' not found on service '${serviceName}'`
        }),
        { status: 500, headers: { "content-type": "application/json" } }
      )
    }
    return await runWithServiceOtel(target.otelRegistry, () =>
      invokeEntrypointFetch(entrypoint, req, target.env, ctx)
    )
  }

  const invokeMethod = async (methodName: string, args: Array<any>): Promise<unknown> => {
    const target = resolveService(serviceName)
    if (!target) {
      throw new Error(`Service binding '${serviceName}' is not deployed on this beamflare cluster`)
    }
    const entrypoint = resolveServiceEntrypoint(target, entrypointName)
    if (entrypoint === undefined) {
      throw new Error(
        entrypointName
          ? `Entrypoint '${entrypointName}' not found on service '${serviceName}'`
          : `Service '${serviceName}' does not expose a default entrypoint`
      )
    }
    return await runWithServiceOtel(target.otelRegistry, async () => {
      if (typeof entrypoint === "function") {
        const { ctx, drain } = makeRpcExecutionContext()
        const inst = new entrypoint(ctx, target.env)
        const fn = inst?.[methodName]
        if (typeof fn !== "function") {
          throw new Error(`The RPC receiver does not implement the method "${methodName}".`)
        }
        const result = await fn.apply(inst, args)
        await drain()
        return wrapRpcTargetResult(result, target.otelRegistry)
      }
      if (entrypoint && typeof entrypoint === "object" && typeof entrypoint[methodName] === "function") {
        const { drain } = makeRpcExecutionContext()
        const result = await entrypoint[methodName](...args)
        await drain()
        return wrapRpcTargetResult(result, target.otelRegistry)
      }
      throw new Error(`The RPC receiver does not implement the method "${methodName}".`)
    })
  }

  const nonRpcProps = new Set([
    "then",
    "catch",
    "finally",
    "toString",
    "toJSON",
    "valueOf",
    "constructor",
    "inspect",
    "toLocaleString",
    "hasOwnProperty",
    "isPrototypeOf",
    "propertyIsEnumerable",
    "__proto__",
    "$$typeof"
  ])

  const base: Record<string, any> = { fetch: fetchImpl }

  return new Proxy(base, {
    get(target, prop) {
      if (typeof prop === "symbol") return undefined
      if (Object.prototype.hasOwnProperty.call(target, prop)) return target[prop]
      if (nonRpcProps.has(prop)) return undefined
      return (...args: Array<any>) => invokeMethod(prop, args)
    },
    has(target, prop) {
      if (typeof prop === "symbol") return false
      if (Object.prototype.hasOwnProperty.call(target, prop)) return true
      return !nonRpcProps.has(prop)
    },
    ownKeys(target) {
      return Reflect.ownKeys(target)
    },
    getOwnPropertyDescriptor(target, prop) {
      return Reflect.getOwnPropertyDescriptor(target, prop)
    }
  }) as CloudflareServiceBinding
}
// ===========================================================================
// 4. Cloudflare Workers KV Namespace (`kv_namespaces`)
//    Cluster-replicated via QuePaxa + DETS + ETS when in QuePaxa mode,
//    or local ETS ordered_set when standalone.
// ===========================================================================

interface KvEntry {
  readonly value: string
  readonly metadata?: unknown
  readonly expiresAt?: number
}

export interface CloudflareKVNamespace {
  get(key: string, options?: "text" | "json" | "arrayBuffer" | "stream" | { readonly type?: string }): Promise<any>
  getWithMetadata(key: string, options?: any): Promise<{ readonly value: any; readonly metadata: any }>
  put(
    key: string,
    value: string | ArrayBuffer | ArrayBufferView,
    options?: { readonly expiration?: number; readonly expirationTtl?: number; readonly metadata?: unknown }
  ): Promise<void>
  delete(key: string): Promise<void>
  list(options?: { readonly prefix?: string; readonly limit?: number }): Promise<{
    readonly keys: Array<{ readonly name: string; readonly expiration?: number; readonly metadata?: unknown }>
    readonly list_complete: boolean
  }>
}

export interface KVNamespaceOptions {
  readonly namespaceId?: string
  readonly quepaxa?: {
    readonly engine: QuePaxaEngine
    readonly sm: QuePaxaStateMachine
  }
}

export const createKVNamespaceBinding = (opts?: KVNamespaceOptions): CloudflareKVNamespace => {
  const quepaxa = opts?.quepaxa
  const scopeKey = `__bf_kv:${opts?.namespaceId ?? "default"}`

  const localTbl = quepaxa ? null : new Map<string, KvEntry>()

  const readValid = (key: string): KvEntry | undefined => {
    let entry: KvEntry | undefined
    if (quepaxa) {
      const raw = quepaxa.sm.kvGet(scopeKey, key)
      if (!raw) return undefined
      try {
        entry = JSON.parse(raw) as KvEntry
      } catch {
        return undefined
      }
    } else {
      entry = localTbl!.get(key)
    }
    if (!entry) return undefined
    if (entry.expiresAt !== undefined && Date.now() >= entry.expiresAt) {
      if (quepaxa) {
        void quepaxa.engine.propose(scopeKey, [{ kind: "kv_delete", key }]).catch(() => {})
      } else {
        localTbl!.delete(key)
      }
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
      const entry: KvEntry = { value: str, metadata: options?.metadata, expiresAt }
      if (quepaxa) {
        await quepaxa.engine.propose(scopeKey, [{ kind: "kv_put", key, valueJson: JSON.stringify(entry) }])
      } else {
        localTbl!.set(key, entry)
      }
    },
    async delete(key) {
      if (quepaxa) {
        await quepaxa.engine.propose(scopeKey, [{ kind: "kv_delete", key }])
      } else {
        localTbl!.delete(key)
      }
    },
    async list(options) {
      const now = Date.now()
      const keys: Array<{ readonly name: string; readonly expiration?: number; readonly metadata?: unknown }> = []
      const iter: Array<readonly [string, KvEntry]> = quepaxa
        ? quepaxa.sm
            .kvEntries(scopeKey)
            .map(([k, raw]) => {
              try {
                return [k, JSON.parse(raw) as KvEntry] as const
              } catch {
                return null
              }
            })
            .filter((x): x is readonly [string, KvEntry] => x !== null)
        : Array.from(localTbl!.entries())

      for (const [k, entry] of iter) {
        if (entry.expiresAt !== undefined && now >= entry.expiresAt) continue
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
// 5. Cloudflare R2 Bucket (`r2_buckets`)
//    Supports:
//      a) S3 / SeaweedFS / MinIO / R2 HTTP backend via AWS SigV4
//         (configured via `BEAMFLARE_R2_ENDPOINT` or `R2_<BUCKET>_ENDPOINT`)
//      b) Durable local-disk storage under `<DATA_DIR>/r2/<bucket>/`
//      c) Fast in-memory ETS fallback when `DATA_DIR === ":memory:"`
// ===========================================================================

interface R2StoredObject {
  readonly key: string
  readonly bytes: Buffer
  readonly httpMetadata?: Record<string, string>
  readonly customMetadata?: Record<string, string>
  readonly uploaded: Date
  readonly etag: string
}

export interface R2S3Config {
  readonly endpoint: string
  readonly bucket: string
  readonly region: string
  readonly accessKeyId: string
  readonly secretAccessKey: string
}

export interface R2BucketOptions {
  readonly bucketName?: string
  readonly dataDir?: string
  readonly s3?: R2S3Config
}

const hmacSha256 = (key: Buffer | string, data: string): Buffer =>
  crypto.createHmac("sha256", key).update(data, "utf8").digest()

const sha256Hex = (data: Buffer | string): string =>
  crypto.createHash("sha256").update(data).digest("hex")

const signAwsV4Request = (
  method: string,
  url: URL,
  body: Buffer,
  extraHeaders: Record<string, string>,
  s3: R2S3Config
): Record<string, string> => {
  const now = new Date()
  const amzDate = now.toISOString().replace(/[:-]|\.\d{3}/g, "")
  const dateStamp = amzDate.slice(0, 8)
  const payloadHash = sha256Hex(body)

  const headers: Record<string, string> = {
    host: url.host,
    "x-amz-content-sha256": payloadHash,
    "x-amz-date": amzDate,
    ...Object.fromEntries(Object.entries(extraHeaders).map(([k, v]) => [k.toLowerCase(), v]))
  }

  const sortedKeys = Object.keys(headers).sort()
  const canonicalHeaders = sortedKeys.map((k) => `${k}:${headers[k].trim()}\n`).join("")
  const signedHeaders = sortedKeys.join(";")
  const sortedQuery = Array.from(url.searchParams.entries())
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
    .map(([k, v]) => `${encodeURIComponent(k)}=${encodeURIComponent(v)}`)
    .join("&")

  const canonicalRequest = [
    method,
    url.pathname,
    sortedQuery,
    canonicalHeaders,
    signedHeaders,
    payloadHash
  ].join("\n")

  const credentialScope = `${dateStamp}/${s3.region}/s3/aws4_request`
  const stringToSign = [
    "AWS4-HMAC-SHA256",
    amzDate,
    credentialScope,
    sha256Hex(canonicalRequest)
  ].join("\n")

  const kDate = hmacSha256(`AWS4${s3.secretAccessKey}`, dateStamp)
  const kRegion = hmacSha256(kDate, s3.region)
  const kService = hmacSha256(kRegion, "s3")
  const kSigning = hmacSha256(kService, "aws4_request")
  const signature = crypto.createHmac("sha256", kSigning).update(stringToSign, "utf8").digest("hex")

  return {
    ...headers,
    authorization: `AWS4-HMAC-SHA256 Credential=${s3.accessKeyId}/${credentialScope}, SignedHeaders=${signedHeaders}, Signature=${signature}`
  }
}

const resolveS3ConfigFromEnv = (bucketName: string): R2S3Config | undefined => {
  const envKey = bucketName.replace(/[^a-zA-Z0-9]/g, "_").toUpperCase()
  const endpoint = process.env[`R2_${envKey}_ENDPOINT`] || process.env.BEAMFLARE_R2_ENDPOINT
  if (!endpoint) return undefined
  return {
    endpoint: endpoint.replace(/\/+$/, ""),
    bucket: process.env[`R2_${envKey}_BUCKET`] || bucketName,
    region: process.env[`R2_${envKey}_REGION`] || process.env.BEAMFLARE_R2_REGION || "us-east-1",
    accessKeyId:
      process.env[`R2_${envKey}_ACCESS_KEY_ID`] ||
      process.env.BEAMFLARE_R2_ACCESS_KEY_ID ||
      process.env.AWS_ACCESS_KEY_ID ||
      "beamflare",
    secretAccessKey:
      process.env[`R2_${envKey}_SECRET_ACCESS_KEY`] ||
      process.env.BEAMFLARE_R2_SECRET_ACCESS_KEY ||
      process.env.AWS_SECRET_ACCESS_KEY ||
      "beamflare"
  }
}

const createS3R2BucketBinding = (s3: R2S3Config) => {
  const objectUrl = (key: string): URL => {
    const encodedKey = key
      .split("/")
      .map((seg) => encodeURIComponent(seg))
      .join("/")
    return new URL(`${s3.endpoint}/${encodeURIComponent(s3.bucket)}/${encodedKey}`)
  }

  const wrapBody = (key: string, bytes: Buffer, headers: Headers) => {
    const etag = (headers.get("etag") || `"${sha256Hex(bytes).slice(0, 16)}"`).replace(/^"|"$/g, "")
    const customMetadata: Record<string, string> = {}
    headers.forEach((v, k) => {
      if (k.startsWith("x-amz-meta-")) customMetadata[k.slice("x-amz-meta-".length)] = v
    })
    const httpMetadata: Record<string, string> = {}
    const ct = headers.get("content-type")
    if (ct) httpMetadata.contentType = ct
    const cc = headers.get("cache-control")
    if (cc) httpMetadata.cacheControl = cc
    const uploaded = headers.get("last-modified") ? new Date(headers.get("last-modified")!) : new Date()
    return {
      key,
      size: bytes.length,
      etag,
      httpEtag: `"${etag}"`,
      uploaded,
      httpMetadata,
      customMetadata,
      async text() {
        return bytes.toString("utf8")
      },
      async json() {
        return JSON.parse(bytes.toString("utf8"))
      },
      async arrayBuffer() {
        return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength)
      }
    }
  }

  return {
    async head(key: string) {
      const url = objectUrl(key)
      const headers = signAwsV4Request("HEAD", url, Buffer.alloc(0), {}, s3)
      const res = await fetch(url.toString(), { method: "HEAD", headers })
      if (res.status === 404) return null
      if (!res.ok) throw new Error(`R2 S3 HEAD '${key}' failed: ${res.status}`)
      const size = Number(res.headers.get("content-length") || 0)
      const etag = (res.headers.get("etag") || "").replace(/^"|"$/g, "")
      const customMetadata: Record<string, string> = {}
      res.headers.forEach((v, k) => {
        if (k.startsWith("x-amz-meta-")) customMetadata[k.slice("x-amz-meta-".length)] = v
      })
      return {
        key,
        size,
        etag,
        httpEtag: `"${etag}"`,
        uploaded: res.headers.get("last-modified") ? new Date(res.headers.get("last-modified")!) : new Date(),
        httpMetadata: res.headers.get("content-type") ? { contentType: res.headers.get("content-type")! } : {},
        customMetadata
      }
    },
    async get(key: string) {
      const url = objectUrl(key)
      const headers = signAwsV4Request("GET", url, Buffer.alloc(0), {}, s3)
      const res = await fetch(url.toString(), { method: "GET", headers })
      if (res.status === 404) return null
      if (!res.ok) throw new Error(`R2 S3 GET '${key}' failed: ${res.status}`)
      const bytes = Buffer.from(await res.arrayBuffer())
      return wrapBody(key, bytes, res.headers)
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
      const extra: Record<string, string> = {}
      if (options?.httpMetadata?.contentType) extra["content-type"] = String(options.httpMetadata.contentType)
      if (options?.httpMetadata?.cacheControl) extra["cache-control"] = String(options.httpMetadata.cacheControl)
      if (options?.customMetadata) {
        for (const [mk, mv] of Object.entries(options.customMetadata)) {
          extra[`x-amz-meta-${mk.toLowerCase()}`] = String(mv)
        }
      }
      const url = objectUrl(key)
      const headers = signAwsV4Request("PUT", url, bytes, extra, s3)
      const res = await fetch(url.toString(), { method: "PUT", headers, body: new Uint8Array(bytes) })
      if (!res.ok) throw new Error(`R2 S3 PUT '${key}' failed: ${res.status} ${await res.text()}`)
      return wrapBody(key, bytes, res.headers)
    },
    async delete(keyOrKeys: string | ReadonlyArray<string>) {
      const keys = Array.isArray(keyOrKeys) ? keyOrKeys : [keyOrKeys as string]
      await Promise.all(
        keys.map(async (k) => {
          const url = objectUrl(k)
          const headers = signAwsV4Request("DELETE", url, Buffer.alloc(0), {}, s3)
          await fetch(url.toString(), { method: "DELETE", headers })
        })
      )
    },
    async list(options?: { readonly prefix?: string; readonly limit?: number }) {
      const url = new URL(`${s3.endpoint}/${encodeURIComponent(s3.bucket)}`)
      url.searchParams.set("list-type", "2")
      if (options?.prefix) url.searchParams.set("prefix", options.prefix)
      if (options?.limit) url.searchParams.set("max-keys", String(options.limit))
      const headers = signAwsV4Request("GET", url, Buffer.alloc(0), {}, s3)
      const res = await fetch(url.toString(), { method: "GET", headers })
      if (!res.ok) throw new Error(`R2 S3 LIST failed: ${res.status}`)
      const xml = await res.text()
      const objects: Array<any> = []
      const itemRegex = /<Contents>([\s\S]*?)<\/Contents>/g
      let match: RegExpExecArray | null
      while ((match = itemRegex.exec(xml)) !== null) {
        const block = match[1]
        const key = block.match(/<Key>([^<]*)<\/Key>/)?.[1]
        if (!key) continue
        const size = Number(block.match(/<Size>(\d+)<\/Size>/)?.[1] || 0)
        const etag = (block.match(/<ETag>([^<]*)<\/ETag>/)?.[1] || "").replace(/&quot;|"/g, "")
        const lastMod = block.match(/<LastModified>([^<]*)<\/LastModified>/)?.[1]
        objects.push({
          key,
          size,
          etag,
          uploaded: lastMod ? new Date(lastMod) : new Date()
        })
      }
      const truncated = /<IsTruncated>true<\/IsTruncated>/.test(xml)
      return { objects, truncated, delimitedPrefixes: [] }
    }
  }
}

export const createR2BucketBinding = (opts?: R2BucketOptions) => {
  const bucketName = opts?.bucketName || "default"
  const s3Config = opts?.s3 ?? resolveS3ConfigFromEnv(bucketName)
  if (s3Config) {
    return createS3R2BucketBinding(s3Config)
  }

  const diskDir =
    opts?.dataDir && opts.dataDir !== ":memory:"
      ? path.join(opts.dataDir, "r2", bucketName.replace(/[^a-zA-Z0-9._-]/g, "_"))
      : null
  if (diskDir) fs.mkdirSync(diskDir, { recursive: true })

  const diskKeyFile = (key: string) => {
    const hash = sha256Hex(key)
    return {
      binPath: path.join(diskDir!, `${hash}.bin`),
      metaPath: path.join(diskDir!, `${hash}.meta.json`)
    }
  }

  const tbl = new Map<string, R2StoredObject>()

  // Hydrate ETS from durable local disk on startup
  if (diskDir) {
    for (const file of fs.readdirSync(diskDir)) {
      if (!file.endsWith(".meta.json")) continue
      try {
        const meta = JSON.parse(fs.readFileSync(path.join(diskDir, file), "utf8"))
        const binPath = path.join(diskDir, file.replace(/\.meta\.json$/, ".bin"))
        if (meta?.key && fs.existsSync(binPath)) {
          tbl.set(meta.key, {
            key: meta.key,
            bytes: fs.readFileSync(binPath),
            httpMetadata: meta.httpMetadata,
            customMetadata: meta.customMetadata,
            uploaded: new Date(meta.uploaded),
            etag: meta.etag
          })
        }
      } catch {}
    }
  }

  const readValueToBuffer = async (value: any): Promise<Buffer> => {
    if (value === null || value === undefined) return Buffer.alloc(0)
    if (typeof value === "string") return Buffer.from(value, "utf8")
    if (Buffer.isBuffer(value)) return value
    if (value instanceof ArrayBuffer) return Buffer.from(value)
    if (ArrayBuffer.isView(value)) {
      return Buffer.from(value.buffer, value.byteOffset, value.byteLength)
    }
    if (typeof value.getReader === "function") {
      const reader = value.getReader()
      const chunks: Array<Buffer> = []
      while (true) {
        const { done, value: chunk } = await reader.read()
        if (done) break
        if (chunk === undefined || chunk === null) continue
        if (typeof chunk === "string") chunks.push(Buffer.from(chunk, "utf8"))
        else if (Buffer.isBuffer(chunk)) chunks.push(chunk)
        else if (chunk instanceof ArrayBuffer) chunks.push(Buffer.from(chunk))
        else if (ArrayBuffer.isView(chunk)) {
          chunks.push(Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength))
        }
      }
      return chunks.length === 1 ? chunks[0] : Buffer.concat(chunks)
    }
    if (typeof value.arrayBuffer === "function") {
      return Buffer.from(await value.arrayBuffer())
    }
    return Buffer.from(String(value), "utf8")
  }

  const writeHttpMetadataOn = (meta: Record<string, string> | undefined, headers: Headers) => {
    if (!meta) return
    if (meta.contentType) headers.set("content-type", meta.contentType)
    if (meta.contentLanguage) headers.set("content-language", meta.contentLanguage)
    if (meta.contentDisposition) headers.set("content-disposition", meta.contentDisposition)
    if (meta.contentEncoding) headers.set("content-encoding", meta.contentEncoding)
    if (meta.cacheControl) headers.set("cache-control", meta.cacheControl)
    if (meta.cacheExpiry) headers.set("expires", String(meta.cacheExpiry))
  }

  const toHeadObject = (obj: R2StoredObject) => ({
    key: obj.key,
    version: obj.etag,
    size: obj.bytes.length,
    etag: obj.etag,
    httpEtag: `"${obj.etag}"`,
    checksums: { toJSON: () => ({}) },
    uploaded: obj.uploaded,
    httpMetadata: obj.httpMetadata ?? {},
    customMetadata: obj.customMetadata ?? {},
    writeHttpMetadata(headers: Headers) {
      writeHttpMetadataOn(obj.httpMetadata, headers)
    }
  })

  const toBodyObject = (obj: R2StoredObject) => {
    let bodyUsed = false
    let cachedStream: ReadableStream<Uint8Array> | null = null
    return {
      ...toHeadObject(obj),
      get bodyUsed() {
        return bodyUsed
      },
      get body(): ReadableStream<Uint8Array> {
        if (!cachedStream) {
          const bytes = obj.bytes
          cachedStream = new ReadableStream<Uint8Array>({
            start(ctrl) {
              if (bytes.length > 0) {
                ctrl.enqueue(new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength))
              }
              ctrl.close()
            }
          })
        }
        return cachedStream
      },
      text() {
        bodyUsed = true
        return Promise.resolve(obj.bytes.toString("utf8"))
      },
      json() {
        bodyUsed = true
        return Promise.resolve(JSON.parse(obj.bytes.toString("utf8")))
      },
      arrayBuffer() {
        bodyUsed = true
        return Promise.resolve(
          obj.bytes.buffer.slice(obj.bytes.byteOffset, obj.bytes.byteOffset + obj.bytes.byteLength)
        )
      },
      bytes() {
        bodyUsed = true
        return Promise.resolve(new Uint8Array(obj.bytes.buffer, obj.bytes.byteOffset, obj.bytes.byteLength))
      },
      blob() {
        bodyUsed = true
        return Promise.resolve(
          new Blob([new Uint8Array(obj.bytes.buffer, obj.bytes.byteOffset, obj.bytes.byteLength) as any], {
            type: obj.httpMetadata?.contentType ?? ""
          })
        )
      }
    }
  }

  const storeObject = (key: string, bytes: Buffer, options?: any): R2StoredObject => {
    const obj: R2StoredObject = {
      key,
      bytes,
      httpMetadata: options?.httpMetadata,
      customMetadata: options?.customMetadata,
      uploaded: new Date(),
      etag: sha256Hex(bytes).slice(0, 32)
    }
    tbl.set(key, obj)
    if (diskDir) {
      const { binPath, metaPath } = diskKeyFile(key)
      fs.writeFileSync(binPath, bytes)
      fs.writeFileSync(
        metaPath,
        JSON.stringify({
          key: obj.key,
          httpMetadata: obj.httpMetadata,
          customMetadata: obj.customMetadata,
          uploaded: obj.uploaded.toISOString(),
          etag: obj.etag
        })
      )
    }
    return obj
  }

  const multipartUploads = new Map<
    string,
    { readonly key: string; readonly options?: any; readonly parts: Map<number, { readonly bytes: Buffer; readonly etag: string }> }
  >()

  const makeMultipartHandle = (key: string, uploadId: string) => ({
    key,
    uploadId,
    async uploadPart(partNumber: number, value: any) {
      const rec = multipartUploads.get(uploadId)
      if (!rec) throw new Error(`R2 multipart upload '${uploadId}' not found`)
      const bytes = await readValueToBuffer(value)
      const etag = sha256Hex(bytes).slice(0, 32)
      rec.parts.set(partNumber, { bytes, etag })
      return { partNumber, etag }
    },
    async complete(uploadedParts: ReadonlyArray<{ readonly partNumber: number; readonly etag: string }>) {
      const rec = multipartUploads.get(uploadId)
      if (!rec) throw new Error(`R2 multipart upload '${uploadId}' not found`)
      const sorted = [...uploadedParts].sort((a, b) => a.partNumber - b.partNumber)
      const bufs: Array<Buffer> = []
      for (const p of sorted) {
        const part = rec.parts.get(p.partNumber)
        if (!part) throw new Error(`Missing part ${p.partNumber} for upload '${uploadId}'`)
        bufs.push(part.bytes)
      }
      multipartUploads.delete(uploadId)
      return toHeadObject(storeObject(key, Buffer.concat(bufs), rec.options))
    },
    async abort() {
      multipartUploads.delete(uploadId)
    }
  })

  return {
    head(key: string) {
      const obj = tbl.get(key)
      return Promise.resolve(obj ? toHeadObject(obj) : null)
    },
    get(key: string) {
      const obj = tbl.get(key)
      return Promise.resolve(obj ? toBodyObject(obj) : null)
    },
    put(key: string, value: any, options?: any) {
      if (value && (typeof value.getReader === "function" || typeof value.arrayBuffer === "function")) {
        return readValueToBuffer(value).then((bytes) => toBodyObject(storeObject(key, bytes, options)))
      }
      const bytes =
        value === null || value === undefined
          ? Buffer.alloc(0)
          : typeof value === "string"
          ? Buffer.from(value, "utf8")
          : Buffer.isBuffer(value)
          ? value
          : value instanceof ArrayBuffer
          ? Buffer.from(value)
          : Buffer.from(value.buffer, value.byteOffset, value.byteLength)
      return Promise.resolve(toBodyObject(storeObject(key, bytes, options)))
    },
    delete(keyOrKeys: string | ReadonlyArray<string>) {
      const keys = Array.isArray(keyOrKeys) ? keyOrKeys : [keyOrKeys as string]
      for (const k of keys) {
        tbl.delete(k)
        if (diskDir) {
          const { binPath, metaPath } = diskKeyFile(k)
          try { fs.unlinkSync(binPath) } catch {}
          try { fs.unlinkSync(metaPath) } catch {}
        }
      }
      return Promise.resolve()
    },
    list(options?: {
      readonly prefix?: string
      readonly delimiter?: string
      readonly limit?: number
      readonly cursor?: string
      readonly include?: ReadonlyArray<string>
    }) {
      const prefix = options?.prefix ?? ""
      const delimiter = options?.delimiter
      const limit = options?.limit ?? 1000
      const startIdx = options?.cursor ? Math.max(0, parseInt(options.cursor, 10) || 0) : 0
      const includeHttp = options?.include?.includes("httpMetadata") ?? false
      const includeCustom = options?.include?.includes("customMetadata") ?? false

      const matchedKeys: Array<string> = []
      const delimitedSet = new Set<string>()
      for (const k of tbl.keys()) {
        if (prefix && !k.startsWith(prefix)) continue
        if (delimiter) {
          const dIdx = k.indexOf(delimiter, prefix.length)
          if (dIdx >= 0) {
            delimitedSet.add(k.slice(0, dIdx + delimiter.length))
            continue
          }
        }
        matchedKeys.push(k)
      }
      matchedKeys.sort()
      const slice = matchedKeys.slice(startIdx, startIdx + limit)
      const objects = slice.map((k) => {
        const obj = tbl.get(k)!
        const item: Record<string, unknown> = {
          key: obj.key,
          version: obj.etag,
          size: obj.bytes.length,
          etag: obj.etag,
          httpEtag: `"${obj.etag}"`,
          uploaded: obj.uploaded
        }
        if (includeHttp) item.httpMetadata = obj.httpMetadata ?? {}
        if (includeCustom) item.customMetadata = obj.customMetadata ?? {}
        return item
      })
      const truncated = startIdx + limit < matchedKeys.length
      return Promise.resolve({
        objects,
        truncated,
        ...(truncated ? { cursor: String(startIdx + limit) } : {}),
        delimitedPrefixes: [...delimitedSet].sort()
      })
    },
    createMultipartUpload(key: string, options?: any) {
      const uploadId = crypto.randomBytes(12).toString("hex")
      multipartUploads.set(uploadId, { key, options, parts: new Map() })
      return Promise.resolve(makeMultipartHandle(key, uploadId))
    },
    resumeMultipartUpload(key: string, uploadId: string) {
      return makeMultipartHandle(key, uploadId)
    }
  }
}

// ===========================================================================
// 6. Cloudflare Workers Cache API (`globalThis.caches`: `default` + `open()`)
// ===========================================================================

export { createCloudflareCacheStorage as createCachesGlobal } from "./CacheBinding"
