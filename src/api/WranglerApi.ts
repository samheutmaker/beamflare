import { execFileSync } from "node:child_process"
import crypto from "node:crypto"
import fs from "node:fs"
import os from "node:os"
import path from "node:path"
import { ETS as RawETS, HotReload as RawHotReload } from "sunbeam"
import type { AssetsConfig, AssetsStore, AssetsSyncPayload } from "../bindings/AssetsStore"
import type { RouteEntry } from "../routing/RouteTable"
import type { DurableObjectBindingConfig, WorkerHandler } from "../types"

export interface MultipartPart {
  readonly name: string
  readonly filename?: string
  readonly contentType: string
  readonly data: Buffer
}

export interface ExtraBindingSpec {
  readonly type:
    | "ratelimit"
    | "analytics_engine"
    | "service"
    | "version_metadata"
    | "kv_namespace"
    | "r2_bucket"
    | "hyperdrive"
    | "assets"
    | "d1"
    | "queue"
    | "workflow"
  readonly name: string
  readonly limit?: number
  readonly period?: number
  readonly dataset?: string
  readonly service?: string
  readonly entrypoint?: string
  readonly namespaceId?: string
  readonly bucketName?: string
  readonly hyperdriveId?: string
  readonly databaseId?: string
  readonly queueName?: string
  readonly workflowName?: string
  readonly className?: string
  readonly scriptName?: string
}

export interface DeployedScriptRecord {
  readonly scriptName: string
  readonly version: number
  readonly etag: string
  readonly deploymentId: string
  readonly mainModule: string
  readonly worker: WorkerHandler<any>
  readonly scheduledHandler?: (
    controller: { readonly scheduledTime: number; readonly cron: string; noRetry(): void },
    env: any,
    ctx: any
  ) => Promise<void> | void
  readonly tailHandler?: (events: ReadonlyArray<any>, env: any, ctx: any) => Promise<void> | void
  readonly queueHandler?: (batch: any, env: any, ctx: any) => Promise<void> | void
  readonly workflowClasses?: Record<string, new (ctx: any, env: any) => any>
  readonly tailConsumers: ReadonlyArray<string>
  readonly durableObjects: ReadonlyArray<DurableObjectBindingConfig>
  readonly extraBindings: ReadonlyArray<ExtraBindingSpec>
  readonly entrypoints?: Record<string, any>
  readonly otelRegistry?: Record<string, unknown>
  readonly assets?: AssetsSyncPayload
  readonly vars: Record<string, unknown>
  readonly beamDir: string
  readonly beamFiles: ReadonlyArray<{ readonly name: string; readonly bytesBase64: string }>
  readonly entryModAtom: string
  readonly needsIsolatePool?: boolean
  readonly deployedAt: number
}

export interface WranglerDeployCallbacks {
  readonly onDeployed: (record: DeployedScriptRecord) => Promise<void>
  readonly assetsStore?: AssetsStore
  readonly onSecretPut?: (scriptName: string, name: string, value: string) => Promise<void>
  readonly onSecretDelete?: (scriptName: string, name: string) => Promise<void>
  readonly listSecrets?: (scriptName: string) => ReadonlyArray<string>
  readonly onRouteUpsert?: (route: RouteEntry) => Promise<void>
  readonly onRouteDelete?: (id: string) => Promise<void>
  readonly listRoutes?: () => ReadonlyArray<RouteEntry>
  readonly onSchedulesPut?: (scriptName: string, crons: ReadonlyArray<string>) => Promise<void>
  readonly onKvBulkPut?: (
    namespaceId: string,
    entries: ReadonlyArray<{
      readonly key: string
      readonly value: string
      readonly base64?: boolean
      readonly expiration?: number
      readonly expiration_ttl?: number
      readonly metadata?: unknown
    }>
  ) => Promise<void>
  readonly onKvGet?: (namespaceId: string, key: string) => Promise<string | null>
  readonly onKvDelete?: (namespaceId: string, key: string) => Promise<void>
  readonly onD1Query?: (
    databaseId: string,
    sql: string,
    params?: ReadonlyArray<unknown>
  ) => Promise<{ readonly results: ReadonlyArray<unknown>; readonly success: true; readonly meta: Record<string, unknown> }>
  readonly onQueueConsumerPut?: (consumer: {
    readonly queueName: string
    readonly scriptName: string
    readonly maxBatchSize?: number
    readonly maxBatchTimeoutSec?: number
    readonly maxRetries?: number
    readonly retryDelaySec?: number
    readonly deadLetterQueue?: string
  }) => Promise<void>
  readonly listQueueConsumers?: () => ReadonlyArray<{
    readonly queueName: string
    readonly scriptName: string
    readonly maxBatchSize?: number
    readonly maxBatchTimeoutSec?: number
    readonly maxRetries?: number
    readonly retryDelaySec?: number
    readonly deadLetterQueue?: string
  }>
  readonly listVersions?: (scriptName: string) => ReadonlyArray<{
    readonly version: number
    readonly deploymentId: string
    readonly etag: string
    readonly deployedAt: number
    readonly active: boolean
  }>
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

export class WorkerEntrypoint {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
  }
}

export class WorkflowEntrypoint {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
  }
}

export class RpcTarget {}

export const env = new Proxy({}, {
  get(_t, prop) {
    const cur = globalThis.__beamflare_env;
    return cur ? cur[prop] : undefined;
  },
  has(_t, prop) {
    const cur = globalThis.__beamflare_env;
    return cur ? prop in cur : false;
  },
  ownKeys() {
    const cur = globalThis.__beamflare_env;
    return cur ? Reflect.ownKeys(cur) : [];
  },
  getOwnPropertyDescriptor(_t, prop) {
    const cur = globalThis.__beamflare_env;
    if (cur && prop in cur) {
      return { configurable: true, enumerable: true, value: cur[prop], writable: true };
    }
    return undefined;
  }
});

export function waitUntil(promise) {
  if (promise && typeof promise.catch === "function") {
    promise.catch(() => {});
  }
}

export class NonRetryableError extends Error {
  constructor(message, name = "NonRetryableError") {
    super(message);
    this.name = name;
    if (message !== undefined) this.message = String(message);
  }
}

export const exports = {};
`

const CF_WORKFLOWS_SHIM = `
export class NonRetryableError extends Error {
  constructor(message, name = "NonRetryableError") {
    super(message);
    this.name = name;
    if (message !== undefined) this.message = String(message);
  }
}

export class WorkflowEntrypoint {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
  }
}
`

const CF_EMAIL_SHIM = `
export class EmailMessage {
  constructor(from, to, raw) {
    this.from = from;
    this.to = to;
    this.raw = raw;
  }
}
`

const CF_SOCKETS_SHIM = `
export function connect(_address, _options) {
  throw new Error("cloudflare:sockets connect() is not configured for this worker");
}
`

export const OTEL_GLOBAL_SYM = Symbol.for("opentelemetry.js.api.1")
export const POOL_DISPOSE_SYM = Symbol.for("beamflare.isolatePool.dispose")

export const disposeWorkerPool = (worker: WorkerHandler<any> | undefined): void => {
  const fn = (worker as any)?.[POOL_DISPOSE_SYM]
  if (typeof fn === "function") {
    try {
      fn()
    } catch {}
  }
}

const parsePrewarmIsolates = (maxIsolates: number): number => {
  const raw = process.env.BEAMFLARE_PREWARM_ISOLATES
  if (raw === undefined || raw === "") return Math.min(4, maxIsolates)
  const parsed = Number.parseInt(raw, 10)
  if (!Number.isFinite(parsed) || parsed <= 0) return 0
  return Math.min(parsed, maxIsolates)
}

// ===========================================================================
// Worker Default Export Runtime (plain object OR WorkerEntrypoint subclass)
// + Named Entrypoints collection for Worker-to-Worker RPC
// ===========================================================================

const workerProtoChainHasBase = (val: any, baseName: string): boolean => {
  if (typeof val !== "function") return false
  let cur = val.prototype
  while (cur && cur !== Object.prototype) {
    if (cur.constructor?.name === baseName) return true
    cur = Object.getPrototypeOf(cur)
  }
  return false
}

export const collectWorkerEntrypoints = (
  modExports: Record<string, any>,
  rawDefault: any,
  excludedNames?: ReadonlySet<string>
): Record<string, any> => {
  const out: Record<string, any> = {}
  if (typeof rawDefault === "function" || (rawDefault && typeof rawDefault === "object")) {
    out.default = rawDefault
  }
  for (const [name, val] of Object.entries(modExports ?? {})) {
    if (name === "default" || excludedNames?.has(name)) continue
    if (typeof val !== "function") continue
    const proto = val.prototype
    if (!proto || typeof proto !== "object") continue
    if (workerProtoChainHasBase(val, "DurableObject") || workerProtoChainHasBase(val, "WorkflowEntrypoint")) {
      continue
    }
    const isWorkerEntrypoint = workerProtoChainHasBase(val, "WorkerEntrypoint")
    let hasMethods = false
    let cur = proto
    while (cur && cur !== Object.prototype) {
      for (const k of Object.getOwnPropertyNames(cur)) {
        if (k !== "constructor" && typeof (cur as any)[k] === "function") {
          hasMethods = true
          break
        }
      }
      if (hasMethods) break
      cur = Object.getPrototypeOf(cur)
    }
    if (isWorkerEntrypoint || hasMethods) {
      out[name] = val
    }
  }
  return out
}

export const createDefaultExportRuntime = (
  rawDefault: any,
  scriptName: string,
  isolatedOtel: Record<string, unknown>
): {
  readonly baseWorker: WorkerHandler<any>
  readonly scheduledHandler?: (
    controller: { readonly scheduledTime: number; readonly cron: string; noRetry(): void },
    env: any,
    ctx: any
  ) => Promise<void> | void
  readonly tailHandler?: (events: ReadonlyArray<any>, env: any, ctx: any) => Promise<void> | void
  readonly queueHandler?: (batch: any, env: any, ctx: any) => Promise<void> | void
} => {
  const isClass = typeof rawDefault === "function"
  const proto = isClass ? rawDefault.prototype : null
  const protoHas = (name: string): boolean => isClass && !!proto && typeof (proto as any)[name] === "function"
  const objHas = (name: string): boolean => !isClass && !!rawDefault && typeof rawDefault[name] === "function"
  const hasFetch = isClass ? protoHas("fetch") : objHas("fetch")
  const hasScheduled = isClass ? protoHas("scheduled") : objHas("scheduled")
  const hasTail = isClass ? protoHas("tail") : objHas("tail")
  const hasQueue = isClass ? protoHas("queue") : objHas("queue")

  let classHasPrototypeMethod = false
  if (isClass && proto) {
    let cur = proto
    while (cur && cur !== Object.prototype && !classHasPrototypeMethod) {
      for (const k of Object.getOwnPropertyNames(cur)) {
        if (k !== "constructor" && typeof (cur as any)[k] === "function") {
          classHasPrototypeMethod = true
          break
        }
      }
      cur = Object.getPrototypeOf(cur)
    }
  }
  const validDefault = isClass
    ? classHasPrototypeMethod || workerProtoChainHasBase(rawDefault, "WorkerEntrypoint")
    : hasFetch || hasTail || hasScheduled || hasQueue
  if (!rawDefault || !validDefault) {
    throw new Error(
      `Deployed script '${scriptName}' default export must implement fetch, tail, scheduled, or queue`
    )
  }

  const runWithOtel = (fn: () => any): any => {
    const prev = (globalThis as any)[OTEL_GLOBAL_SYM]
    ;(globalThis as any)[OTEL_GLOBAL_SYM] = isolatedOtel
    try {
      const out = fn()
      if (out && typeof (out as any).then === "function") {
        return Promise.resolve(out).finally(() => {
          ;(globalThis as any)[OTEL_GLOBAL_SYM] = prev
        })
      }
      ;(globalThis as any)[OTEL_GLOBAL_SYM] = prev
      return out
    } catch (err) {
      ;(globalThis as any)[OTEL_GLOBAL_SYM] = prev
      throw err
    }
  }

  let baseWorker: WorkerHandler<any>
  if (isClass) {
    baseWorker = {
      fetch: (request: Request, env: any, ctx: any) => {
        if (hasFetch) {
          return new rawDefault(ctx, env).fetch(request)
        }
        return (async () => {
          const url = new URL(request.url)
          if (url.pathname === "/__tail" && hasTail) {
            const events = request.method === "POST" ? await request.json() : []
            const inst = new rawDefault(ctx, env)
            await inst.tail(events)
            return new Response(JSON.stringify({ ok: true, handler: "tail" }), {
              status: 200,
              headers: { "content-type": "application/json" }
            })
          }
          if (url.pathname === "/__scheduled" && hasScheduled) {
            const inst = new rawDefault(ctx, env)
            await inst.scheduled({ scheduledTime: Date.now(), cron: "", noRetry() {} })
            return new Response(JSON.stringify({ ok: true, handler: "scheduled" }), {
              status: 200,
              headers: { "content-type": "application/json" }
            })
          }
          const inst = new rawDefault(ctx, env)
          const methods = new Set<string>()
          let cur = proto
          while (cur && cur !== Object.prototype) {
            for (const k of Object.getOwnPropertyNames(cur)) {
              if (k !== "constructor" && typeof (cur as any)[k] === "function") methods.add(k)
            }
            cur = Object.getPrototypeOf(cur)
          }
          return new Response(
            JSON.stringify({ ok: true, script: scriptName, handlers: [...methods] }),
            { status: 200, headers: { "content-type": "application/json" } }
          )
        })()
      }
    }
  } else if (hasFetch) {
    baseWorker = rawDefault
  } else {
    baseWorker = {
      fetch: async (request: Request, env: any, ctx: any) => {
        const url = new URL(request.url)
        if (url.pathname === "/__tail" && typeof rawDefault.tail === "function") {
          const events = request.method === "POST" ? await request.json() : []
          await rawDefault.tail(events, env, ctx)
          return new Response(JSON.stringify({ ok: true, handler: "tail" }), {
            status: 200,
            headers: { "content-type": "application/json" }
          })
        }
        if (url.pathname === "/__scheduled" && typeof rawDefault.scheduled === "function") {
          await rawDefault.scheduled({ scheduledTime: Date.now(), cron: "" }, env, ctx)
          return new Response(JSON.stringify({ ok: true, handler: "scheduled" }), {
            status: 200,
            headers: { "content-type": "application/json" }
          })
        }
        return new Response(
          JSON.stringify({
            ok: true,
            script: scriptName,
            handlers: Object.keys(rawDefault).filter((k) => typeof rawDefault[k] === "function")
          }),
          { status: 200, headers: { "content-type": "application/json" } }
        )
      }
    }
  }

  const scheduledHandler = hasScheduled
    ? async (controller: any, env: any, ctx: any) => {
        return runWithOtel(() =>
          isClass ? new rawDefault(ctx, env).scheduled(controller) : rawDefault.scheduled(controller, env, ctx)
        )
      }
    : undefined

  const tailHandler = hasTail
    ? async (events: ReadonlyArray<any>, env: any, ctx: any) => {
        return runWithOtel(() =>
          isClass ? new rawDefault(ctx, env).tail(events) : rawDefault.tail(events, env, ctx)
        )
      }
    : undefined

  const queueHandler = hasQueue
    ? async (batch: any, env: any, ctx: any) => {
        return runWithOtel(() =>
          isClass ? new rawDefault(ctx, env).queue(batch) : rawDefault.queue(batch, env, ctx)
        )
      }
    : undefined

  return { baseWorker, scheduledHandler, tailHandler, queueHandler }
}

// Long-lived ETS tables owned by the boot process (never destroyed when a deploy HTTP handler exits!)
const POOL_BUSY_ETS: any = typeof RawETS?.create === "function" ? RawETS.create() : null
const POOL_ISO_ETS: any = typeof RawETS?.create === "function" ? RawETS.create() : null
let nextPoolId = 1

export const wrapWorkerWithIsolatedOtel = (
  worker: WorkerHandler<any>,
  otelRegistry: Record<string, unknown>,
  entryModAtom?: string,
  isolateEntry0Globals?: boolean
): WorkerHandler<any> => {
  const canPool =
    Boolean(entryModAtom) &&
    typeof (RawHotReload as any).instantiateIsolated === "function" &&
    POOL_BUSY_ETS !== null &&
    POOL_ISO_ETS !== null

  if (!canPool) {
    // Zero-overhead synchronous fast path for standard multicore-safe Workers (D1, Queues,
    // Hono, Astro, Next.js, NodeWarden, R2-Explorer): avoids an extra async_spawn per request!
    return {
      ...worker,
      fetch: (request: Request, env: any, ctx: any): Promise<Response> | Response => {
        const prev = (globalThis as any)[OTEL_GLOBAL_SYM]
        if (prev === otelRegistry) return worker.fetch(request, env, ctx)
        ;(globalThis as any)[OTEL_GLOBAL_SYM] = otelRegistry
        try {
          const out = worker.fetch(request, env, ctx)
          if (out && typeof (out as any).then === "function") {
            return (out as Promise<Response>).then(
              (res) => {
                ;(globalThis as any)[OTEL_GLOBAL_SYM] = prev
                return res
              },
              (err) => {
                ;(globalThis as any)[OTEL_GLOBAL_SYM] = prev
                throw err
              }
            )
          }
          ;(globalThis as any)[OTEL_GLOBAL_SYM] = prev
          return out
        } catch (err) {
          ;(globalThis as any)[OTEL_GLOBAL_SYM] = prev
          throw err
        }
      }
    }
  }

  // Per-Worker Isolate Pool (1 -> up to CPU count single-threaded isolates, lock-free ETS acquire):
  // Each isolate owns its own module-level state AND its own turn-locked Erlang microtask loop
  // (`createIsolateLoop`), delivering 100% V8-equivalent single-threaded isolate semantics per
  // request (zero Zod v4 `_zodDesc` / Svelte 5 `ssr_context` races) across all BEAM CPU cores!
  // Pre-warms `PREWARM_ISOLATES` (default 4) asynchronously after deploy and scales up
  // non-blockingly under burst load so cold bursts never stall on synchronous instantiation.
  const MAX_ISOLATES = Math.min(16, Math.max(4, os.cpus().length))
  const PREWARM_ISOLATES = parsePrewarmIsolates(MAX_ISOLATES)
  const MAX_CONCURRENT_PREWARM = Math.min(3, Math.max(1, PREWARM_ISOLATES - 1))
  const MAX_CONCURRENT_GROW = Math.min(4, Math.max(2, Math.floor(MAX_ISOLATES / 2)))
  const poolId = nextPoolId++
  const cntKey = `c:${poolId}`
  const warmingKey = `wg:${poolId}`
  const keyFor = (idx: number) => `${poolId}:${idx}`
  const k0 = keyFor(0)
  const createIsolateLoop: ((isolateGlobals?: boolean) => unknown) | undefined = (RawHotReload as any).createIsolateLoop
  const stopIsolateLoop: ((loop: unknown) => void) | undefined = (RawHotReload as any).stopIsolateLoop
  const instantiateIsolatedAsync: ((modAtom: string, loop?: unknown) => Promise<any>) | undefined =
    (RawHotReload as any).instantiateIsolatedAsync
  const withIsolatedTurn: ((loop: unknown, fn: () => any) => any) | undefined = (RawHotReload as any).withIsolatedTurn

  interface IsolateEntry {
    readonly worker: WorkerHandler<any>
    readonly loop: unknown
  }

  let disposed = false
  const prewarmTimers = new Set<any>()

  const entry0Loop = createIsolateLoop ? createIsolateLoop(Boolean(isolateEntry0Globals)) : undefined
  let entry0Worker = worker
  if (isolateEntry0Globals && entry0Loop && typeof (RawHotReload as any).instantiateIsolated === "function") {
    try {
      const modExports0: any = (RawHotReload as any).instantiateIsolated(entryModAtom, entry0Loop)
      const def0 = modExports0?.default ?? modExports0
      if (typeof def0?.fetch === "function") entry0Worker = def0
    } catch {}
  }
  const entry0: IsolateEntry = { worker: entry0Worker, loop: entry0Loop }
  POOL_ISO_ETS.set(k0, entry0)
  POOL_ISO_ETS.set(cntKey, 1)

  const wTailKey = `wt:${poolId}`
  const wHeadKey = `wh:${poolId}`
  const waiterKey = (seq: number) => `w:${poolId}:${seq}`

  const stopLoopSafe = (loop: unknown): void => {
    if (stopIsolateLoop && loop) {
      try {
        stopIsolateLoop(loop)
      } catch {}
    }
  }

  const hasPendingWaiters = (): boolean => {
    const tail: number = POOL_BUSY_ETS.get(wTailKey) || 0
    if (tail <= 0) return false
    const head: number = POOL_BUSY_ETS.get(wHeadKey) || 1
    return head <= tail
  }

  const disposedFallbackSlot = (): { readonly key: string; readonly entry: IsolateEntry } => ({
    key: "",
    entry: { worker, loop: undefined }
  })

  const releaseSlot = (key: string, entry: IsolateEntry): void => {
    if (key === "") return
    if (disposed) {
      POOL_ISO_ETS.delete(key)
      POOL_BUSY_ETS.delete(key)
      stopLoopSafe(entry.loop)
      return
    }
    const tail: number = POOL_BUSY_ETS.get(wTailKey) || 0
    if (tail > 0) {
      const startHead: number = POOL_BUSY_ETS.get(wHeadKey) || 1
      let firstMiss = -1
      for (let seq = startHead; seq <= tail; seq++) {
        const resolver = POOL_BUSY_ETS.take(waiterKey(seq)) as
          | ((slot: { readonly key: string; readonly entry: IsolateEntry }) => void)
          | undefined
        if (resolver !== undefined) {
          if (firstMiss === -1) POOL_BUSY_ETS.set(wHeadKey, seq + 1)
          resolver({ key, entry })
          return
        }
        if (firstMiss === -1) firstMiss = seq
      }
      // Advance wHeadKey past completed slots strictly before `tail`, never past `tail` itself
      // so a waiter that just incremented wTailKey and hasn't inserted yet can never be skipped.
      if (startHead < tail) {
        POOL_BUSY_ETS.set(wHeadKey, tail)
      }
    }
    POOL_BUSY_ETS.delete(key)
  }

  const startSlotWarmAsync = (idx: number, k: string): void => {
    if (disposed) {
      POOL_BUSY_ETS.updateCounter(warmingKey, -1, 0)
      POOL_BUSY_ETS.delete(k)
      return
    }
    const loop = createIsolateLoop ? createIsolateLoop(true) : undefined
    const finishReady = (modExports: any) => {
      POOL_BUSY_ETS.updateCounter(warmingKey, -1, 0)
      if (disposed) {
        POOL_BUSY_ETS.delete(k)
        stopLoopSafe(loop)
        return
      }
      const def = modExports?.default ?? modExports
      const isoWorker = typeof def?.fetch === "function" ? def : worker
      const entry: IsolateEntry = { worker: isoWorker, loop }
      POOL_ISO_ETS.set(k, entry)
      const prevCnt: number = POOL_ISO_ETS.get(cntKey) || 1
      if (idx + 1 > prevCnt) POOL_ISO_ETS.set(cntKey, idx + 1)
      releaseSlot(k, entry)
      // Chain next pre-warm or demand-grow slot cleanly without stampeding
      if (!disposed) {
        if (hasPendingWaiters()) {
          kickAsyncWarm(MAX_ISOLATES, MAX_CONCURRENT_GROW)
        } else if (PREWARM_ISOLATES > 1 && (POOL_ISO_ETS.get(cntKey) || 1) < PREWARM_ISOLATES) {
          kickAsyncWarm(PREWARM_ISOLATES, MAX_CONCURRENT_PREWARM)
        }
      }
    }
    const finishError = () => {
      POOL_BUSY_ETS.updateCounter(warmingKey, -1, 0)
      POOL_BUSY_ETS.delete(k)
      stopLoopSafe(loop)
    }
    if (instantiateIsolatedAsync && entryModAtom) {
      try {
        instantiateIsolatedAsync(entryModAtom, loop).then(finishReady, finishError)
      } catch {
        finishError()
      }
    } else {
      try {
        const modExports: any = (RawHotReload as any).instantiateIsolated(entryModAtom, loop)
        finishReady(modExports)
      } catch {
        finishError()
      }
    }
  }

  // Deduplicated non-blocking slot warmer: claims uncreated slots atomically via
  // `POOL_BUSY_ETS.insertNew(k, 1)` up to `targetCount` with at most `maxConcurrent`
  // simultaneous `instantiateIsolatedAsync` calls in flight.
  const kickAsyncWarm = (targetCount: number, maxConcurrent: number): void => {
    if (disposed || targetCount <= 1 || maxConcurrent <= 0) return
    const limit = Math.min(targetCount, MAX_ISOLATES)
    for (let idx = 1; idx < limit; idx++) {
      if (disposed) return
      const curWarming: number = POOL_BUSY_ETS.get(warmingKey) || 0
      if (curWarming >= maxConcurrent) return
      const k = keyFor(idx)
      if (POOL_ISO_ETS.get(k) !== undefined) continue
      if (POOL_BUSY_ETS.insertNew(k, 1)) {
        if (POOL_ISO_ETS.get(k) !== undefined) {
          POOL_BUSY_ETS.delete(k)
          continue
        }
        const nowWarming: number = POOL_BUSY_ETS.updateCounter(warmingKey, 1, 0)
        if (nowWarming > maxConcurrent) {
          POOL_BUSY_ETS.updateCounter(warmingKey, -1, 0)
          POOL_BUSY_ETS.delete(k)
          return
        }
        startSlotWarmAsync(idx, k)
      }
    }
  }

  // Schedule asynchronous background pre-warming right after deploy/restore so
  // `wrangler deploy` and `activateDeployedRecord` return immediately (+0ms)!
  if (PREWARM_ISOLATES > 1 && instantiateIsolatedAsync) {
    const t = setTimeout(() => {
      prewarmTimers.delete(t)
      if (!disposed) {
        kickAsyncWarm(PREWARM_ISOLATES, MAX_CONCURRENT_PREWARM)
      }
    }, 15)
    prewarmTimers.add(t)
  }

  const tryAcquireExistingSync = (): { readonly key: string; readonly entry: IsolateEntry } | null => {
    const curCount: number = POOL_ISO_ETS.get(cntKey) || 1
    for (let idx = 0; idx < curCount; idx++) {
      const k = keyFor(idx)
      if (POOL_BUSY_ETS.insertNew(k, 1)) {
        const existing: IsolateEntry | undefined = POOL_ISO_ETS.get(k)
        if (existing) return { key: k, entry: existing }
        POOL_BUSY_ETS.delete(k)
      }
    }
    return null
  }

  const acquireSlot = async (): Promise<{ readonly key: string; readonly entry: IsolateEntry }> => {
    while (true) {
      if (disposed) return disposedFallbackSlot()
      const immediate = tryAcquireExistingSync()
      if (immediate !== null) return immediate
      // Trigger non-blocking background scale-up (deduplicated & capped) instead of
      // stalling the request path on synchronous `instantiateIsolated`!
      if (!disposed) {
        const curCount: number = POOL_ISO_ETS.get(cntKey) || 1
        if (curCount < MAX_ISOLATES) {
          kickAsyncWarm(MAX_ISOLATES, MAX_CONCURRENT_GROW)
        }
      }
      const slot = await new Promise<{ readonly key: string; readonly entry: IsolateEntry } | null>((resolve) => {
        let settled = false
        const finish = (val: { readonly key: string; readonly entry: IsolateEntry } | null) => {
          if (settled) return
          settled = true
          resolve(val)
        }
        const seq: number = POOL_BUSY_ETS.updateCounter(wTailKey, 1, 0)
        const wk = waiterKey(seq)
        const retractAdvanceHead = () => {
          const curHead: number = POOL_BUSY_ETS.get(wHeadKey) || 1
          if (curHead === seq) POOL_BUSY_ETS.set(wHeadKey, seq + 1)
        }
        const wrappedResolve = (s: { readonly key: string; readonly entry: IsolateEntry }) => {
          if (settled) {
            releaseSlot(s.key, s.entry)
            return
          }
          clearTimeout(fallbackTimer)
          finish(s)
        }
        const fallbackTimer = setTimeout(() => {
          if (!settled && POOL_BUSY_ETS.take(wk) !== undefined) {
            retractAdvanceHead()
            finish(null)
          }
        }, 2)
        POOL_BUSY_ETS.set(wk, wrappedResolve)
        // Dekker re-check: if a slot was released concurrently before our waiter was visible,
        // claim it atomically and retract our waiter entry immediately.
        const raced = tryAcquireExistingSync()
        if (raced !== null) {
          if (POOL_BUSY_ETS.take(wk) !== undefined) {
            retractAdvanceHead()
            clearTimeout(fallbackTimer)
            finish(raced)
          } else {
            releaseSlot(raced.key, raced.entry)
          }
        }
      })
      if (slot !== null) return slot
    }
  }

  const invokeIso = (entry: IsolateEntry, request: Request, env: any, ctx: any) =>
    withIsolatedTurn
      ? withIsolatedTurn(entry.loop, () => entry.worker.fetch(request, env, ctx))
      : entry.worker.fetch(request, env, ctx)

  const rrKey = `rr:${poolId}`

  const tryAcquireSync = (): { readonly key: string; readonly entry: IsolateEntry } | null => {
    if (disposed) return disposedFallbackSlot()
    const curCount: number = POOL_ISO_ETS.get(cntKey) || 1
    if (curCount === 1) {
      if (POOL_BUSY_ETS.insertNew(k0, 1)) return { key: k0, entry: entry0 }
      return null
    }
    const start: number = POOL_BUSY_ETS.updateCounter(rrKey, 1, 0) % curCount
    for (let off = 0; off < curCount; off++) {
      const idx = (start + off) % curCount
      const k = keyFor(idx)
      if (POOL_BUSY_ETS.insertNew(k, 1)) {
        const existing: IsolateEntry | undefined = POOL_ISO_ETS.get(k)
        if (existing) return { key: k, entry: existing }
        POOL_BUSY_ETS.delete(k)
      }
    }
    return null
  }

  const dispose = (): void => {
    if (disposed) return
    disposed = true
    for (const t of prewarmTimers) {
      try {
        clearTimeout(t)
      } catch {}
    }
    prewarmTimers.clear()
    for (let idx = 0; idx < MAX_ISOLATES; idx++) {
      const k = keyFor(idx)
      if (POOL_BUSY_ETS.insertNew(k, 1)) {
        const entry: IsolateEntry | undefined = POOL_ISO_ETS.take(k)
        POOL_BUSY_ETS.delete(k)
        if (entry) stopLoopSafe(entry.loop)
      }
      // If slot is busy (in-flight request or in-flight warm task), releaseSlot / finishReady
      // observes `disposed === true` and stops its IsoLoop + deletes its ETS entries cleanly!
    }
    const tail: number = POOL_BUSY_ETS.get(wTailKey) || 0
    if (tail > 0) {
      const startHead: number = POOL_BUSY_ETS.get(wHeadKey) || 1
      for (let seq = startHead; seq <= tail; seq++) {
        const resolver = POOL_BUSY_ETS.take(waiterKey(seq)) as
          | ((slot: { readonly key: string; readonly entry: IsolateEntry }) => void)
          | undefined
        if (resolver !== undefined) {
          resolver(disposedFallbackSlot())
        }
      }
    }
    POOL_ISO_ETS.delete(cntKey)
    POOL_BUSY_ETS.delete(rrKey)
    POOL_BUSY_ETS.delete(warmingKey)
    POOL_BUSY_ETS.delete(wTailKey)
    POOL_BUSY_ETS.delete(wHeadKey)
  }

  const wrapped: WorkerHandler<any> = {
    ...worker,
    fetch: (request: Request, env: any, ctx: any): Promise<Response> | Response => {
      const fast = tryAcquireSync()
      if (fast !== null) {
        const { key, entry } = fast
        try {
          const out = invokeIso(entry, request, env, ctx)
          if (out && typeof (out as any).then === "function") {
            return (out as Promise<Response>).then(
              (res) => {
                releaseSlot(key, entry)
                return res
              },
              (err) => {
                releaseSlot(key, entry)
                throw err
              }
            )
          }
          releaseSlot(key, entry)
          return out
        } catch (err) {
          releaseSlot(key, entry)
          throw err
        }
      }
      // Run queued requests inside a dedicated async process so `invokeIso` executes
      // across parallel BEAM cores on wakeup instead of serializing on sunbeam_event_loop!
      return (async () => {
        const { key, entry } = await acquireSlot()
        try {
          return await invokeIso(entry, request, env, ctx)
        } finally {
          releaseSlot(key, entry)
        }
      })()
    }
  }
  ;(wrapped as any)[POOL_DISPOSE_SYM] = dispose
  return wrapped
}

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

  // Provide drop-in `cloudflare:*` shims right inside the staging bundle
  fs.writeFileSync(path.join(srcDir, "__bf_cloudflare_workers.mjs"), CF_WORKERS_SHIM, "utf8")
  fs.writeFileSync(path.join(srcDir, "__bf_cloudflare_workflows.mjs"), CF_WORKFLOWS_SHIM, "utf8")
  fs.writeFileSync(path.join(srcDir, "__bf_cloudflare_email.mjs"), CF_EMAIL_SHIM, "utf8")
  fs.writeFileSync(path.join(srcDir, "__bf_cloudflare_sockets.mjs"), CF_SOCKETS_SHIM, "utf8")

  const mainModuleName: string = options.metadata.main_module || "index.js"
  const rewrittenNames = new Set<string>()
  let needsIsolatePool = process.env.BEAMFLARE_ISOLATE_POOL === "1"
  let totalJsBytes = 0
  let hasUnsafeScratchGlobal = false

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
      totalJsBytes += code.length
      // Auto-detect frameworks that mutate single-threaded module-level scratch globals
      // synchronously per request or schedule SSR via setTimeout(fn, 0) (Zod v4 `_zodDesc`,
      // Svelte 5 `ssr_context`, Nuxt/Vue 3 `__unctx__`, React 19 `renderToReadableStream`).
      if (
        !hasUnsafeScratchGlobal &&
        (code.includes("_zodDesc") ||
          code.includes("ssr_context") ||
          code.includes("lifecycle_outside_component") ||
          code.includes("__unctx__") ||
          code.includes("renderToReadableStream"))
      ) {
        hasUnsafeScratchGlobal = true
      }
      // Rewrite `cloudflare:*` (including minified `from"cloudflare:..."` and bare `import"cloudflare:..."`!) to our local shims
      const relDepth = path.dirname(fileName) === "." ? "./" : "../".repeat(path.dirname(fileName).split("/").length)
      code = code
        .replace(/from\s*["']cloudflare:workers["']/g, `from "${relDepth}__bf_cloudflare_workers.mjs"`)
        .replace(/import\s*["']cloudflare:workers["']/g, `import "${relDepth}__bf_cloudflare_workers.mjs"`)
        .replace(/require\(\s*["']cloudflare:workers["']\s*\)/g, `require("${relDepth}__bf_cloudflare_workers.mjs")`)
        .replace(/from\s*["']cloudflare:workflows["']/g, `from "${relDepth}__bf_cloudflare_workflows.mjs"`)
        .replace(/import\s*["']cloudflare:workflows["']/g, `import "${relDepth}__bf_cloudflare_workflows.mjs"`)
        .replace(/require\(\s*["']cloudflare:workflows["']\s*\)/g, `require("${relDepth}__bf_cloudflare_workflows.mjs")`)
        .replace(/from\s*["']cloudflare:email["']/g, `from "${relDepth}__bf_cloudflare_email.mjs"`)
        .replace(/import\s*["']cloudflare:email["']/g, `import "${relDepth}__bf_cloudflare_email.mjs"`)
        .replace(/require\(\s*["']cloudflare:email["']\s*\)/g, `require("${relDepth}__bf_cloudflare_email.mjs")`)
        .replace(/from\s*["']cloudflare:sockets["']/g, `from "${relDepth}__bf_cloudflare_sockets.mjs"`)
        .replace(/import\s*["']cloudflare:sockets["']/g, `import "${relDepth}__bf_cloudflare_sockets.mjs"`)
        .replace(/require\(\s*["']cloudflare:sockets["']\s*\)/g, `require("${relDepth}__bf_cloudflare_sockets.mjs")`)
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

  // Batch-normalize all uploaded JS modules in ONE Node invocation (100x faster for multi-chunk apps!)
  try {
    const normalizerPath = path.resolve(process.cwd(), "src/api/normalizeBundle.mjs")
    if (fs.existsSync(normalizerPath) && rewrittenNames.size > 0) {
      execFileSync("node", [normalizerPath, srcDir], {
        cwd: process.cwd(),
        stdio: "pipe",
        timeout: 180000
      })
    }
  } catch {
    // Proceed with original source if node/typescript normalizer is unavailable
  }

  // Rename main module to a versioned unique filename so multiple deployed scripts
  // never collide on the same BEAM module atom (e.g. `tsbeam$mod$index_js_0ebd1114`)!
  const uniqueMainName = `bf_mod_${safeName}_v${options.version}_${nonce}.mjs`
  const mainModulePath = path.join(srcDir, mainModuleName)
  const uniqueMainPath = path.join(srcDir, uniqueMainName)
  if (fs.existsSync(mainModulePath)) {
    fs.renameSync(mainModulePath, uniqueMainPath)
  }

  // Unique entry filename per deploy version ensures a distinct BEAM module atom so
  // re-deployments load cleanly alongside/replacing previous versions with zero conflicts!
  const versionedEntryBase = `bf_entry_${safeName}_v${options.version}_${nonce}`
  const versionedEntryName = `${versionedEntryBase}.mjs`
  const versionedEntryPath = path.join(srcDir, versionedEntryName)
  fs.writeFileSync(
    versionedEntryPath,
    `export * from "./${uniqueMainName}";\nexport { default } from "./${uniqueMainName}";\n`,
    "utf8"
  )

  // Compile uploaded ES module bundle -> genuine OTP 29 .beam bytecode via `tsbeam build`!
  execFileSync(process.env.SUNBEAM_BIN || "sunbeam", ["build", versionedEntryPath, "-o", beamDir], {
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

  // Dynamically import the freshly hot-loaded BEAM module with an isolated OTel global registry
  // so multiple `@inference-net/otel-cf-workers` scripts can coexist in one BEAM VM cleanly!
  if (
    !needsIsolatePool &&
    process.env.BEAMFLARE_ISOLATE_POOL !== "0" &&
    hasUnsafeScratchGlobal &&
    totalJsBytes <= 2 * 1024 * 1024
  ) {
    needsIsolatePool = true
  }

  const prevOtel = (globalThis as any)[OTEL_GLOBAL_SYM]
  const savedProcess = globalThis.process
  const preImportKeys = needsIsolatePool ? new Set(Object.getOwnPropertyNames(globalThis)) : null
  const PROTECTED_GLOBALS = new Set(["process", "Buffer", "navigator", "global", "globalThis", "console"])
  let addedGlobalKeys = false
  const isolatedOtel: Record<string, unknown> = {}
  ;(globalThis as any)[OTEL_GLOBAL_SYM] = isolatedOtel
  let modExports: Record<string, any>
  try {
    modExports = await import(entryModAtom)
  } finally {
    ;(globalThis as any)[OTEL_GLOBAL_SYM] = prevOtel
    if (globalThis.process !== savedProcess) {
      ;(globalThis as any).process = savedProcess
    }
    if (preImportKeys) {
      for (const k of Object.getOwnPropertyNames(globalThis)) {
        if (!preImportKeys.has(k) && !PROTECTED_GLOBALS.has(k)) {
          addedGlobalKeys = true
          try {
            delete (globalThis as any)[k]
          } catch {}
        }
      }
    }
  }
  const rawDefault = modExports.default
  const defaultRuntime = createDefaultExportRuntime(rawDefault, options.scriptName, isolatedOtel)
  const baseWorker: WorkerHandler<any> = defaultRuntime.baseWorker
  const worker: WorkerHandler<any> = wrapWorkerWithIsolatedOtel(
    baseWorker,
    isolatedOtel,
    needsIsolatePool ? entryModAtom : undefined,
    addedGlobalKeys
  )

  const durableObjects: Array<DurableObjectBindingConfig> = []
  const extraBindings: Array<ExtraBindingSpec> = []
  const workflowClasses: Record<string, new (ctx: any, env: any) => any> = {}
  for (const [expName, expVal] of Object.entries(modExports)) {
    if (typeof expVal === "function" && typeof (expVal as any).prototype?.run === "function") {
      workflowClasses[expName] = expVal as any
    }
  }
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
    } else if (b.type === "ratelimit" && b.name) {
      extraBindings.push({
        type: "ratelimit",
        name: b.name,
        limit: Number(b.simple?.limit ?? 100),
        period: Number(b.simple?.period ?? 60)
      })
    } else if (b.type === "analytics_engine" && b.name) {
      extraBindings.push({
        type: "analytics_engine",
        name: b.name,
        dataset: String(b.dataset ?? b.name)
      })
    } else if (b.type === "service" && b.name) {
      extraBindings.push({
        type: "service",
        name: b.name,
        service: String(b.service ?? b.name),
        entrypoint: b.entrypoint ? String(b.entrypoint) : undefined
      })
    } else if (b.type === "version_metadata" && b.name) {
      extraBindings.push({
        type: "version_metadata",
        name: b.name
      })
    } else if (b.type === "kv_namespace" && b.name) {
      extraBindings.push({
        type: "kv_namespace",
        name: b.name,
        namespaceId: String(b.namespace_id ?? b.name)
      })
    } else if (b.type === "r2_bucket" && b.name) {
      extraBindings.push({
        type: "r2_bucket",
        name: b.name,
        bucketName: String(b.bucket_name ?? b.name)
      })
    } else if (b.type === "hyperdrive" && b.name) {
      extraBindings.push({
        type: "hyperdrive",
        name: b.name,
        hyperdriveId: String(b.id ?? b.name)
      })
    } else if (b.type === "assets" && b.name) {
      extraBindings.push({
        type: "assets",
        name: b.name
      })
    } else if (b.type === "d1" && b.name) {
      extraBindings.push({
        type: "d1",
        name: b.name,
        databaseId: String(b.id ?? b.database_id ?? b.name)
      })
    } else if (b.type === "queue" && b.name) {
      extraBindings.push({
        type: "queue",
        name: b.name,
        queueName: String(b.queue_name ?? b.queue ?? b.name)
      })
    } else if (b.type === "workflow" && b.name) {
      const className = String(b.class_name ?? b.className ?? "")
      const workflowName = String(b.workflow_name ?? b.workflowName ?? b.name)
      const targetScript = String(b.script_name ?? b.scriptName ?? options.scriptName)
      if (className && typeof modExports[className] === "function") {
        workflowClasses[className] = modExports[className]
      }
      extraBindings.push({
        type: "workflow",
        name: b.name,
        workflowName,
        className,
        scriptName: targetScript
      })
    } else if (b.type === "secret_text" && b.name && typeof b.text === "string") {
      vars[b.name] = b.text
    }
  }

  const tailConsumers: Array<string> = Array.isArray(options.metadata.tail_consumers)
    ? options.metadata.tail_consumers
        .map((tc: any) => (typeof tc === "string" ? tc : tc?.service))
        .filter((s: unknown): s is string => typeof s === "string" && s.length > 0)
    : []

  const scheduledHandler = defaultRuntime.scheduledHandler
  const tailHandler = defaultRuntime.tailHandler
  const queueHandler = defaultRuntime.queueHandler
  const entrypoints = collectWorkerEntrypoints(
    modExports,
    rawDefault,
    new Set([...durableObjects.map((d) => d.className), ...Object.keys(workflowClasses)])
  )

  return {
    scriptName: options.scriptName,
    version: options.version,
    etag: crypto.createHash("sha256").update(JSON.stringify(beamFileNames) + nonce).digest("hex").slice(0, 32),
    deploymentId: crypto.randomUUID(),
    mainModule: mainModuleName,
    worker,
    scheduledHandler,
    tailHandler,
    queueHandler,
    workflowClasses,
    tailConsumers,
    durableObjects,
    extraBindings,
    entrypoints,
    otelRegistry: isolatedOtel,
    vars,
    beamDir,
    beamFiles,
    entryModAtom,
    needsIsolatePool,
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
  callbacks: WranglerDeployCallbacks,
  rawQuery = "",
  authorizationHeader = ""
): Promise<Response | null> => {
  // Match `/client/v4/...` endpoints used by official `wrangler deploy` (routes, custom domains, zones, workers)
  const normalized = pathname.startsWith("/client/v4") ? pathname.slice("/client/v4".length) : pathname

  // Zones & route bindings (for `--env development` / `--env production` configs with `routes` / `custom_domain`)
  if (normalized === "/zones" && method === "GET") {
    return ok([
      {
        id: "beamflare-zone-000000000000000000000001",
        name: "inference.net",
        status: "active"
      }
    ])
  }
  const zoneRoutesMatch = normalized.match(/^\/zones\/([^/]+)\/workers\/routes$/)
  if (zoneRoutesMatch) {
    const zoneId = decodeURIComponent(zoneRoutesMatch[1])
    if (method === "GET") {
      const routes = callbacks.listRoutes ? callbacks.listRoutes() : []
      return ok(
        routes
          .filter((r) => r.kind === "route")
          .map((r) => ({ id: r.id, pattern: r.pattern, script: r.scriptName }))
      )
    }
    if (method === "POST") {
      const parsed = body ? JSON.parse(body.toString("utf8")) : {}
      const entry: RouteEntry = {
        id: crypto.randomUUID(),
        pattern: String(parsed.pattern ?? "*"),
        scriptName: String(parsed.script ?? ""),
        kind: "route",
        zoneId,
        createdAt: Date.now()
      }
      if (entry.scriptName && callbacks.onRouteUpsert) {
        await callbacks.onRouteUpsert(entry)
      }
      return ok({ id: entry.id, pattern: entry.pattern, script: entry.scriptName })
    }
  }
  const zoneRouteDelMatch = normalized.match(/^\/zones\/[^/]+\/workers\/routes\/([^/]+)$/)
  if (zoneRouteDelMatch && method === "DELETE") {
    const id = decodeURIComponent(zoneRouteDelMatch[1])
    if (callbacks.onRouteDelete) await callbacks.onRouteDelete(id)
    return ok({ id })
  }

  // R2 bucket & KV namespace existence checks used by wrangler before uploading bindings
  const r2BucketMatch = normalized.match(/^\/accounts\/[^/]+\/r2\/buckets\/([^/]+)$/)
  if (r2BucketMatch && method === "GET") {
    return ok({
      name: decodeURIComponent(r2BucketMatch[1]),
      creation_date: new Date().toISOString(),
      location: "ENAM"
    })
  }
  if (/^\/accounts\/[^/]+\/r2\/buckets$/.test(normalized) && method === "GET") {
    return ok({ buckets: [] })
  }
  const kvNsMatch = normalized.match(/^\/accounts\/[^/]+\/storage\/kv\/namespaces\/([^/]+)$/)
  if (kvNsMatch && method === "GET") {
    return ok({ id: decodeURIComponent(kvNsMatch[1]), title: decodeURIComponent(kvNsMatch[1]) })
  }
  const kvBulkMatch = normalized.match(/^\/accounts\/[^/]+\/storage\/kv\/namespaces\/([^/]+)\/bulk$/)
  if (kvBulkMatch && method === "PUT") {
    const nsId = decodeURIComponent(kvBulkMatch[1])
    const items = body && body.length > 0 ? JSON.parse(body.toString("utf8")) : []
    if (Array.isArray(items) && callbacks.onKvBulkPut) {
      await callbacks.onKvBulkPut(nsId, items)
    }
    return ok({ successful_key_count: Array.isArray(items) ? items.length : 0, unsuccessful_keys: [] })
  }
  const kvValMatch = normalized.match(/^\/accounts\/[^/]+\/storage\/kv\/namespaces\/([^/]+)\/values\/(.+)$/)
  if (kvValMatch) {
    const nsId = decodeURIComponent(kvValMatch[1])
    const key = decodeURIComponent(kvValMatch[2])
    if (method === "PUT" && callbacks.onKvBulkPut) {
      await callbacks.onKvBulkPut(nsId, [{ key, value: body ? body.toString("utf8") : "" }])
      return ok({})
    }
    if (method === "GET" && callbacks.onKvGet) {
      const val = await callbacks.onKvGet(nsId, key)
      if (val === null) return errResp(404, 10009, "key not found")
      return new Response(val, { status: 200, headers: { "content-type": "text/plain; charset=utf-8" } })
    }
    if (method === "DELETE" && callbacks.onKvDelete) {
      await callbacks.onKvDelete(nsId, key)
      return ok({})
    }
  }

  // Cloudflare D1 REST API (`wrangler d1 create | list | execute --remote`)
  if (/^\/accounts\/[^/]+\/d1\/database$/.test(normalized)) {
    if (method === "GET") {
      return ok([])
    }
    if (method === "POST") {
      const parsed = body ? JSON.parse(body.toString("utf8")) : {}
      const name = String(parsed.name || "default")
      const uuid = String(parsed.uuid || name)
      return ok({ uuid, name, created_at: new Date().toISOString(), version: "production", num_tables: 0, file_size: 0 })
    }
  }
  const d1InfoMatch = normalized.match(/^\/accounts\/[^/]+\/d1\/database\/([^/]+)$/)
  if (d1InfoMatch && method === "GET") {
    const dbId = decodeURIComponent(d1InfoMatch[1])
    return ok({ uuid: dbId, name: dbId, created_at: new Date().toISOString(), version: "production" })
  }
  const d1QueryMatch = normalized.match(/^\/accounts\/[^/]+\/d1\/database\/([^/]+)\/(query|raw)$/)
  if (d1QueryMatch && method === "POST" && callbacks.onD1Query) {
    const dbId = decodeURIComponent(d1QueryMatch[1])
    const parsed = body && body.length > 0 ? JSON.parse(body.toString("utf8")) : {}
    const sql = String(parsed.sql || "")
    const params = Array.isArray(parsed.params) ? parsed.params : []
    try {
      const res = await callbacks.onD1Query(dbId, sql, params)
      return ok([res])
    } catch (err: any) {
      return errResp(400, 7500, err?.message || String(err))
    }
  }

  // Cloudflare Queues REST API (`wrangler queues create | list` & `wrangler deploy` consumer registration!)
  if (/^\/accounts\/[^/]+\/queues$/.test(normalized)) {
    if (method === "GET") {
      const consumers = callbacks.listQueueConsumers ? callbacks.listQueueConsumers() : []
      const qsParams = new URLSearchParams(rawQuery)
      const requestedNames = qsParams.getAll("name").filter(Boolean)
      const names = new Set<string>([...consumers.map((c) => c.queueName), ...requestedNames])
      return ok(
        [...names].map((qName) => ({
          queue_id: qName,
          queue_name: qName,
          created_on: new Date().toISOString(),
          producers: [],
          consumers: consumers
            .filter((c) => c.queueName === qName)
            .map((c) => ({
              consumer_id: `${c.queueName}:${c.scriptName}`,
              script: c.scriptName,
              type: "worker",
              settings: {
                batch_size: c.maxBatchSize ?? 10,
                max_retries: c.maxRetries ?? 3,
                max_wait_time_ms: (c.maxBatchTimeoutSec ?? 5) * 1000,
                retry_delay: c.retryDelaySec ?? 0
              },
              dead_letter_queue: c.deadLetterQueue
            }))
        }))
      )
    }
    if (method === "POST") {
      const parsed = body ? JSON.parse(body.toString("utf8")) : {}
      const qName = String(parsed.queue_name || "default")
      return ok({ queue_id: qName, queue_name: qName, created_on: new Date().toISOString() })
    }
  }
  const queueGetMatch = normalized.match(/^\/accounts\/[^/]+\/queues\/([^/]+)$/)
  if (queueGetMatch) {
    const qId = decodeURIComponent(queueGetMatch[1])
    if (method === "GET") {
      return ok({ queue_id: qId, queue_name: qId, created_on: new Date().toISOString(), producers: [], consumers: [] })
    }
    if (method === "DELETE") {
      return ok({})
    }
  }
  const queueConsumerMatch = normalized.match(/^\/accounts\/[^/]+\/queues\/([^/]+)\/consumers(?:\/([^/]+))?$/)
  if (queueConsumerMatch) {
    const queueName = decodeURIComponent(queueConsumerMatch[1])
    if (method === "GET") {
      const consumers = (callbacks.listQueueConsumers ? callbacks.listQueueConsumers() : []).filter(
        (c) => c.queueName === queueName
      )
      return ok(
        consumers.map((c) => ({
          consumer_id: `${c.queueName}:${c.scriptName}`,
          script: c.scriptName,
          type: "worker",
          settings: {
            batch_size: c.maxBatchSize ?? 10,
            max_retries: c.maxRetries ?? 3,
            max_wait_time_ms: (c.maxBatchTimeoutSec ?? 5) * 1000,
            retry_delay: c.retryDelaySec ?? 0
          },
          dead_letter_queue: c.deadLetterQueue
        }))
      )
    }
    if ((method === "POST" || method === "PUT") && body && callbacks.onQueueConsumerPut) {
      const parsed = JSON.parse(body.toString("utf8"))
      const scriptName = String(parsed.script_name || parsed.script || "")
      const settings = parsed.settings || {}
      await callbacks.onQueueConsumerPut({
        queueName,
        scriptName,
        maxBatchSize: settings.batch_size !== undefined ? Number(settings.batch_size) : undefined,
        maxBatchTimeoutSec:
          settings.max_wait_time_ms !== undefined ? Number(settings.max_wait_time_ms) / 1000 : undefined,
        maxRetries: settings.max_retries !== undefined ? Number(settings.max_retries) : undefined,
        retryDelaySec: settings.retry_delay !== undefined ? Number(settings.retry_delay) : undefined,
        deadLetterQueue: parsed.dead_letter_queue ? String(parsed.dead_letter_queue) : undefined
      })
      return ok({
        consumer_id: `${queueName}:${scriptName}`,
        script: scriptName,
        type: "worker",
        settings,
        dead_letter_queue: parsed.dead_letter_queue
      })
    }
    if (method === "DELETE") {
      return ok({})
    }
  }

  // Cloudflare Workflows REST API (`wrangler deploy` with `[[workflows]]` registers workflow definitions!)
  if (/^\/accounts\/[^/]+\/workflows$/.test(normalized)) {
    if (method === "GET") {
      return ok([])
    }
  }
  const workflowMatch = normalized.match(/^\/accounts\/[^/]+\/workflows\/([^/]+)$/)
  if (workflowMatch) {
    const wfName = decodeURIComponent(workflowMatch[1])
    if (method === "PUT" || method === "POST") {
      const parsed = body && body.length > 0 ? JSON.parse(body.toString("utf8")) : {}
      return ok({
        id: crypto.randomUUID(),
        name: wfName,
        script_name: String(parsed.script_name || ""),
        class_name: String(parsed.class_name || ""),
        created_on: new Date().toISOString(),
        modified_on: new Date().toISOString()
      })
    }
    if (method === "GET") {
      return ok({
        id: wfName,
        name: wfName,
        created_on: new Date().toISOString(),
        modified_on: new Date().toISOString()
      })
    }
    if (method === "DELETE") {
      return ok({})
    }
  }

  const m = normalized.match(/^\/accounts\/[^/]+\/workers\/(.*)$/)
  if (!m) return null
  const sub = m[1]

  // Workers Static Assets Upload Session (TanStack Start / `@cloudflare/vite-plugin` / `@opennextjs/cloudflare`!)
  // Step 1: POST /accounts/:id/workers/scripts/:name/assets-upload-session
  const assetsSessionMatch = sub.match(/^scripts\/([^/]+)\/assets-upload-session$/)
  if (method === "POST" && assetsSessionMatch) {
    const scriptName = decodeURIComponent(assetsSessionMatch[1])
    if (!callbacks.assetsStore) {
      return errResp(501, 10001, "Static assets store not configured")
    }
    const parsed = body ? JSON.parse(body.toString("utf8")) : {}
    const manifest = parsed?.manifest && typeof parsed.manifest === "object" ? parsed.manifest : {}
    const session = callbacks.assetsStore.createUploadSession(scriptName, manifest)
    return ok(session)
  }

  // Step 2: POST /accounts/:id/workers/assets/upload?base64=true
  if (method === "POST" && sub === "assets/upload") {
    if (!callbacks.assetsStore) {
      return errResp(501, 10001, "Static assets store not configured")
    }
    if (!body || body.length === 0) {
      return errResp(400, 10001, "Empty assets upload payload")
    }
    const uploadJwt = authorizationHeader.replace(/^Bearer\s+/i, "").trim()
    const isBase64 = rawQuery.includes("base64=true")
    const parts = parseMultipartFormData(body, contentType)
    const items = parts
      .filter((p) => p.name && p.name.length > 0)
      .map((p) => ({ hash: p.name, data: p.data }))
    const res = callbacks.assetsStore.receiveUploadBucket(uploadJwt, items, isBase64)
    return ok(res)
  }

  // Custom domains (`PUT|GET|DELETE /workers/domains/records`) & cron triggers (`PUT /scripts/:name/schedules`)
  if (sub === "domains/records" || sub.startsWith("domains/records/")) {
    if (method === "GET") {
      const routes = callbacks.listRoutes ? callbacks.listRoutes() : []
      return ok(
        routes
          .filter((r) => r.kind === "custom_domain")
          .map((r) => ({
            id: r.id,
            hostname: r.pattern.replace(/\/\*$/, ""),
            service: r.scriptName,
            environment: "production"
          }))
      )
    }
    if (method === "DELETE") {
      const id = decodeURIComponent(sub.slice("domains/records/".length))
      if (callbacks.onRouteDelete) await callbacks.onRouteDelete(id)
      return ok({ id })
    }
    const parsed = body ? JSON.parse(body.toString("utf8")) : {}
    const hostname = String(parsed.hostname ?? "beamflare.local")
    const service = String(parsed.service ?? "")
    const entry: RouteEntry = {
      id: crypto.randomUUID(),
      pattern: `${hostname}/*`,
      scriptName: service,
      kind: "custom_domain",
      zoneId: parsed.zone_id ? String(parsed.zone_id) : undefined,
      createdAt: Date.now()
    }
    if (service && callbacks.onRouteUpsert) {
      await callbacks.onRouteUpsert(entry)
    }
    return ok({
      id: entry.id,
      hostname,
      service,
      environment: parsed.environment ?? "production"
    })
  }
  const versionsMatch = sub.match(/^scripts\/([^/]+)\/versions$/)
  if (method === "GET" && versionsMatch) {
    const scriptName = decodeURIComponent(versionsMatch[1])
    const versions = callbacks.listVersions ? callbacks.listVersions(scriptName) : []
    return ok({
      items: versions.map((v) => ({
        id: v.deploymentId,
        number: v.version,
        metadata: {
          created_on: new Date(v.deployedAt).toISOString(),
          source: "wrangler",
          etag: v.etag,
          active: v.active
        }
      }))
    })
  }

  const schedulesMatch = sub.match(/^scripts\/([^/]+)\/schedules$/)
  if (schedulesMatch) {
    const scriptName = decodeURIComponent(schedulesMatch[1])
    if (method === "PUT") {
      const parsed = body ? JSON.parse(body.toString("utf8")) : []
      const items = Array.isArray(parsed) ? parsed : Array.isArray(parsed?.schedules) ? parsed.schedules : []
      const crons: Array<string> = items
        .map((item: any) => (typeof item === "string" ? item : item?.cron))
        .filter((c: unknown): c is string => typeof c === "string" && c.trim().length > 0)
      if (callbacks.onSchedulesPut) {
        await callbacks.onSchedulesPut(scriptName, crons)
      }
      return ok({ schedules: crons.map((cron) => ({ cron })) })
    }
    return ok({ schedules: [] })
  }

  // GET /workers/scripts  (list deployed scripts — used by wrangler 4.111.x)
  if (method === "GET" && sub === "scripts") {
    return ok(
      callbacks.listDeployed().map((s) => ({
        id: s.scriptName,
        etag: s.etag,
        modified_on: new Date(s.deployedAt).toISOString()
      }))
    )
  }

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

  // GET|PUT|DELETE /workers/scripts/:name/secrets  (supports `wrangler secret put` & `secret bulk`!)
  const secretsMatch = sub.match(/^scripts\/([^/]+)\/secrets$/)
  if (secretsMatch) {
    const scriptName = decodeURIComponent(secretsMatch[1])
    if (method === "GET") {
      const names = callbacks.listSecrets ? callbacks.listSecrets(scriptName) : []
      return ok(names.map((name) => ({ name, type: "secret_text" })))
    }
    if (method === "PUT" && body) {
      const parsed = JSON.parse(body.toString("utf8"))
      if (Array.isArray(parsed)) {
        for (const item of parsed) {
          if (item?.name && typeof item.text === "string" && callbacks.onSecretPut) {
            await callbacks.onSecretPut(scriptName, item.name, item.text)
          }
        }
        return ok(parsed.map((i: any) => ({ name: i.name, type: "secret_text" })))
      }
      const data = parsed as { name?: string; text?: string }
      if (data.name && typeof data.text === "string" && callbacks.onSecretPut) {
        await callbacks.onSecretPut(scriptName, data.name, data.text)
      }
      return ok({ name: data.name, type: "secret_text" })
    }
  }
  const secretDelMatch = sub.match(/^scripts\/([^/]+)\/secrets\/([^/]+)$/)
  if (method === "DELETE" && secretDelMatch) {
    if (callbacks.onSecretDelete) {
      await callbacks.onSecretDelete(decodeURIComponent(secretDelMatch[1]), decodeURIComponent(secretDelMatch[2]))
    }
    return ok(null)
  }

  // GET /workers/scripts/:name/schedules
  if (method === "GET" && /^scripts\/[^/]+\/schedules$/.test(sub)) {
    return ok({ schedules: [] })
  }

  // GET|POST /workers/scripts/:name/deployments
  if (/^scripts\/[^/]+\/deployments$/.test(sub)) {
    if (method === "POST") {
      const parsed = body ? JSON.parse(body.toString("utf8")) : {}
      return ok({
        id: crypto.randomUUID(),
        source: "api",
        strategy: parsed.strategy ?? "percentage",
        versions: parsed.versions ?? [],
        created_on: new Date().toISOString()
      })
    }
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

  // PUT /workers/scripts/:name  OR  POST /workers/scripts/:name/versions (wrangler 4.x gradual deploy!)
  // -> ACTUAL LIVE DEPLOYMENT TO BEAM!!
  const uploadMatch = sub.match(/^scripts\/([^/]+)$/)
  const versionUploadMatch = method === "POST" ? sub.match(/^scripts\/([^/]+)\/versions$/) : null
  if ((method === "PUT" && uploadMatch) || versionUploadMatch) {
    const scriptName = decodeURIComponent((uploadMatch || versionUploadMatch)![1])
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

      let assetsSync: AssetsSyncPayload | undefined
      if (metadata?.assets?.jwt && callbacks.assetsStore) {
        const assetMeta = metadata.assets
        const rawAssetConfig = assetMeta.config && typeof assetMeta.config === "object" ? assetMeta.config : {}
        const pickAssetField = (key: string): any =>
          assetMeta[key] !== undefined ? assetMeta[key] : rawAssetConfig[key]
        const htmlHandling = pickAssetField("html_handling")
        const notFoundHandling = pickAssetField("not_found_handling")
        const runWorkerFirst = pickAssetField("run_worker_first")
        const compatibilityDate = pickAssetField("compatibility_date") ?? metadata.compatibility_date
        const compatibilityFlags = pickAssetField("compatibility_flags") ?? metadata.compatibility_flags
        const assetConfig: AssetsConfig = {
          ...(typeof htmlHandling === "string" ? { html_handling: htmlHandling } : {}),
          ...(typeof notFoundHandling === "string" ? { not_found_handling: notFoundHandling } : {}),
          ...(runWorkerFirst !== undefined ? { run_worker_first: runWorkerFirst } : {}),
          ...(typeof compatibilityDate === "string" ? { compatibility_date: compatibilityDate } : {}),
          ...(Array.isArray(compatibilityFlags) ? { compatibility_flags: compatibilityFlags } : {})
        }
        assetsSync =
          callbacks.assetsStore.finalizeForScript(scriptName, String(metadata.assets.jwt), assetConfig) ?? undefined
      }
      const finalRecord: DeployedScriptRecord = assetsSync ? { ...record, assets: assetsSync } : record

      await callbacks.onDeployed(finalRecord)

      const startupMs = Math.max(1, Date.now() - t0)
      const assetCount = assetsSync ? Object.keys(assetsSync.manifest).length : 0
      console.log(
        `[beamflare] wrangler deploy '${scriptName}' v${version} -> compiled ${record.beamFiles.length} .beam module(s) & hot-loaded in ${startupMs}ms (DOs: ${record.durableObjects.map((d) => `${d.name}:${d.className}`).join(", ") || "none"}${assetCount > 0 ? `, assets: ${assetCount}` : ""})`
      )

      if (versionUploadMatch) {
        return ok({
          id: record.deploymentId,
          number: record.version,
          startup_time_ms: startupMs,
          resources: {
            script: {
              etag: record.etag,
              handlers: ["fetch"],
              last_deployed_from: "wrangler"
            },
            bindings: []
          }
        })
      }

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
