import path from "node:path"
import { Effect } from "effect"
import { GenServer } from "@tsbeam/effect"
import { GenServer as RawGenServer } from "sunbeam"
import type { QuePaxaEngine } from "../consensus/QuePaxa"
import {
  QuePaxaDurableObjectStorage,
  type QuePaxaStateMachine
} from "../storage/ReplicatedStorage"
import { BeamflareSqliteStorage } from "../storage/SqliteStorage"
import type {
  CFWebSocket,
  DurableObjectConstructor,
  DurableObjectId,
  DurableObjectInstance,
  DurableObjectState,
  DurableObjectStorage,
  SerializedRequest,
  SerializedResponse
} from "../types"
import type { BeamflareWebSocket } from "../ws/WebSocketPair"

// ===========================================================================
// HTTP Request / Response Wire Serialization (for cross-node disterl)
// ===========================================================================

export const serializeRequest = async (req: Request): Promise<SerializedRequest> => {
  const headers: Array<readonly [string, string]> = []
  req.headers.forEach((v, k) => {
    headers.push([k, v])
  })
  let bodyBase64: string | null = null
  if (req.method !== "GET" && req.method !== "HEAD") {
    try {
      const ab = await req.arrayBuffer()
      if (ab.byteLength > 0) {
        bodyBase64 = Buffer.from(ab).toString("base64")
      }
    } catch {}
  }
  return {
    url: req.url,
    method: req.method,
    headers,
    bodyBase64
  }
}

export const deserializeRequest = (s: SerializedRequest): Request => {
  const headers = new Headers()
  for (const [k, v] of s.headers) {
    headers.append(k, v)
  }
  const init: RequestInit = {
    method: s.method,
    headers
  }
  if (s.bodyBase64 !== null && s.method !== "GET" && s.method !== "HEAD") {
    init.body = Buffer.from(s.bodyBase64, "base64")
  }
  return new Request(s.url, init)
}

export const serializeResponse = async (res: Response): Promise<SerializedResponse> => {
  const headers: Array<readonly [string, string]> = []
  res.headers.forEach((v, k) => {
    if (k.toLowerCase() === "set-cookie") return
    headers.push([k, v])
  })
  const setCookies: ReadonlyArray<string> =
    typeof (res.headers as any).getSetCookie === "function"
      ? (res.headers as any).getSetCookie()
      : res.headers.get("set-cookie")
      ? [res.headers.get("set-cookie")!]
      : []
  for (const sc of setCookies) {
    headers.push(["set-cookie", sc])
  }
  const ab = await res.arrayBuffer()
  return {
    status: res.status,
    statusText: res.statusText || "",
    headers,
    bodyBase64: Buffer.from(ab).toString("base64")
  }
}

export const deserializeResponse = (s: SerializedResponse): Response => {
  const headers = new Headers()
  for (const [k, v] of s.headers) {
    headers.append(k, v)
  }
  const body = s.bodyBase64.length > 0 ? Buffer.from(s.bodyBase64, "base64") : null
  return new Response(body, {
    status: s.status,
    statusText: s.statusText,
    headers
  })
}

// ===========================================================================
// Durable Object Instance Runtime Container
// ===========================================================================

export interface ActorSummary {
  readonly bindingName: string
  readonly id: string
  readonly name?: string
  readonly activeWebSockets: number
  readonly databaseSize: number
  readonly pendingAlarm: number | null
}

export interface DurableObjectInspection {
  readonly bindingName: string
  readonly id: string
  readonly name?: string
  readonly alarm: number | null
  readonly activeWebSockets: number
  readonly databaseSize: number
  readonly kv: ReadonlyArray<{ readonly key: string; readonly value: unknown }>
  readonly sqlTables: ReadonlyArray<{ readonly name: string; readonly rows: ReadonlyArray<Record<string, unknown>> }>
}

export interface DurableObjectHost {
  readonly bindingName: string
  readonly id: DurableObjectId
  readonly storage: DurableObjectStorage
  readonly instance: DurableObjectInstance
  readonly invokeFetch: (req: Request) => Promise<Response>
  readonly invokeFetchFast: (req: Request) => Response | Promise<Response>
  readonly invokeRpc: (method: string, args: ReadonlyArray<unknown>) => Promise<unknown>
  readonly invokeRpcFast: (method: string, args: ReadonlyArray<unknown>) => unknown | Promise<unknown>
  readonly inspect: () => Promise<DurableObjectInspection>
  readonly triggerAlarmNow: () => Promise<{ readonly fired: boolean; readonly hasAlarmHandler: boolean }>
  readonly getSummary: () => ActorSummary
  readonly close: () => void
}

export interface QuePaxaContext {
  readonly engine: QuePaxaEngine
  readonly sm: QuePaxaStateMachine
}

export const createDurableObjectHost = (options: {
  readonly bindingName: string
  readonly id: DurableObjectId
  readonly ctor: DurableObjectConstructor<any>
  readonly env: Record<string, unknown>
  readonly dataDir: string
  readonly quepaxa?: QuePaxaContext
  readonly onSummaryRegistered?: (key: string, getSummary: () => ActorSummary) => void
  readonly onSummaryRemoved?: (key: string) => void
  readonly onAlarmFired?: (bindingName: string, id: string) => void
}): DurableObjectHost => {
  const scopeKey = `${options.bindingName}:${options.id.toString()}`
  const dbPath = options.dataDir === ":memory:"
    ? ":memory:"
    : path.join(options.dataDir, options.bindingName, `${options.id.toString()}.sqlite`)

  let alarmTimer: ReturnType<typeof setTimeout> | null = null
  let gateDepth = 0
  let inExclusive = false
  let concurrencyGate: Promise<void> = Promise.resolve()
  const activeWebSockets = new Set<BeamflareWebSocket>()
  const waitUntilPromises: Array<Promise<unknown>> = []

  const runExclusive = <T>(fn: () => T | Promise<T>): T | Promise<T> => {
    const execBody = (): T | Promise<T> => {
      inExclusive = true
      try {
        const res = fn()
        if (res && typeof (res as any).then === "function") {
          return (res as Promise<T>).then(
            (val) => {
              inExclusive = false
              return val
            },
            (err) => {
              inExclusive = false
              throw err
            }
          )
        }
        inExclusive = false
        return res
      } catch (err) {
        inExclusive = false
        throw err
      }
    }

    if (gateDepth === 0) {
      gateDepth = 1
      try {
        const res = execBody()
        if (res && typeof (res as any).then === "function") {
          let release!: () => void
          concurrencyGate = new Promise<void>((r) => {
            release = r
          })
          return (res as Promise<T>).then(
            (val) => {
              gateDepth--
              release()
              return val
            },
            (err) => {
              gateDepth--
              release()
              throw err
            }
          )
        }
        gateDepth = 0
        return res
      } catch (err) {
        gateDepth = 0
        throw err
      }
    }
    gateDepth++
    const run = concurrencyGate.then(execBody, execBody)
    concurrencyGate = run.then(
      () => {
        gateDepth--
      },
      () => {
        gateDepth--
      }
    )
    return run
  }

  const enqueueExclusive = <T>(fn: () => Promise<T>): Promise<T> => {
    const out = runExclusive(fn)
    return out && typeof (out as any).then === "function" ? (out as Promise<T>) : Promise.resolve(out as T)
  }

  let instance!: DurableObjectInstance
  let quepaxaStorage: QuePaxaDurableObjectStorage | null = null

  const flushIfNeeded = (): Promise<void> | undefined => {
    if (quepaxaStorage !== null && quepaxaStorage.hasPendingSql()) {
      return quepaxaStorage.flushPendingSql()
    }
    return undefined
  }

  const scheduleAlarmTimer = (scheduledTime: number | null) => {
    if (alarmTimer !== null) {
      clearTimeout(alarmTimer)
      alarmTimer = null
    }
    if (scheduledTime === null) return
    const delay = Math.max(0, scheduledTime - Date.now())
    alarmTimer = setTimeout(() => {
      alarmTimer = null
      storage.clearAlarmSync()
      if (typeof instance.alarm === "function") {
        void enqueueExclusive(async () => {
          options.onAlarmFired?.(options.bindingName, options.id.toString())
          await instance.alarm!()
          await flushIfNeeded()
        }).catch((err) => {
          console.error(`[beamflare] alarm error in ${options.bindingName}/${options.id.toString()}:`, err)
        })
      }
    }, delay)
  }

  const storage: BeamflareSqliteStorage | QuePaxaDurableObjectStorage = options.quepaxa
    ? (quepaxaStorage = new QuePaxaDurableObjectStorage(
      scopeKey,
      options.quepaxa.engine,
      options.quepaxa.sm,
      scheduleAlarmTimer
    ))
    : new BeamflareSqliteStorage(dbPath, scheduleAlarmTimer)

  let wsAutoResponsePair: { readonly request: string; readonly response: string } | null = null
  const wsAutoResponseTimestamps = new WeakMap<CFWebSocket, Date>()
  let wsEventTimeout: number | null = null

  const state: DurableObjectState = {
    id: options.id,
    storage,

    waitUntil(promise: Promise<unknown>): void {
      waitUntilPromises.push(
        promise.catch((err) => {
          console.error(`[beamflare] waitUntil error:`, err)
        })
      )
    },

    blockConcurrencyWhile<T>(callback: () => Promise<T>): Promise<T> {
      const runCb = async (): Promise<T> => {
        const res = await callback()
        await flushIfNeeded()
        return res
      }
      // Re-entrant when already inside an active exclusive DO turn (e.g. PartyServer `fetch()` -> `blockConcurrencyWhile`)
      if (inExclusive) return runCb()
      return enqueueExclusive(runCb)
    },

    acceptWebSocket(ws: CFWebSocket, tags?: ReadonlyArray<string>): void {
      const bfWs = ws as BeamflareWebSocket
      activeWebSockets.add(bfWs)
      bfWs.bindHibernation(
        tags ? [...tags] : [],
        (msg) => {
          if (wsAutoResponsePair && typeof msg === "string" && msg === wsAutoResponsePair.request) {
            wsAutoResponseTimestamps.set(bfWs, new Date())
            try { bfWs.send(wsAutoResponsePair.response) } catch {}
            return
          }
          if (typeof instance.webSocketMessage === "function") {
            try {
              const out = runExclusive(() => {
                const res = instance.webSocketMessage!(bfWs, msg)
                if (res && typeof (res as any).then === "function") {
                  return (res as Promise<unknown>).then(() => flushIfNeeded())
                }
                return flushIfNeeded()
              })
              if (out && typeof (out as any).then === "function") {
                void (out as Promise<unknown>).catch((err) => {
                  if (typeof instance.webSocketError === "function") {
                    void instance.webSocketError(bfWs, err)
                  }
                })
              }
            } catch (err) {
              if (typeof instance.webSocketError === "function") {
                void instance.webSocketError(bfWs, err)
              }
            }
          }
        },
        (code, reason, wasClean) => {
          activeWebSockets.delete(bfWs)
          if (typeof instance.webSocketClose === "function") {
            void enqueueExclusive(async () => {
              await instance.webSocketClose!(bfWs, code, reason, wasClean)
              await flushIfNeeded()
            }).catch(() => {})
          }
        }
      )
    },

    getWebSockets(tag?: string): Array<CFWebSocket> {
      const list = Array.from(activeWebSockets)
      if (tag === undefined) return list
      return list.filter((ws) => ws.tags.includes(tag))
    },

    getTags(ws: CFWebSocket): Array<string> {
      return [...((ws as BeamflareWebSocket).tags ?? [])]
    },

    setWebSocketAutoResponse(pair?: { readonly request: string; readonly response: string } | null): void {
      wsAutoResponsePair = pair ?? null
    },

    getWebSocketAutoResponse(): { readonly request: string; readonly response: string } | null {
      return wsAutoResponsePair
    },

    getWebSocketAutoResponseTimestamp(ws: CFWebSocket): Date | null {
      return wsAutoResponseTimestamps.get(ws) ?? null
    },

    setHibernatableWebSocketEventTimeout(ms?: number | null): void {
      wsEventTimeout = typeof ms === "number" ? ms : null
    },

    getHibernatableWebSocketEventTimeout(): number | null {
      return wsEventTimeout
    }
  }

  try {
    instance = new options.ctor(state, options.env)
  } catch (err: any) {
    console.error(`[beamflare] DO constructor '${options.bindingName}' failed:`, err?.stack || err?.message || err)
    throw err
  }

  // Re-arm any persisted alarm that survived a restart / node failover
  const existingAlarm = storage.getAlarmSync()
  if (existingAlarm !== null) {
    scheduleAlarmTimer(existingAlarm)
  }

  const getSummary = (): ActorSummary => ({
    bindingName: options.bindingName,
    id: options.id.toString(),
    name: options.id.name,
    activeWebSockets: activeWebSockets.size,
    databaseSize: storage.sql.databaseSize,
    pendingAlarm: storage.getAlarmSync()
  })

  options.onSummaryRegistered?.(scopeKey, getSummary)

  return {
    bindingName: options.bindingName,
    id: options.id,
    storage,
    instance,

    invokeFetchFast(req: Request): Response | Promise<Response> {
      if (typeof instance.fetch !== "function") {
        return new Response("Durable Object does not implement fetch()", { status: 405 })
      }
      return runExclusive(() => {
        const res = instance.fetch!(req)
        if (res && typeof (res as any).then === "function") {
          return (res as Promise<Response>).then((resolved) => {
            const flush = flushIfNeeded()
            return flush ? flush.then(() => resolved) : resolved
          })
        }
        const flush = flushIfNeeded()
        return flush ? flush.then(() => res as Response) : (res as Response)
      })
    },

    invokeFetch(req: Request): Promise<Response> {
      try {
        const out = this.invokeFetchFast(req)
        return out && typeof (out as any).then === "function" ? (out as Promise<Response>) : Promise.resolve(out as Response)
      } catch (err) {
        return Promise.reject(err)
      }
    },

    invokeRpcFast(method: string, args: ReadonlyArray<unknown>): unknown | Promise<unknown> {
      const fn = instance[method]
      if (typeof fn !== "function") {
        throw new Error(`Durable Object '${options.bindingName}' has no RPC method '${method}'`)
      }
      return runExclusive(() => {
        const res = fn.apply(instance, args as Array<any>)
        if (res && typeof (res as any).then === "function") {
          return (res as Promise<unknown>).then((resolved) => {
            const flush = flushIfNeeded()
            return flush ? flush.then(() => resolved) : resolved
          })
        }
        const flush = flushIfNeeded()
        return flush ? flush.then(() => res) : res
      })
    },

    invokeRpc(method: string, args: ReadonlyArray<unknown>): Promise<unknown> {
      try {
        const out = this.invokeRpcFast(method, args)
        return out && typeof (out as any).then === "function" ? (out as Promise<unknown>) : Promise.resolve(out)
      } catch (err) {
        return Promise.reject(err)
      }
    },

    inspect(): Promise<DurableObjectInspection> {
      return enqueueExclusive(async () => {
        const kvMap = await storage.list({ limit: 500 })
        const kv: Array<{ readonly key: string; readonly value: unknown }> = []
        for (const [k, v] of kvMap.entries()) {
          kv.push({ key: k, value: v })
        }
        const sqlTables: Array<{ readonly name: string; readonly rows: ReadonlyArray<Record<string, unknown>> }> = []
        const tableNames = new Set<string>()
        if (typeof (storage as any).listSqlTableNames === "function") {
          for (const tn of (storage as any).listSqlTableNames()) tableNames.add(tn)
        }
        try {
          const tblRows = storage.sql
            .exec<{ name: string }>(
              "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '__bf_%'"
            )
            .toArray()
          for (const tr of tblRows) {
            if (tr?.name) tableNames.add(tr.name)
          }
        } catch {}
        for (const tName of tableNames) {
          if (!/^[a-zA-Z0-9_]+$/.test(tName)) continue
          try {
            const rows = storage.sql
              .exec<Record<string, unknown>>(`SELECT * FROM ${tName} LIMIT 100`)
              .toArray()
            sqlTables.push({ name: tName, rows })
          } catch {}
        }
        return {
          bindingName: options.bindingName,
          id: options.id.toString(),
          name: options.id.name,
          alarm: storage.getAlarmSync(),
          activeWebSockets: activeWebSockets.size,
          databaseSize: storage.sql.databaseSize,
          kv,
          sqlTables
        }
      })
    },

    triggerAlarmNow(): Promise<{ readonly fired: boolean; readonly hasAlarmHandler: boolean }> {
      return enqueueExclusive(async () => {
        if (alarmTimer !== null) {
          clearTimeout(alarmTimer)
          alarmTimer = null
        }
        await storage.deleteAlarm()
        if (typeof instance.alarm !== "function") {
          return { fired: false, hasAlarmHandler: false }
        }
        options.onAlarmFired?.(options.bindingName, options.id.toString())
        await instance.alarm()
        await flushIfNeeded()
        return { fired: true, hasAlarmHandler: true }
      })
    },

    getSummary,

    close(): void {
      options.onSummaryRemoved?.(scopeKey)
      if (alarmTimer !== null) {
        clearTimeout(alarmTimer)
        alarmTimer = null
      }
      for (const ws of activeWebSockets) {
        try {
          ws.close(1001, "Durable Object shutting down")
        } catch {}
      }
      activeWebSockets.clear()
      storage.close()
    }
  }
}

// ===========================================================================
// OTP GenServer Actor Wrapping Each Live Durable Object Instance
// ===========================================================================

export type DoActorCall =
  | { readonly _tag: "Fetch"; readonly req: Request }
  | { readonly _tag: "FetchSerialized"; readonly req: SerializedRequest }
  | { readonly _tag: "Rpc"; readonly method: string; readonly args: ReadonlyArray<unknown> }
  | { readonly _tag: "Inspect" }
  | { readonly _tag: "TriggerAlarm" }
  | { readonly _tag: "Stats" }

export interface DoActorInit {
  readonly bindingName: string
  readonly id: DurableObjectId
  readonly ctor: DurableObjectConstructor<any>
  readonly env: Record<string, unknown>
  readonly dataDir: string
  readonly quepaxa?: QuePaxaContext
  readonly onSummaryRegistered?: (key: string, getSummary: () => ActorSummary) => void
  readonly onSummaryRemoved?: (key: string) => void
  readonly onAlarmFired?: (bindingName: string, id: string) => void
}

export const DurableObjectActorDef = GenServer.define<
  DurableObjectHost,
  DoActorCall,
  never,
  Error,
  never,
  DoActorInit
>({
  init: (arg) => Effect.sync(() => createDurableObjectHost(arg)),

  handleCall: (msg, _from, host) => {
    switch (msg._tag) {
      case "Fetch":
        return Effect.tryPromise({
          try: () => host.invokeFetch(msg.req),
          catch: (e) => (e instanceof Error ? e : new Error(String(e)))
        }).pipe(Effect.map((res) => GenServer.reply(res, host)))

      case "FetchSerialized":
        return Effect.tryPromise({
          try: async () => {
            const req = deserializeRequest(msg.req)
            const res = await host.invokeFetch(req)
            return await serializeResponse(res)
          },
          catch: (e) => (e instanceof Error ? e : new Error(String(e)))
        }).pipe(Effect.map((res) => GenServer.reply(res, host)))

      case "Rpc":
        return Effect.tryPromise({
          try: () => host.invokeRpc(msg.method, msg.args),
          catch: (e) => (e instanceof Error ? e : new Error(String(e)))
        }).pipe(Effect.map((val) => GenServer.reply(val, host)))

      case "Inspect":
        return Effect.tryPromise({
          try: () => host.inspect(),
          catch: (e) => (e instanceof Error ? e : new Error(String(e)))
        }).pipe(Effect.map((val) => GenServer.reply(val, host)))

      case "TriggerAlarm":
        return Effect.tryPromise({
          try: () => host.triggerAlarmNow(),
          catch: (e) => (e instanceof Error ? e : new Error(String(e)))
        }).pipe(Effect.map((val) => GenServer.reply(val, host)))

      case "Stats":
        return Effect.succeed(
          GenServer.reply(
            {
              bindingName: host.bindingName,
              id: host.id.toString(),
              databaseSize: host.storage.sql.databaseSize
            },
            host
          )
        )
    }
  },

  terminate: (_reason, host) =>
    Effect.sync(() => {
      host.close()
    })
})

/**
 * Zero-Fiber raw `sunbeam` GenServer handler for Durable Object actors.
 * Eliminates per-call `Effect.tryPromise` / `Effect.map` / `runCallback` Fiber runtime
 * overhead and redundant self-casts while preserving full OTP DynamicSupervisor isolation!
 */
export const DurableObjectRawHandler = {
  init(arg: DoActorInit) {
    try {
      return { ok: createDurableObjectHost(arg) }
    } catch (err: any) {
      return { stop: err?.message || String(err) }
    }
  },

  handleCall(msg: DoActorCall, from: any, host: DurableObjectHost) {
    const replyAsync = (p: Promise<unknown>) => {
      p.then(
        (value) => RawGenServer.reply(from, { __bf_ok: true, value }),
        (error) => RawGenServer.reply(from, { __bf_ok: false, error })
      )
      return { noreply: host }
    }
    try {
      switch (msg._tag) {
        case "Fetch": {
          const out = host.invokeFetchFast(msg.req)
          if (out && typeof (out as any).then === "function") return replyAsync(out as Promise<Response>)
          return { reply: { __bf_ok: true, value: out }, state: host }
        }
        case "FetchSerialized": {
          const p = (async () => {
            const req = deserializeRequest(msg.req)
            const res = await host.invokeFetch(req)
            return await serializeResponse(res)
          })()
          return replyAsync(p)
        }
        case "Rpc": {
          const out = host.invokeRpcFast(msg.method, msg.args)
          if (out && typeof (out as any).then === "function") return replyAsync(out as Promise<unknown>)
          return { reply: { __bf_ok: true, value: out }, state: host }
        }
        case "Inspect":
          return replyAsync(host.inspect())
        case "TriggerAlarm":
          return replyAsync(host.triggerAlarmNow())
        case "Stats":
          return {
            reply: {
              __bf_ok: true,
              value: {
                bindingName: host.bindingName,
                id: host.id.toString(),
                databaseSize: host.storage.sql.databaseSize
              }
            },
            state: host
          }
      }
    } catch (error) {
      return { reply: { __bf_ok: false, error }, state: host }
    }
  },

  terminate(_reason: unknown, host: DurableObjectHost) {
    host.close()
  }
}
