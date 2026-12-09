import path from "node:path"
import { Effect } from "effect"
import { GenServer } from "@tsbeam/effect"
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
    headers.push([k, v])
  })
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

export interface DurableObjectHost {
  readonly bindingName: string
  readonly id: DurableObjectId
  readonly storage: DurableObjectStorage
  readonly instance: DurableObjectInstance
  readonly invokeFetch: (req: Request) => Promise<Response>
  readonly invokeRpc: (method: string, args: ReadonlyArray<unknown>) => Promise<unknown>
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
  let concurrencyGate: Promise<void> = Promise.resolve()
  const activeWebSockets = new Set<BeamflareWebSocket>()
  const waitUntilPromises: Array<Promise<unknown>> = []

  const enqueueExclusive = <T>(fn: () => Promise<T>): Promise<T> => {
    const run = concurrencyGate.then(fn, fn)
    concurrencyGate = run.then(
      () => undefined,
      () => undefined
    )
    return run
  }

  let instance!: DurableObjectInstance
  let quepaxaStorage: QuePaxaDurableObjectStorage | null = null

  const flushIfNeeded = async () => {
    if (quepaxaStorage !== null) {
      await quepaxaStorage.flushPendingSql()
    }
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
      return enqueueExclusive(async () => {
        const res = await callback()
        await flushIfNeeded()
        return res
      })
    },

    acceptWebSocket(ws: CFWebSocket, tags?: ReadonlyArray<string>): void {
      const bfWs = ws as BeamflareWebSocket
      activeWebSockets.add(bfWs)
      bfWs.bindHibernation(
        tags ? [...tags] : [],
        (msg) => {
          if (typeof instance.webSocketMessage === "function") {
            void enqueueExclusive(async () => {
              await instance.webSocketMessage!(bfWs, msg)
              await flushIfNeeded()
            }).catch((err) => {
              if (typeof instance.webSocketError === "function") {
                void instance.webSocketError(bfWs, err)
              }
            })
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
    }
  }

  instance = new options.ctor(state, options.env)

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

    invokeFetch(req: Request): Promise<Response> {
      if (typeof instance.fetch !== "function") {
        return Promise.resolve(new Response("Durable Object does not implement fetch()", { status: 405 }))
      }
      return enqueueExclusive(async () => {
        const res = await instance.fetch!(req)
        await flushIfNeeded()
        return res
      })
    },

    invokeRpc(method: string, args: ReadonlyArray<unknown>): Promise<unknown> {
      const fn = instance[method]
      if (typeof fn !== "function") {
        return Promise.reject(
          new Error(`Durable Object '${options.bindingName}' has no RPC method '${method}'`)
        )
      }
      return enqueueExclusive(async () => {
        const res = await fn.apply(instance, args as Array<any>)
        await flushIfNeeded()
        return res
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
