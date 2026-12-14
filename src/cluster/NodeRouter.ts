import { Effect } from "effect"
import { GenServer } from "@tsbeam/effect"
import { GenServer as RawGenServer } from "sunbeam"
import type { AssetsSyncPayload } from "../bindings/AssetsStore"
import type { QueueConsumerConfig, WireQueueItem } from "../bindings/QueueBinding"
import type { RouteEntry } from "../routing/RouteTable"
import type { ScriptScheduleEntry } from "../runtime/CronScheduler"
import type { SerializedRequest, SerializedResponse } from "../types"

export const NODE_ROUTER_NAME = "beamflare_node_router"

export interface RemoteDeployPayload {
  readonly scriptName: string
  readonly version: number
  readonly etag: string
  readonly deploymentId: string
  readonly mainModule: string
  readonly entryModAtom: string
  readonly needsIsolatePool?: boolean
  readonly beamFiles: ReadonlyArray<{ readonly name: string; readonly bytesBase64: string }>
  readonly doBindingSpecs: ReadonlyArray<{ readonly name: string; readonly className: string }>
  readonly extraBindings?: ReadonlyArray<any>
  readonly tailConsumers?: ReadonlyArray<string>
  readonly assets?: AssetsSyncPayload
  readonly vars: Record<string, unknown>
}

export interface DeployCatalogSnapshot {
  readonly scripts: ReadonlyArray<RemoteDeployPayload>
  readonly secrets: Record<string, Record<string, string>>
  readonly routes: ReadonlyArray<RouteEntry>
  readonly schedules: ReadonlyArray<ScriptScheduleEntry>
  readonly assets: ReadonlyArray<AssetsSyncPayload>
  readonly queueConsumers?: ReadonlyArray<QueueConsumerConfig>
}

export type NodeRouterCall =
  | {
    readonly _tag: "Fetch"
    readonly bindingName: string
    readonly objectIdHex: string
    readonly objectName?: string
    readonly req: SerializedRequest
  }
  | {
    readonly _tag: "Rpc"
    readonly bindingName: string
    readonly objectIdHex: string
    readonly objectName?: string
    readonly method: string
    readonly args: ReadonlyArray<unknown>
  }
  | { readonly _tag: "DeployBundle"; readonly payload: RemoteDeployPayload }
  | {
    readonly _tag: "SyncAssetBlobs"
    readonly blobs: ReadonlyArray<{ readonly hash: string; readonly bytesBase64: string }>
  }
  | { readonly _tag: "SyncSecret"; readonly scriptName: string; readonly name: string; readonly value: string }
  | { readonly _tag: "DeleteSecret"; readonly scriptName: string; readonly name: string }
  | { readonly _tag: "SyncRoute"; readonly route: RouteEntry }
  | { readonly _tag: "DeleteRoute"; readonly id: string }
  | { readonly _tag: "SyncSchedules"; readonly scriptName: string; readonly crons: ReadonlyArray<string> }
  | { readonly _tag: "SyncQueueConsumer"; readonly consumer: QueueConsumerConfig }
  | { readonly _tag: "QueueEnqueue"; readonly queueName: string; readonly items: ReadonlyArray<WireQueueItem> }
  | {
    readonly _tag: "InspectDo"
    readonly bindingName: string
    readonly objectIdHex: string
    readonly objectName?: string
  }
  | {
    readonly _tag: "TriggerDoAlarm"
    readonly bindingName: string
    readonly objectIdHex: string
    readonly objectName?: string
  }
  | { readonly _tag: "GetDeployCatalog" }
  | { readonly _tag: "GetInfo" }
  | { readonly _tag: "GetFullStatus" }

export interface NodeInfo {
  readonly node: string
  readonly httpHost: string
  readonly httpPort: number
  readonly activeObjects: number
}

export interface NodeRouterHandlers {
  readonly handleLocalFetchSerialized: (
    bindingName: string,
    objectIdHex: string,
    objectName: string | undefined,
    req: SerializedRequest
  ) => Promise<SerializedResponse>
  readonly handleLocalRpc: (
    bindingName: string,
    objectIdHex: string,
    objectName: string | undefined,
    method: string,
    args: ReadonlyArray<unknown>
  ) => Promise<unknown>
  readonly handleRemoteDeploy?: (payload: RemoteDeployPayload) => Promise<void>
  readonly handleSyncAssetBlobs?: (blobs: ReadonlyArray<{ readonly hash: string; readonly bytesBase64: string }>) => void
  readonly handleSyncSecret?: (scriptName: string, name: string, value: string) => void
  readonly handleDeleteSecret?: (scriptName: string, name: string) => void
  readonly handleSyncRoute?: (route: RouteEntry) => void
  readonly handleDeleteRoute?: (id: string) => void
  readonly handleSyncSchedules?: (scriptName: string, crons: ReadonlyArray<string>) => void
  readonly handleSyncQueueConsumer?: (consumer: QueueConsumerConfig) => void
  readonly handleQueueEnqueue?: (queueName: string, items: ReadonlyArray<WireQueueItem>) => void
  readonly handleLocalInspect?: (
    bindingName: string,
    objectIdHex: string,
    objectName?: string
  ) => Promise<Record<string, unknown>>
  readonly handleLocalTriggerAlarm?: (
    bindingName: string,
    objectIdHex: string,
    objectName?: string
  ) => Promise<Record<string, unknown>>
  readonly getDeployCatalog?: () => DeployCatalogSnapshot
  readonly getNodeInfo: () => NodeInfo
  readonly getFullStatus?: () => Record<string, unknown>
}

export const NodeRouterDef = GenServer.define<
  NodeRouterHandlers,
  NodeRouterCall,
  never,
  Error,
  never,
  NodeRouterHandlers
>({
  init: (handlers) => Effect.succeed(handlers),

  handleCall: (msg, _from, handlers) => {
    switch (msg._tag) {
      case "GetInfo":
        return Effect.succeed(GenServer.reply(handlers.getNodeInfo(), handlers))

      case "GetFullStatus":
        return Effect.succeed(
          GenServer.reply(handlers.getFullStatus ? handlers.getFullStatus() : handlers.getNodeInfo(), handlers)
        )

      case "Fetch":
        return Effect.tryPromise({
          try: () =>
            handlers.handleLocalFetchSerialized(
              msg.bindingName,
              msg.objectIdHex,
              msg.objectName,
              msg.req
            ),
          catch: (e) => (e instanceof Error ? e : new Error(String(e)))
        }).pipe(Effect.map((res) => GenServer.reply(res, handlers)))

      case "DeployBundle":
        return Effect.tryPromise({
          try: async () => {
            if (handlers.handleRemoteDeploy) {
              await handlers.handleRemoteDeploy(msg.payload)
            }
            return { ok: true }
          },
          catch: (e) => (e instanceof Error ? e : new Error(String(e)))
        }).pipe(Effect.map((res) => GenServer.reply(res, handlers)))

      case "SyncAssetBlobs":
        if (handlers.handleSyncAssetBlobs) {
          handlers.handleSyncAssetBlobs(msg.blobs)
        }
        return Effect.succeed(GenServer.reply({ ok: true }, handlers))

      case "SyncSecret":
        if (handlers.handleSyncSecret) {
          handlers.handleSyncSecret(msg.scriptName, msg.name, msg.value)
        }
        return Effect.succeed(GenServer.reply({ ok: true }, handlers))

      case "DeleteSecret":
        if (handlers.handleDeleteSecret) {
          handlers.handleDeleteSecret(msg.scriptName, msg.name)
        }
        return Effect.succeed(GenServer.reply({ ok: true }, handlers))

      case "SyncRoute":
        if (handlers.handleSyncRoute) {
          handlers.handleSyncRoute(msg.route)
        }
        return Effect.succeed(GenServer.reply({ ok: true }, handlers))

      case "DeleteRoute":
        if (handlers.handleDeleteRoute) {
          handlers.handleDeleteRoute(msg.id)
        }
        return Effect.succeed(GenServer.reply({ ok: true }, handlers))

      case "SyncSchedules":
        if (handlers.handleSyncSchedules) {
          handlers.handleSyncSchedules(msg.scriptName, msg.crons)
        }
        return Effect.succeed(GenServer.reply({ ok: true }, handlers))

      case "SyncQueueConsumer":
        if (handlers.handleSyncQueueConsumer) {
          handlers.handleSyncQueueConsumer(msg.consumer)
        }
        return Effect.succeed(GenServer.reply({ ok: true }, handlers))

      case "QueueEnqueue":
        if (handlers.handleQueueEnqueue) {
          handlers.handleQueueEnqueue(msg.queueName, msg.items)
        }
        return Effect.succeed(GenServer.reply({ ok: true }, handlers))

      case "InspectDo":
        return Effect.tryPromise({
          try: async () => {
            if (!handlers.handleLocalInspect) {
              throw new Error("Local DO inspector not configured")
            }
            return await handlers.handleLocalInspect(msg.bindingName, msg.objectIdHex, msg.objectName)
          },
          catch: (e) => (e instanceof Error ? e : new Error(String(e)))
        }).pipe(Effect.map((res) => GenServer.reply(res, handlers)))

      case "TriggerDoAlarm":
        return Effect.tryPromise({
          try: async () => {
            if (!handlers.handleLocalTriggerAlarm) {
              throw new Error("Local DO alarm trigger not configured")
            }
            return await handlers.handleLocalTriggerAlarm(msg.bindingName, msg.objectIdHex, msg.objectName)
          },
          catch: (e) => (e instanceof Error ? e : new Error(String(e)))
        }).pipe(Effect.map((res) => GenServer.reply(res, handlers)))

      case "GetDeployCatalog":
        return Effect.succeed(
          GenServer.reply(
            handlers.getDeployCatalog
              ? handlers.getDeployCatalog()
              : { scripts: [], secrets: {}, routes: [], schedules: [], assets: [] },
            handlers
          )
        )

      case "Rpc":
        return Effect.tryPromise({
          try: async () => {
            try {
              const value = await handlers.handleLocalRpc(
                msg.bindingName,
                msg.objectIdHex,
                msg.objectName,
                msg.method,
                msg.args
              )
              return { ok: true, value }
            } catch (err: any) {
              return { ok: false, message: err?.message ?? String(err) }
            }
          },
          catch: (e) => (e instanceof Error ? e : new Error(String(e)))
        }).pipe(Effect.map((res) => GenServer.reply(res, handlers)))
    }
  }
})

/**
 * Unwraps either a raw `NodeRouterRawHandler` reply or `@tsbeam/effect` GenServer reply.
 */
export const callNodeRouterDirect = <T>(
  nodeName: string,
  msg: NodeRouterCall,
  timeoutMs = 15000
): T => {
  const raw: any = RawGenServer.call({ name: NODE_ROUTER_NAME, node: nodeName }, msg, timeoutMs)
  if (raw && typeof raw === "object" && "__tsbeam_effect_exit" in raw) {
    if (raw.__tsbeam_effect_exit === "ok") return raw.value as T
    const errVal = raw.error
    throw errVal instanceof Error ? errVal : new Error(String(errVal?.message ?? errVal))
  }
  return raw as T
}

/**
 * Zero-Fiber raw `sunbeam` GenServer handler for cross-node `beamflare_node_router`.
 * Emits `@tsbeam/effect`-compatible `{ __tsbeam_effect_exit }` envelopes so both
 * `callNodeRouterDirect` and legacy `GenServer.call` callers work identically,
 * with ZERO `Effect` Fiber runtime overhead or multicore `Fiber.runLoop` races!
 */
export const NodeRouterRawHandler = {
  init(handlers: NodeRouterHandlers) {
    return { ok: handlers }
  },

  handleCall(msg: NodeRouterCall, from: any, handlers: NodeRouterHandlers) {
    const okReply = (value: unknown) => ({ reply: { __tsbeam_effect_exit: "ok", value }, state: handlers })
    const replyAsync = (p: Promise<unknown>) => {
      p.then(
        (value) => RawGenServer.reply(from, { __tsbeam_effect_exit: "ok", value }),
        (error) => RawGenServer.reply(from, { __tsbeam_effect_exit: "error", error })
      )
      return { noreply: handlers }
    }
    try {
      switch (msg._tag) {
        case "GetInfo":
          return okReply(handlers.getNodeInfo())
        case "GetFullStatus":
          return okReply(handlers.getFullStatus ? handlers.getFullStatus() : handlers.getNodeInfo())
        case "Fetch":
          return replyAsync(
            handlers.handleLocalFetchSerialized(msg.bindingName, msg.objectIdHex, msg.objectName, msg.req)
          )
        case "Rpc":
          return replyAsync(
            handlers
              .handleLocalRpc(msg.bindingName, msg.objectIdHex, msg.objectName, msg.method, msg.args)
              .then(
                (value) => ({ ok: true, value }),
                (err: any) => ({ ok: false, message: err?.message ?? String(err) })
              )
          )
        case "DeployBundle":
          return replyAsync(
            (handlers.handleRemoteDeploy ? handlers.handleRemoteDeploy(msg.payload) : Promise.resolve()).then(
              () => ({ ok: true })
            )
          )
        case "SyncAssetBlobs":
          handlers.handleSyncAssetBlobs?.(msg.blobs)
          return okReply({ ok: true })
        case "SyncSecret":
          handlers.handleSyncSecret?.(msg.scriptName, msg.name, msg.value)
          return okReply({ ok: true })
        case "DeleteSecret":
          handlers.handleDeleteSecret?.(msg.scriptName, msg.name)
          return okReply({ ok: true })
        case "SyncRoute":
          handlers.handleSyncRoute?.(msg.route)
          return okReply({ ok: true })
        case "DeleteRoute":
          handlers.handleDeleteRoute?.(msg.id)
          return okReply({ ok: true })
        case "SyncSchedules":
          handlers.handleSyncSchedules?.(msg.scriptName, msg.crons)
          return okReply({ ok: true })
        case "SyncQueueConsumer":
          handlers.handleSyncQueueConsumer?.(msg.consumer)
          return okReply({ ok: true })
        case "QueueEnqueue":
          handlers.handleQueueEnqueue?.(msg.queueName, msg.items)
          return okReply({ ok: true })
        case "InspectDo":
          if (!handlers.handleLocalInspect) {
            return { reply: { __tsbeam_effect_exit: "error", error: new Error("Local DO inspector not configured") }, state: handlers }
          }
          return replyAsync(handlers.handleLocalInspect(msg.bindingName, msg.objectIdHex, msg.objectName))
        case "TriggerDoAlarm":
          if (!handlers.handleLocalTriggerAlarm) {
            return { reply: { __tsbeam_effect_exit: "error", error: new Error("Local DO alarm trigger not configured") }, state: handlers }
          }
          return replyAsync(handlers.handleLocalTriggerAlarm(msg.bindingName, msg.objectIdHex, msg.objectName))
        case "GetDeployCatalog":
          return okReply(
            handlers.getDeployCatalog
              ? handlers.getDeployCatalog()
              : { scripts: [], secrets: {}, routes: [], schedules: [], assets: [] }
          )
      }
    } catch (error) {
      return { reply: { __tsbeam_effect_exit: "error", error }, state: handlers }
    }
  }
}
