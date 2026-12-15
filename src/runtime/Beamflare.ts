import fs from "node:fs"
import os from "node:os"
import path from "node:path"
import { Context, Effect, Layer, type Scope } from "effect"
import { BeamRuntime, Cluster, DynamicSupervisor, ETS, GenServer } from "@tsbeam/effect"
import {
  GenServer as RawGenServer,
  HotReload as RawHotReload
} from "sunbeam"
import {
  disposeWorkerPool,
  OTEL_GLOBAL_SYM,
  wrapWorkerWithIsolatedOtel,
  type DeployedScriptRecord,
  type ExtraBindingSpec,
  type WranglerDeployCallbacks
} from "../api/WranglerApi"
import { AssetsStore } from "../bindings/AssetsStore"
import { getGlobalCacheStats } from "../bindings/CacheBinding"
import { createD1DatabaseBinding, type D1Database } from "../bindings/D1Binding"
import { QueueBroker, type QueueConsumerConfig } from "../bindings/QueueBinding"
import { WorkflowEngine } from "../bindings/WorkflowBinding"
import {
  createAnalyticsEngineBinding,
  createKVNamespaceBinding,
  createR2BucketBinding,
  createRateLimitBinding,
  createServiceBinding
} from "../bindings/CloudflareBindings"
import {
  callNodeRouterDirect,
  NODE_ROUTER_NAME,
  NodeRouterRawHandler,
  type DeployCatalogSnapshot,
  type NodeInfo,
  type NodeRouterCall,
  type NodeRouterHandlers,
  type RemoteDeployPayload
} from "../cluster/NodeRouter"
import { ownerFor } from "../cluster/ShardRing"
import { DetsLog } from "../consensus/DetsLog"
import {
  QUEPAXA_RECORDER_NAME,
  QuePaxaEngine,
  QuePaxaRecorderDef,
  type QuePaxaStats
} from "../consensus/QuePaxa"
import { BeamflareEventBus, type CloudflareTraceItem } from "../observability/EventBus"
import { BeamflareMetrics } from "../observability/Metrics"
import { RouteTable, type RouteEntry } from "../routing/RouteTable"
import { CronScheduler, type ScriptScheduleEntry } from "./CronScheduler"
import { QuePaxaStateMachine } from "../storage/ReplicatedStorage"
import type {
  BeamflareConfig,
  DurableObjectBindingConfig,
  DurableObjectId,
  ExecutionContext,
  SerializedRequest,
  SerializedResponse
} from "../types"
import { installCloudflareGlobals } from "../ws/WebSocketPair"
import {
  type ActorSummary,
  type DoActorCall,
  DurableObjectRawHandler,
  type QuePaxaContext
} from "./DurableObjectActor"
import { BeamflareDurableObjectId } from "./DurableObjectId"
import { startGateway } from "./Gateway"
import { attachRequestCf } from "./RequestCf"
import { createNamespace, getLiveClusterNodes, type LocalDispatcher } from "./Namespace"

export interface BeamflareInstance {
  readonly node: string
  readonly host: string
  readonly port: number
  readonly url: string
  readonly storageEngine: "quepaxa" | "sqlite"
  readonly quepaxa?: QuePaxaEngine
  readonly env: Record<string, unknown>
  readonly fetch: (requestOrUrl: Request | string, init?: RequestInit) => Promise<Response>
  readonly ownerFor: (bindingName: string, nameOrId: string) => string
  readonly getStatus: () => Record<string, unknown>
}

export class BeamflareService extends Context.Service<BeamflareService, BeamflareInstance>()(
  "beamflare/BeamflareService"
) {}

/**
 * Starts a full `beamflare` Durable Objects node inside an Effect `Scope`.
 *
 * Composes:
 * - `@tsbeam/effect` `Cluster` (distributed Erlang node discovery)
 * - `@tsbeam/effect` `DynamicSupervisor` (OTP supervision tree hosting one `GenServer` per DO)
 * - `@tsbeam/effect` `ETS` (lock-free atomic metrics & peer endpoint cache)
 * - `@tsbeam/effect` `NodeRouter` `GenServer` (cross-node `disterl` `fetch` + RPC handler)
 * - HTTP/1.1 + RFC 6455 WebSocket `Gateway` (with transparent cross-node WS proxying)
 */
export const start = (
  config: BeamflareConfig
): Effect.Effect<BeamflareInstance, Error, Scope.Scope> =>
  Effect.gen(function*() {
    installCloudflareGlobals()

    const host = config.host ?? "127.0.0.1"
    const requestedPort = config.port ?? 8787
    const advertiseHost = config.cluster?.advertiseHost ?? host
    const dataDir = config.dataDir ?? ":memory:"
    const storageEngine: "quepaxa" | "sqlite" =
      config.storageEngine ?? (config.cluster && config.cluster.strategy !== "none" ? "quepaxa" : "sqlite")

    // 1. OTP DynamicSupervisor + ETS metrics & peer cache
    const objectSup = yield* DynamicSupervisor.startLink({
      maxRestarts: 25,
      maxSeconds: 5
    }).pipe(Effect.mapError((e) => new Error(e.message)))

    // 2. Optional distributed Erlang Cluster topology manager (supervised under objectSup!)
    const clusterCfg = config.cluster
    if (clusterCfg && clusterCfg.strategy !== "none") {
      const interval = clusterCfg.pollingIntervalMs ?? 200
      const strategy =
        clusterCfg.strategy === "local_epmd"
          ? Cluster.Strategy.localEpmd({ prefix: clusterCfg.prefix, pollingInterval: interval })
          : clusterCfg.strategy === "epmd"
          ? Cluster.Strategy.epmd({ hosts: clusterCfg.hosts ?? [], pollingInterval: interval })
          : clusterCfg.strategy === "gossip"
          ? Cluster.Strategy.gossip({ pollingInterval: interval })
          : Cluster.Strategy.dns({
            query: clusterCfg.prefix ?? "beamflare",
            nodeBasename: "beamflare",
            pollingInterval: interval
          })

      yield* DynamicSupervisor.startChild(
        objectSup,
        Cluster.childSpec({ topologies: { beamflare: strategy } })
      ).pipe(Effect.mapError((e) => new Error(e.message)))
    }

    const metrics = yield* ETS.make<string, number>({ type: "set" }).pipe(
      Effect.mapError((e) => new Error(e.message))
    )
    const peerCache = yield* ETS.make<string, NodeInfo>({ type: "set" }).pipe(
      Effect.mapError((e) => new Error(e.message))
    )

    const initialBindings = config.durableObjects ?? []
    const bindingsByName = new Map<string, DurableObjectBindingConfig>()
    for (const b of initialBindings) {
      bindingsByName.set(b.name, b)
    }

    // Lock-free ETS tables shared across Gateway, NodeRouter, and DO actor BEAM processes!
    const localActors = yield* ETS.make<string, string>({ type: "set" }).pipe(
      Effect.mapError((e) => new Error(e.message))
    )
    const actorSummaries = yield* ETS.make<string, () => ActorSummary>({ type: "set" }).pipe(
      Effect.mapError((e) => new Error(e.message))
    )
    const spawningActors = new Map<string, Promise<string>>()
    const env: Record<string, unknown> = { ...(config.vars ?? {}) }
    const deployedScripts = new Map<string, DeployedScriptRecord>()
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        for (const rec of deployedScripts.values()) {
          disposeWorkerPool(rec.worker)
        }
      })
    )
    let activeWorker:
      | { readonly scriptName: string; readonly worker: NonNullable<BeamflareConfig["worker"]>; readonly env: Record<string, unknown> }
      | undefined = config.worker ? { scriptName: "default", worker: config.worker, env } : undefined
    let activeScriptName: string | undefined = config.worker ? "default" : undefined
    const selfNode = yield* Cluster.self
    let boundPort = requestedPort
    const instanceNonce = Math.random().toString(36).slice(2, 8)

    // 2a. Cluster-wide EventBus (pgBroadcast) powering /__beamflare/dashboard & `wrangler tail`
    const eventBus = yield* Effect.acquireRelease(
      Effect.sync(() => new BeamflareEventBus(selfNode)),
      (bus) => Effect.sync(() => bus.close())
    )

    // 2b. Optional QuePaxa Consensus Engine (ETS ordered_set + per-node local otp:dets + disterl)
    let quepaxaCtx: QuePaxaContext | undefined = undefined
    if (storageEngine === "quepaxa") {
      const detsPath = dataDir === ":memory:" ? ":memory:" : path.join(dataDir, "quepaxa.dets")
      const detsLog = yield* Effect.acquireRelease(
        Effect.sync(() => new DetsLog(detsPath, `${selfNode}_${instanceNonce}`)),
        (log) => Effect.sync(() => log.close())
      )
      const sm = yield* Effect.acquireRelease(
        Effect.sync(() => new QuePaxaStateMachine()),
        (machine) => Effect.sync(() => machine.close())
      )
      // Replay persisted local DETS log into hot ETS + SQLite state machines on boot!
      for (const entry of detsLog.allEntries()) {
        sm.applyEntry(entry)
      }
      const selfInstanceId = `${selfNode}#${instanceNonce}`
      const onDecided = (entry: any) => {
        sm.applyEntry(entry, selfInstanceId)
      }
      yield* GenServer.startLink(
        QuePaxaRecorderDef,
        { log: detsLog, onDecided },
        { name: QUEPAXA_RECORDER_NAME }
      ).pipe(Effect.mapError((e) => new Error(e.message)))

      const engine = new QuePaxaEngine({
        selfNode,
        instanceId: selfInstanceId,
        log: detsLog,
        onDecided,
        onDecision: (info) => {
          eventBus.emit(
            "quepaxa_decision",
            `slot #${info.slot} decided in Phase ${info.phase} (${info.phase === 0 ? "1-RTT fast" : "3-RTT slow"}, ${info.opsCount} op${info.opsCount === 1 ? "" : "s"}) [${info.scopeKey.slice(0, 24)}]`,
            info
          )
        }
      })
      quepaxaCtx = { engine, sm }

      // Automatically catch up whenever a peer node joins/rejoins the BEAM cluster
      // AND run a lightweight periodic anti-entropy catch-up (every 300ms) so every
      // restarted replica closes any gaps immediately!
      yield* Effect.acquireRelease(
        Effect.sync(() => {
          const timer = setInterval(() => {
            void engine.catchUp().catch(() => {})
          }, 300)
          return timer
        }),
        (timer) => Effect.sync(() => clearInterval(timer))
      )
    }

    const getOrSpawnLocalActor = async (
      bindingName: string,
      id: DurableObjectId
    ): Promise<string> => {
      const key = `${bindingName}:${id.toString()}`
      const existing = localActors.raw.get(key)
      if (existing !== undefined) {
        if (RawGenServer.whereis(existing) !== undefined) {
          return existing
        }
        localActors.raw.delete(key)
        actorSummaries.raw.delete(key)
      }
      // Single-flight coalescing: concurrent cold starts for the same DO await one spawn!
      const inflight = spawningActors.get(key)
      if (inflight !== undefined) {
        return await inflight
      }
      const spawnPromise = (async () => {
        const binding = bindingsByName.get(bindingName)
        if (!binding) {
          throw new Error(`Unknown Durable Object binding '${bindingName}'`)
        }
        if (quepaxaCtx !== undefined) {
          // Ensure local replica is caught up to latest decided QuePaxa slot before waking DO
          await quepaxaCtx.engine.catchUp()
        }
        const actorName = `bf_do_${instanceNonce}_${bindingName}_${id.toString()}`
        const spec = RawGenServer.childSpec(
          DurableObjectRawHandler as any,
          {
            bindingName,
            id,
            ctor: binding.constructor,
            env,
            dataDir,
            quepaxa: quepaxaCtx,
            onSummaryRegistered: (k: string, getter: () => ActorSummary) => actorSummaries.raw.set(k, getter),
            onSummaryRemoved: (k: string) => actorSummaries.raw.delete(k),
            onAlarmFired: (bName: string, objId: string) => {
              eventBus.emit("alarm_fired", `alarm() fired on ${bName}/${objId.slice(0, 10)}`, {
                bindingName: bName,
                objectId: objId
              })
            }
          },
          { id: actorName, name: actorName, restart: "transient" }
        )
        try {
          objectSup.raw.startChild(spec)
        } catch (err: any) {
          // Cross-process cold-start race (local Gateway vs remote NodeRouter): if already started, reuse!
          const msg = (err?.message || String(err)).toLowerCase()
          if (!msg.includes("already_started") && !msg.includes("already started")) {
            throw err
          }
          if (RawGenServer.whereis(actorName) === undefined) throw err
        }
        localActors.raw.set(key, actorName)
        try {
          metrics.raw.updateCounter("objects_spawned", 1, 0)
        } catch {}
        if (eventBus.hasActiveWatchers()) {
          eventBus.emit("do_spawn", `spawned ${bindingName}/${id.name ?? id.toString().slice(0, 12)}`, {
            bindingName,
            objectId: id.toString(),
            name: id.name
          })
        }
        return actorName
      })()

      spawningActors.set(key, spawnPromise)
      try {
        return await spawnPromise
      } finally {
        spawningActors.delete(key)
      }
    }

    const callActorDirect = <T>(actorName: string, msg: DoActorCall): T => {
      const raw: any = RawGenServer.call(actorName, msg, 30000)
      if (raw && typeof raw === "object") {
        if ("__bf_ok" in raw) {
          if (raw.__bf_ok === true) return raw.value as T
          const errVal = raw.error
          throw errVal instanceof Error ? errVal : new Error(String(errVal?.message ?? errVal))
        }
        if ("__tsbeam_effect_exit" in raw) {
          if (raw.__tsbeam_effect_exit === "ok") return raw.value as T
          const errVal = raw.error
          throw errVal instanceof Error ? errVal : new Error(String(errVal?.message ?? errVal))
        }
      }
      return raw as T
    }

    const callLocalFast = async <T>(
      bindingName: string,
      id: DurableObjectId,
      msg: DoActorCall
    ): Promise<T> => {
      const key = `${bindingName}:${id.toString()}`
      const existing = localActors.raw.get(key)
      if (existing !== undefined) {
        try {
          return callActorDirect<T>(existing, msg)
        } catch (err: any) {
          const em = String(err?.message ?? err ?? "").toLowerCase()
          if (!em.includes("noproc") && !em.includes("not alive") && !em.includes("not found")) {
            throw err
          }
          localActors.raw.delete(key)
          actorSummaries.raw.delete(key)
        }
      }
      const actorName = await getOrSpawnLocalActor(bindingName, id)
      return callActorDirect<T>(actorName, msg)
    }

    const fetchLocal = (
      bindingName: string,
      id: DurableObjectId,
      request: Request
    ): Promise<Response> => callLocalFast<Response>(bindingName, id, { _tag: "Fetch", req: request })

    const fetchLocalSerialized = (
      bindingName: string,
      objectIdHex: string,
      objectName: string | undefined,
      req: SerializedRequest
    ): Promise<SerializedResponse> =>
      callLocalFast<SerializedResponse>(
        bindingName,
        new BeamflareDurableObjectId(objectIdHex, objectName),
        { _tag: "FetchSerialized", req }
      )

    const rpcLocal = (
      bindingName: string,
      id: DurableObjectId,
      method: string,
      args: ReadonlyArray<unknown>
    ): Promise<unknown> => callLocalFast<unknown>(bindingName, id, { _tag: "Rpc", method, args })

    const getPeerEndpoint = async (nodeName: string): Promise<NodeInfo> => {
      const cached = peerCache.raw.get(nodeName)
      if (cached !== undefined) return cached
      const info = callNodeRouterDirect<NodeInfo>(nodeName, { _tag: "GetInfo" }, 5000)
      peerCache.raw.set(nodeName, info)
      return info
    }

    const dispatcher: LocalDispatcher = {
      getSelfNode: () => selfNode,
      getLiveNodes: () => getLiveClusterNodes(),
      fetchLocal,
      rpcLocal,
      getPeerEndpoint,
      recordRemoteHop: (info) => {
        try {
          metrics.raw.updateCounter("remote_hops", 1, 0)
        } catch {}
        eventBus.emit(
          "remote_hop",
          `${info.kind.toUpperCase()} ${info.bindingName}/${info.objectId.slice(0, 8)} -> ${info.toNode.split("@")[0]}`,
          { fromNode: selfNode, ...info }
        )
      }
    }

    for (const b of initialBindings) {
      env[b.name] = createNamespace(b.name, dispatcher)
    }
    ;(globalThis as any).__beamflare_env = env

    const scriptSecrets = new Map<string, Record<string, string>>()
    const scriptEnvs = new Map<string, Record<string, unknown>>()
    const scriptVersions = new Map<
      string,
      Array<{ readonly payload: RemoteDeployPayload; readonly deployedAt: number }>
    >()
    const MAX_VERSIONS_PER_SCRIPT = 10
    const promMetrics = new BeamflareMetrics()

    const recordVersionInHistory = (payload: RemoteDeployPayload, deployedAt: number): void => {
      let list = scriptVersions.get(payload.scriptName)
      if (!list) {
        list = []
        scriptVersions.set(payload.scriptName, list)
      }
      const existingIdx = list.findIndex((v) => v.payload.version === payload.version)
      if (existingIdx >= 0) {
        list[existingIdx] = { payload, deployedAt }
      } else {
        list.push({ payload, deployedAt })
        list.sort((a, b) => a.payload.version - b.payload.version)
        while (list.length > MAX_VERSIONS_PER_SCRIPT) list.shift()
      }
    }

    const listScriptVersions = (scriptName: string) => {
      const current = deployedScripts.get(scriptName)
      const list = scriptVersions.get(scriptName) ?? []
      return [...list]
        .reverse()
        .map((v) => ({
          version: v.payload.version,
          deploymentId: v.payload.deploymentId,
          etag: v.payload.etag,
          deployedAt: v.deployedAt,
          active: current?.version === v.payload.version && current?.etag === v.payload.etag
        }))
    }

    const persistentDeploysDir = dataDir !== ":memory:" ? path.join(dataDir, "deploys") : null
    const persistentSecretsFile = dataDir !== ":memory:" ? path.join(dataDir, "secrets.json") : null
    const persistentRoutesFile = dataDir !== ":memory:" ? path.join(dataDir, "routes.json") : null
    const persistentSchedulesFile = dataDir !== ":memory:" ? path.join(dataDir, "schedules.json") : null

    const routeTable = new RouteTable()
    const assetsStore = new AssetsStore(dataDir)

    const persistRoutesToDisk = (): void => {
      if (!persistentRoutesFile) return
      try {
        fs.mkdirSync(path.dirname(persistentRoutesFile), { recursive: true })
        const tmp = `${persistentRoutesFile}.tmp.${Date.now()}`
        fs.writeFileSync(tmp, JSON.stringify(routeTable.list(), null, 2), "utf8")
        fs.renameSync(tmp, persistentRoutesFile)
      } catch (err) {
        console.error("[beamflare] failed to persist routes:", err)
      }
    }

    const applyRouteLocal = (route: RouteEntry): void => {
      routeTable.upsert(route)
      persistRoutesToDisk()
    }

    const deleteRouteLocal = (id: string): void => {
      routeTable.delete(id)
      persistRoutesToDisk()
    }

    const cronScheduler = new CronScheduler({
      selfNode,
      getLiveNodes: getLiveClusterNodes,
      ownerFor,
      onFire: async (scriptName, cron, scheduledTime) => {
        const rec = deployedScripts.get(scriptName)
        if (!rec?.scheduledHandler) return
        const targetEnv = scriptEnvs.get(scriptName) ?? env
        const ctx: ExecutionContext = {
          waitUntil(p: Promise<unknown>) {
            p.catch((err) => console.error(`[beamflare] cron waitUntil error (${scriptName}):`, err))
          },
          passThroughOnException() {}
        }
        eventBus.emit("cron_fired", `cron '${cron}' fired on '${scriptName}'`, {
          scriptName,
          cron,
          scheduledTime
        })
        await rec.scheduledHandler({ scheduledTime, cron, noRetry() {} }, targetEnv, ctx)
      }
    })

    yield* Effect.acquireRelease(
      Effect.sync(() => {
        cronScheduler.start()
        return cronScheduler
      }),
      (sched) => Effect.sync(() => sched.stop())
    )

    const persistSchedulesToDisk = (): void => {
      if (!persistentSchedulesFile) return
      try {
        fs.mkdirSync(path.dirname(persistentSchedulesFile), { recursive: true })
        const tmp = `${persistentSchedulesFile}.tmp.${Date.now()}`
        fs.writeFileSync(tmp, JSON.stringify(cronScheduler.list(), null, 2), "utf8")
        fs.renameSync(tmp, persistentSchedulesFile)
      } catch (err) {
        console.error("[beamflare] failed to persist schedules:", err)
      }
    }

    const applySchedulesLocal = (scriptName: string, crons: ReadonlyArray<string>): void => {
      cronScheduler.setScriptSchedules(scriptName, crons)
      persistSchedulesToDisk()
    }

    const dispatchTailConsumers = (producerScriptName: string, trace: CloudflareTraceItem): void => {
      const producer = deployedScripts.get(producerScriptName)
      if (!producer || !producer.tailConsumers || producer.tailConsumers.length === 0) return
      for (const consumerName of producer.tailConsumers) {
        const consumer = deployedScripts.get(consumerName)
        if (!consumer?.tailHandler) continue
        const consumerEnv = scriptEnvs.get(consumerName) ?? env
        const tailCtx: ExecutionContext = {
          waitUntil(p: Promise<unknown>) {
            p.catch((err) => console.error(`[beamflare] tail waitUntil error (${consumerName}):`, err))
          },
          passThroughOnException() {}
        }
        eventBus.emit("tail_dispatched", `tail '${producerScriptName}' -> '${consumerName}'`, {
          producer: producerScriptName,
          consumer: consumerName
        })
        void Promise.resolve()
          .then(() => consumer.tailHandler!([trace], consumerEnv, tailCtx))
          .catch((err) => console.error(`[beamflare] tail consumer '${consumerName}' error:`, err))
      }
    }

    const persistSecretsToDisk = (): void => {
      if (!persistentSecretsFile) return
      try {
        fs.mkdirSync(path.dirname(persistentSecretsFile), { recursive: true })
        const obj: Record<string, Record<string, string>> = {}
        for (const [sName, bag] of scriptSecrets.entries()) {
          obj[sName] = { ...bag }
        }
        const tmp = `${persistentSecretsFile}.tmp.${Date.now()}`
        fs.writeFileSync(tmp, JSON.stringify(obj, null, 2), { encoding: "utf8", mode: 0o600 })
        fs.renameSync(tmp, persistentSecretsFile)
      } catch (err) {
        console.error("[beamflare] failed to persist secrets:", err)
      }
    }

    const applySecretLocal = (scriptName: string, name: string, value: string): void => {
      let bag = scriptSecrets.get(scriptName)
      if (!bag) {
        bag = {}
        scriptSecrets.set(scriptName, bag)
      }
      bag[name] = value
      env[name] = value
      const existingEnv = scriptEnvs.get(scriptName)
      if (existingEnv) existingEnv[name] = value
      persistSecretsToDisk()
    }

    const deleteSecretLocal = (scriptName: string, name: string): void => {
      const bag = scriptSecrets.get(scriptName)
      if (bag) delete bag[name]
      const existingEnv = scriptEnvs.get(scriptName)
      if (existingEnv) delete existingEnv[name]
      persistSecretsToDisk()
    }

    const readBeamFilesFromDir = (dir: string | undefined): ReadonlyArray<{ readonly name: string; readonly bytesBase64: string }> => {
      if (!dir || !fs.existsSync(dir)) return []
      return fs
        .readdirSync(dir)
        .filter((f) => f.endsWith(".beam"))
        .map((name) => ({ name, bytesBase64: fs.readFileSync(path.join(dir, name)).toString("base64") }))
    }

    const toDeployPayload = (record: DeployedScriptRecord): RemoteDeployPayload => ({
      scriptName: record.scriptName,
      version: record.version,
      etag: record.etag,
      deploymentId: record.deploymentId,
      mainModule: record.mainModule,
      entryModAtom: record.entryModAtom,
      needsIsolatePool: record.needsIsolatePool,
      beamFiles: record.beamFiles.length > 0 ? record.beamFiles : readBeamFilesFromDir(record.beamDir),
      doBindingSpecs: record.durableObjects.map((d) => ({ name: d.name, className: d.className })),
      extraBindings: record.extraBindings,
      tailConsumers: record.tailConsumers,
      assets: record.assets ?? assetsStore.getSyncPayload(record.scriptName),
      vars: record.vars
    })

    const persistDeployToDisk = (payload: RemoteDeployPayload, deployedAt: number): void => {
      if (!persistentDeploysDir) return
      try {
        const safeName = payload.scriptName.replace(/[^a-zA-Z0-9._-]/g, "_")
        const dir = path.join(persistentDeploysDir, safeName)
        const beamOut = path.join(dir, "beam")
        fs.mkdirSync(beamOut, { recursive: true })
        // Clean stale .beam files from previous versions of this script
        for (const old of fs.readdirSync(beamOut)) {
          if (old.endsWith(".beam")) {
            try { fs.unlinkSync(path.join(beamOut, old)) } catch {}
          }
        }
        for (const f of payload.beamFiles) {
          fs.writeFileSync(path.join(beamOut, f.name), Buffer.from(f.bytesBase64, "base64"))
        }
        const manifest = {
          scriptName: payload.scriptName,
          version: payload.version,
          etag: payload.etag,
          deploymentId: payload.deploymentId,
          mainModule: payload.mainModule,
          entryModAtom: payload.entryModAtom,
          needsIsolatePool: payload.needsIsolatePool,
          beamFileNames: payload.beamFiles.map((f) => f.name),
          doBindingSpecs: payload.doBindingSpecs,
          extraBindings: payload.extraBindings ?? [],
          tailConsumers: payload.tailConsumers ?? [],
          vars: payload.vars,
          deployedAt
        }
        const manifestPath = path.join(dir, "manifest.json")
        const tmp = `${manifestPath}.tmp.${Date.now()}`
        fs.writeFileSync(tmp, JSON.stringify(manifest, null, 2), "utf8")
        fs.renameSync(tmp, manifestPath)
      } catch (err) {
        console.error(`[beamflare] failed to persist deploy '${payload.scriptName}':`, err)
      }
    }

    const kvNamespaces = new Map<string, ReturnType<typeof createKVNamespaceBinding>>()
    const getOrCreateKvBinding = (namespaceId: string) => {
      let kv = kvNamespaces.get(namespaceId)
      if (!kv) {
        kv = createKVNamespaceBinding({ namespaceId, quepaxa: quepaxaCtx })
        kvNamespaces.set(namespaceId, kv)
      }
      return kv
    }

    const d1Databases = new Map<string, D1Database>()
    const getOrCreateD1Binding = (databaseId: string): D1Database => {
      let db = d1Databases.get(databaseId)
      if (!db) {
        db = createD1DatabaseBinding({
          databaseId,
          dataDir,
          nodeName: selfNode,
          quepaxa: quepaxaCtx
        })
        d1Databases.set(databaseId, db)
      }
      return db
    }

    const persistentQueueConsumersFile =
      dataDir !== ":memory:" ? path.join(dataDir, "queue-consumers.json") : null
    const persistQueueConsumers = (): void => {
      if (!persistentQueueConsumersFile) return
      try {
        fs.mkdirSync(path.dirname(persistentQueueConsumersFile), { recursive: true })
        const tmp = `${persistentQueueConsumersFile}.tmp.${Date.now()}`
        fs.writeFileSync(tmp, JSON.stringify(queueBroker.listConsumers(), null, 2), "utf8")
        fs.renameSync(tmp, persistentQueueConsumersFile)
      } catch {}
    }

    const queueReadyEts = yield* ETS.make<string, any>({ type: "ordered_set" }).pipe(
      Effect.mapError((e) => new Error(e.message))
    )
    const queueDelayedEts = yield* ETS.make<string, any>({ type: "ordered_set" }).pipe(
      Effect.mapError((e) => new Error(e.message))
    )
    const queueSeqEts = yield* ETS.make<string, number>({ type: "set" }).pipe(
      Effect.mapError((e) => new Error(e.message))
    )

    const queueBroker = new QueueBroker({
      dataDir,
      readyEts: queueReadyEts.raw,
      delayedEts: queueDelayedEts.raw,
      seqEts: queueSeqEts.raw,
      invokeConsumer: async (scriptName, batch, ctx) => {
        const rec = deployedScripts.get(scriptName)
        if (!rec?.queueHandler) {
          throw new Error(`Queue consumer script '${scriptName}' has no exported queue() handler`)
        }
        const recEnv = scriptEnvs.get(scriptName) ?? env
        await rec.queueHandler(batch, recEnv, ctx)
      },
      isRemoteOwner: (queueName) => {
        const liveNodes = getLiveClusterNodes()
        if (liveNodes.length <= 1) return false
        return ownerFor("queue", queueName, liveNodes) !== selfNode
      },
      forwardToOwner: async (queueName, items) => {
        const liveNodes = getLiveClusterNodes()
        if (liveNodes.length <= 1) return false
        const ownerNode = ownerFor("queue", queueName, liveNodes)
        if (ownerNode === selfNode) return false
        callNodeRouterDirect(ownerNode, { _tag: "QueueEnqueue", queueName, items }, 10000)
        return true
      },
      onEvent: (kind, summary, data) => {
        if (eventBus.hasActiveWatchers()) {
          eventBus.emit(kind as any, summary, data)
        }
      }
    })

    if (persistentQueueConsumersFile && fs.existsSync(persistentQueueConsumersFile)) {
      try {
        const saved = JSON.parse(fs.readFileSync(persistentQueueConsumersFile, "utf8")) as ReadonlyArray<QueueConsumerConfig>
        if (Array.isArray(saved)) {
          for (const c of saved) queueBroker.registerConsumer(c)
        }
      } catch {}
    }

    const applyQueueConsumerLocal = (consumer: QueueConsumerConfig): void => {
      queueBroker.registerConsumer(consumer)
      persistQueueConsumers()
    }

    const workflowEngine = new WorkflowEngine({
      dataDir,
      resolveEntrypoint: (scriptName, className) => {
        const rec = deployedScripts.get(scriptName)
        const ctor = rec?.workflowClasses?.[className]
        if (!ctor) return undefined
        return { ctor, env: scriptEnvs.get(scriptName) ?? env }
      },
      onEvent: (kind, summary, data) => {
        if (eventBus.hasActiveWatchers()) {
          eventBus.emit(kind as any, summary, data ?? {})
        }
      }
    })

    const materializeExtraBinding = (spec: ExtraBindingSpec, scriptName: string): unknown => {
      switch (spec.type) {
        case "ratelimit":
          return createRateLimitBinding(spec.limit ?? 300, spec.period ?? 60)
        case "analytics_engine":
          return createAnalyticsEngineBinding(spec.dataset ?? spec.name, (dataset, point) => {
            if (eventBus.hasActiveWatchers()) {
              eventBus.emit("analytics_point", `analytics[${dataset}]`, { dataset, ...point })
            }
          })
        case "service":
          return createServiceBinding(spec.service ?? spec.name, (svcName) => {
            const target = deployedScripts.get(svcName)
            if (!target) return undefined
            return { worker: target.worker, env: scriptEnvs.get(svcName) ?? env }
          })
        case "version_metadata":
          return { id: instanceNonce, tag: "", timestamp: new Date().toISOString() }
        case "kv_namespace":
          return getOrCreateKvBinding(spec.namespaceId ?? spec.name)
        case "d1":
          return getOrCreateD1Binding(spec.databaseId ?? spec.name)
        case "queue":
          return queueBroker.createProducerBinding(spec.queueName ?? spec.name)
        case "workflow":
          return workflowEngine.createBinding({
            workflowName: spec.workflowName ?? spec.name,
            className: spec.className ?? "",
            scriptName: spec.scriptName ?? scriptName
          })
        case "r2_bucket":
          return createR2BucketBinding({
            bucketName: spec.bucketName ?? spec.name,
            dataDir
          })
        case "assets":
          return assetsStore.createBinding(scriptName)
        case "hyperdrive": {
          const urlStr =
            process.env[`HYPERDRIVE_${spec.name}_URL`] ||
            process.env.DATABASE_URL ||
            "postgres://postgres:postgres@127.0.0.1:5432/postgres"
          let parsed: URL
          try {
            parsed = new URL(urlStr)
          } catch {
            parsed = new URL("postgres://postgres:postgres@127.0.0.1:5432/postgres")
          }
          return {
            connectionString: parsed.toString(),
            host: parsed.hostname,
            port: parsed.port ? Number(parsed.port) : 5432,
            user: decodeURIComponent(parsed.username || "postgres"),
            password: decodeURIComponent(parsed.password || "postgres"),
            database: parsed.pathname.replace(/^\//, "") || "postgres"
          }
        }
      }
    }

    const activateDeployedRecord = async (record: DeployedScriptRecord): Promise<void> => {
      const versionMeta = {
        id: record.deploymentId,
        tag: `v${record.version}`,
        timestamp: new Date(record.deployedAt).toISOString()
      }
      env.CF_VERSION_METADATA = versionMeta
      const targetEnv: Record<string, unknown> = {
        CF_VERSION_METADATA: versionMeta,
        ...(config.vars ?? {}),
        ...(scriptSecrets.get(record.scriptName) ?? {}),
        ...record.vars
      }

      // Stop any running local actors whose DO binding class was upgraded so they pick up the new .beam code cleanly
      for (const b of record.durableObjects) {
        bindingsByName.set(b.name, b)
        const ns = createNamespace(b.name, dispatcher)
        env[b.name] = ns
        targetEnv[b.name] = ns
        const prefix = `${b.name}:`
        for (const [key, actorName] of localActors.raw.entries()) {
          if (key.startsWith(prefix)) {
            localActors.raw.delete(key)
            actorSummaries.raw.delete(key)
            await Effect.runPromise(GenServer.stopServer(actorName).pipe(Effect.ignore))
          }
        }
      }

      for (const extra of record.extraBindings ?? []) {
        const val = materializeExtraBinding(extra, record.scriptName)
        env[extra.name] = val
        targetEnv[extra.name] = val
      }
      // Always expose `ASSETS` binding if the script uploaded static assets without an explicit binding name
      if (!targetEnv.ASSETS && assetsStore.getScriptBundle(record.scriptName)) {
        const assetsBinding = assetsStore.createBinding(record.scriptName)
        env.ASSETS = assetsBinding
        targetEnv.ASSETS = assetsBinding
      }

      for (const [k, v] of Object.entries(record.vars)) {
        env[k] = v
      }
      for (const [k, v] of Object.entries(scriptSecrets.get(record.scriptName) ?? {})) {
        env[k] = v
      }

      const prevRecord = deployedScripts.get(record.scriptName)
      scriptEnvs.set(record.scriptName, targetEnv)
      deployedScripts.set(record.scriptName, record)
      if (prevRecord && prevRecord.worker !== record.worker) {
        disposeWorkerPool(prevRecord.worker)
      }
      recordVersionInHistory(toDeployPayload(record), record.deployedAt)
      activeScriptName = record.scriptName
      activeWorker = { scriptName: record.scriptName, worker: record.worker, env: targetEnv }
      ;(globalThis as any).__beamflare_env = env
    }

    const loadDeployPayloadLocal = async (
      payload: RemoteDeployPayload,
      deployedAt: number,
      persist: boolean
    ): Promise<void> => {
      if (payload.assets) {
        assetsStore.applySyncPayload(payload.assets)
      }
      const existing = deployedScripts.get(payload.scriptName)
      if (existing && existing.etag === payload.etag && existing.version === payload.version) {
        return
      }
      const stageBeamDir = path.join(
        os.tmpdir(),
        "beamflare-deploys",
        `peer_${payload.scriptName.replace(/[^a-zA-Z0-9._-]/g, "_")}_v${payload.version}_${Date.now()}`
      )
      fs.mkdirSync(stageBeamDir, { recursive: true })
      for (const f of payload.beamFiles) {
        fs.writeFileSync(path.join(stageBeamDir, f.name), Buffer.from(f.bytesBase64, "base64"))
      }
      RawHotReload.upgradeFromDir(stageBeamDir)
      const prevOtel = (globalThis as any)[OTEL_GLOBAL_SYM]
      const savedProcess = globalThis.process
      const preImportKeys = payload.needsIsolatePool ? new Set(Object.getOwnPropertyNames(globalThis)) : null
      const PROTECTED_GLOBALS = new Set(["process", "Buffer", "navigator", "global", "globalThis", "console"])
      let addedGlobalKeys = false
      const isolatedOtel: Record<string, unknown> = {}
      ;(globalThis as any)[OTEL_GLOBAL_SYM] = isolatedOtel
      let modExports: Record<string, any>
      try {
        modExports = await import(payload.entryModAtom)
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
      const durableObjects: Array<DurableObjectBindingConfig> = payload.doBindingSpecs.map((spec) => ({
        name: spec.name,
        className: spec.className,
        constructor: modExports[spec.className]
      }))
      const workflowClasses: Record<string, new (ctx: any, env: any) => any> = {}
      for (const [expName, expVal] of Object.entries(modExports)) {
        if (typeof expVal === "function" && typeof (expVal as any).prototype?.run === "function") {
          workflowClasses[expName] = expVal as any
        }
      }
      const rawDefault = modExports.default
      const baseWorker =
        typeof rawDefault?.fetch === "function"
          ? rawDefault
          : {
              fetch: async (request: Request, reqEnv: any, ctx: any) => {
                const url = new URL(request.url)
                if (url.pathname === "/__tail" && typeof rawDefault?.tail === "function") {
                  const events = request.method === "POST" ? await request.json() : []
                  await rawDefault.tail(events, reqEnv, ctx)
                  return new Response(JSON.stringify({ ok: true, handler: "tail" }), {
                    status: 200,
                    headers: { "content-type": "application/json" }
                  })
                }
                if (url.pathname === "/__scheduled" && typeof rawDefault?.scheduled === "function") {
                  await rawDefault.scheduled({ scheduledTime: Date.now(), cron: "" }, reqEnv, ctx)
                  return new Response(JSON.stringify({ ok: true, handler: "scheduled" }), {
                    status: 200,
                    headers: { "content-type": "application/json" }
                  })
                }
                return new Response(JSON.stringify({ ok: true, script: payload.scriptName }), {
                  status: 200,
                  headers: { "content-type": "application/json" }
                })
              }
            }
      const scheduledHandler =
        typeof rawDefault?.scheduled === "function"
          ? async (controller: any, reqEnv: any, ctx: any) => {
              const prev = (globalThis as any)[OTEL_GLOBAL_SYM]
              ;(globalThis as any)[OTEL_GLOBAL_SYM] = isolatedOtel
              try {
                return await rawDefault.scheduled(controller, reqEnv, ctx)
              } finally {
                ;(globalThis as any)[OTEL_GLOBAL_SYM] = prev
              }
            }
          : undefined
      const tailHandler =
        typeof rawDefault?.tail === "function"
          ? async (events: ReadonlyArray<any>, reqEnv: any, ctx: any) => {
              const prev = (globalThis as any)[OTEL_GLOBAL_SYM]
              ;(globalThis as any)[OTEL_GLOBAL_SYM] = isolatedOtel
              try {
                return await rawDefault.tail(events, reqEnv, ctx)
              } finally {
                ;(globalThis as any)[OTEL_GLOBAL_SYM] = prev
              }
            }
          : undefined
      const queueHandler =
        typeof rawDefault?.queue === "function"
          ? async (batch: any, reqEnv: any, ctx: any) => {
              const prev = (globalThis as any)[OTEL_GLOBAL_SYM]
              ;(globalThis as any)[OTEL_GLOBAL_SYM] = isolatedOtel
              try {
                return await rawDefault.queue(batch, reqEnv, ctx)
              } finally {
                ;(globalThis as any)[OTEL_GLOBAL_SYM] = prev
              }
            }
          : undefined
      // Release large in-memory base64 .beam strings once staged on disk (loaded lazily for peer sync)
      const retainInRam = !stageBeamDir || !fs.existsSync(stageBeamDir)
      await activateDeployedRecord({
        scriptName: payload.scriptName,
        version: payload.version,
        etag: payload.etag,
        deploymentId: payload.deploymentId,
        mainModule: payload.mainModule,
        worker: wrapWorkerWithIsolatedOtel(
          baseWorker,
          isolatedOtel,
          payload.needsIsolatePool ? payload.entryModAtom : undefined,
          addedGlobalKeys
        ),
        scheduledHandler,
        tailHandler,
        queueHandler,
        workflowClasses,
        tailConsumers: payload.tailConsumers ?? [],
        durableObjects,
        extraBindings: (payload.extraBindings ?? []) as ReadonlyArray<ExtraBindingSpec>,
        vars: payload.vars,
        beamDir: stageBeamDir,
        beamFiles: retainInRam ? payload.beamFiles : [],
        entryModAtom: payload.entryModAtom,
        needsIsolatePool: payload.needsIsolatePool,
        deployedAt
      })
      if (persist) {
        persistDeployToDisk(payload, deployedAt)
      }
    }

    const handleRemoteDeploy = async (payload: RemoteDeployPayload): Promise<void> => {
      await loadDeployPayloadLocal(payload, Date.now(), true)
    }

    const getDeployCatalog = (): DeployCatalogSnapshot => {
      const secrets: Record<string, Record<string, string>> = {}
      for (const [sName, bag] of scriptSecrets.entries()) {
        secrets[sName] = { ...bag }
      }
      return {
        scripts: [...deployedScripts.values()]
          .sort((a, b) => a.deployedAt - b.deployedAt)
          .map(toDeployPayload),
        secrets,
        routes: routeTable.list(),
        schedules: cronScheduler.list(),
        assets: assetsStore.listAllSyncPayloads(),
        queueConsumers: queueBroker.listConsumers()
      }
    }

    // Restore persisted routes & schedules from DATA_DIR on startup!
    if (persistentRoutesFile && fs.existsSync(persistentRoutesFile)) {
      try {
        const savedRoutes = JSON.parse(fs.readFileSync(persistentRoutesFile, "utf8")) as ReadonlyArray<RouteEntry>
        if (Array.isArray(savedRoutes)) routeTable.loadAll(savedRoutes)
      } catch (err) {
        console.error("[beamflare] failed to restore persisted routes:", err)
      }
    }

    if (persistentSchedulesFile && fs.existsSync(persistentSchedulesFile)) {
      try {
        const savedScheds = JSON.parse(
          fs.readFileSync(persistentSchedulesFile, "utf8")
        ) as ReadonlyArray<ScriptScheduleEntry>
        if (Array.isArray(savedScheds)) cronScheduler.loadAll(savedScheds)
      } catch (err) {
        console.error("[beamflare] failed to restore persisted schedules:", err)
      }
    }

    // Restore persisted secrets & deployed .beam bundles from DATA_DIR on startup!
    if (persistentSecretsFile && fs.existsSync(persistentSecretsFile)) {
      try {
        const saved = JSON.parse(fs.readFileSync(persistentSecretsFile, "utf8")) as Record<
          string,
          Record<string, string>
        >
        for (const [sName, bag] of Object.entries(saved)) {
          if (bag && typeof bag === "object") {
            const copy = { ...bag }
            scriptSecrets.set(sName, copy)
            for (const [k, v] of Object.entries(copy)) env[k] = v
          }
        }
      } catch (err) {
        console.error("[beamflare] failed to restore persisted secrets:", err)
      }
    }

    if (persistentDeploysDir && fs.existsSync(persistentDeploysDir)) {
      const manifests: Array<{ readonly dir: string; readonly manifest: any }> = []
      for (const entry of fs.readdirSync(persistentDeploysDir)) {
        const mPath = path.join(persistentDeploysDir, entry, "manifest.json")
        if (!fs.existsSync(mPath)) continue
        try {
          manifests.push({
            dir: path.join(persistentDeploysDir, entry),
            manifest: JSON.parse(fs.readFileSync(mPath, "utf8"))
          })
        } catch {}
      }
      manifests.sort((a, b) => (a.manifest.deployedAt ?? 0) - (b.manifest.deployedAt ?? 0))
      for (const { dir, manifest } of manifests) {
        try {
          const beamOut = path.join(dir, "beam")
          const beamNames: Array<string> = Array.isArray(manifest.beamFileNames)
            ? manifest.beamFileNames
            : fs.readdirSync(beamOut).filter((f) => f.endsWith(".beam"))
          const beamFiles = beamNames.map((name) => ({
            name,
            bytesBase64: fs.readFileSync(path.join(beamOut, name)).toString("base64")
          }))
          const payload: RemoteDeployPayload = {
            scriptName: manifest.scriptName,
            version: manifest.version,
            etag: manifest.etag,
            deploymentId: manifest.deploymentId,
            mainModule: manifest.mainModule,
            entryModAtom: manifest.entryModAtom,
            needsIsolatePool: manifest.needsIsolatePool,
            beamFiles,
            doBindingSpecs: manifest.doBindingSpecs ?? [],
            extraBindings: manifest.extraBindings ?? [],
            tailConsumers: manifest.tailConsumers ?? [],
            vars: manifest.vars ?? {}
          }
          yield* Effect.tryPromise({
            try: async () => {
              await loadDeployPayloadLocal(payload, manifest.deployedAt ?? Date.now(), false)
              console.log(
                `[beamflare] restored '${manifest.scriptName}' v${manifest.version} from ${dir} (${beamFiles.length} .beam modules)`
              )
              // Warm up large multi-chunk SSR bundles before opening HTTP readiness so LBs never route into cold init
              if (beamFiles.length >= 50 && process.env.BEAMFLARE_DISABLE_WARMUP !== "1") {
                const rec = deployedScripts.get(manifest.scriptName)
                const recEnv = scriptEnvs.get(manifest.scriptName) ?? env
                if (rec?.worker?.fetch) {
                  const t0 = Date.now()
                  const noopCtx = { waitUntil: () => {}, passThroughOnException: () => {} }
                  try {
                    const r = await rec.worker.fetch(
                      new Request(`http://${advertiseHost}:${boundPort}/`),
                      recEnv,
                      noopCtx
                    )
                    await r?.text?.()
                    console.log(`[beamflare] warmed up '${manifest.scriptName}' in ${Date.now() - t0}ms`)
                  } catch {}
                }
              }
            },
            catch: (e) => (e instanceof Error ? e : new Error(String(e)))
          }).pipe(
            Effect.catch((err) =>
              Effect.sync(() => console.error(`[beamflare] failed restoring '${manifest.scriptName}':`, err))
            )
          )
        } catch (err) {
          console.error(`[beamflare] failed reading persisted deploy '${dir}':`, err)
        }
      }
      workflowEngine.resumePending()
    }

    const wranglerCallbacks: WranglerDeployCallbacks = {
      assetsStore,
      onDeployed: async (record) => {
        await activateDeployedRecord(record)
        const payload = toDeployPayload(record)
        persistDeployToDisk(payload, record.deployedAt)
        eventBus.emit(
          "wrangler_deploy",
          `deployed '${record.scriptName}' v${record.version} (${record.beamFiles.length} .beam modules)`,
          {
            scriptName: record.scriptName,
            version: record.version,
            beamCount: record.beamFiles.length,
            durableObjects: record.durableObjects.map((d) => `${d.name}:${d.className}`)
          }
        )
        // Replicate compiled .beam bundle (and chunked static asset blobs) to all live peer nodes!
        const peers = getLiveClusterNodes().filter((n) => n !== selfNode)
        if (peers.length > 0) {
          const allBlobs = payload.assets?.blobs ?? []
          const CHUNK_BYTES = 4 * 1024 * 1024
          const chunks: Array<Array<{ readonly hash: string; readonly bytesBase64: string }>> = []
          let cur: Array<{ readonly hash: string; readonly bytesBase64: string }> = []
          let curBytes = 0
          for (const blob of allBlobs) {
            if (cur.length > 0 && curBytes + blob.bytesBase64.length > CHUNK_BYTES) {
              chunks.push(cur)
              cur = []
              curBytes = 0
            }
            cur.push(blob)
            curBytes += blob.bytesBase64.length
          }
          if (cur.length > 0) chunks.push(cur)

          const lightPayload: RemoteDeployPayload = payload.assets
            ? { ...payload, assets: { ...payload.assets, blobs: [] } }
            : payload

          await Promise.allSettled(
            peers.map(async (peer) => {
              for (const blobChunk of chunks) {
                await Effect.runPromise(
                  GenServer.call(
                    { name: NODE_ROUTER_NAME, node: peer },
                    { _tag: "SyncAssetBlobs", blobs: blobChunk } as NodeRouterCall,
                    { timeout: "60 seconds" }
                  )
                )
              }
              await Effect.runPromise(
                GenServer.call(
                  { name: NODE_ROUTER_NAME, node: peer },
                  { _tag: "DeployBundle", payload: lightPayload } as NodeRouterCall,
                  { timeout: "120 seconds" }
                )
              )
            })
          )
        }
      },
      onSecretPut: async (scriptName, name, value) => {
        applySecretLocal(scriptName, name, value)
        const peers = getLiveClusterNodes().filter((n) => n !== selfNode)
        if (peers.length > 0) {
          await Promise.allSettled(
            peers.map((peer) =>
              Effect.runPromise(
                GenServer.call(
                  { name: NODE_ROUTER_NAME, node: peer },
                  { _tag: "SyncSecret", scriptName, name, value } as NodeRouterCall,
                  { timeout: "5 seconds" }
                )
              )
            )
          )
        }
      },
      onSecretDelete: async (scriptName, name) => {
        deleteSecretLocal(scriptName, name)
        const peers = getLiveClusterNodes().filter((n) => n !== selfNode)
        if (peers.length > 0) {
          await Promise.allSettled(
            peers.map((peer) =>
              Effect.runPromise(
                GenServer.call(
                  { name: NODE_ROUTER_NAME, node: peer },
                  { _tag: "DeleteSecret", scriptName, name } as NodeRouterCall,
                  { timeout: "5 seconds" }
                )
              )
            )
          )
        }
      },
      onRouteUpsert: async (route) => {
        applyRouteLocal(route)
        const peers = getLiveClusterNodes().filter((n) => n !== selfNode)
        if (peers.length > 0) {
          await Promise.allSettled(
            peers.map((peer) =>
              Effect.runPromise(
                GenServer.call(
                  { name: NODE_ROUTER_NAME, node: peer },
                  { _tag: "SyncRoute", route } as NodeRouterCall,
                  { timeout: "5 seconds" }
                )
              )
            )
          )
        }
      },
      onRouteDelete: async (id) => {
        deleteRouteLocal(id)
        const peers = getLiveClusterNodes().filter((n) => n !== selfNode)
        if (peers.length > 0) {
          await Promise.allSettled(
            peers.map((peer) =>
              Effect.runPromise(
                GenServer.call(
                  { name: NODE_ROUTER_NAME, node: peer },
                  { _tag: "DeleteRoute", id } as NodeRouterCall,
                  { timeout: "5 seconds" }
                )
              )
            )
          )
        }
      },
      listRoutes: () => routeTable.list(),
      onSchedulesPut: async (scriptName, crons) => {
        applySchedulesLocal(scriptName, crons)
        const peers = getLiveClusterNodes().filter((n) => n !== selfNode)
        if (peers.length > 0) {
          await Promise.allSettled(
            peers.map((peer) =>
              Effect.runPromise(
                GenServer.call(
                  { name: NODE_ROUTER_NAME, node: peer },
                  { _tag: "SyncSchedules", scriptName, crons } as NodeRouterCall,
                  { timeout: "5 seconds" }
                )
              )
            )
          )
        }
      },
      onKvBulkPut: async (namespaceId, entries) => {
        const kv = getOrCreateKvBinding(namespaceId)
        for (const item of entries) {
          const val = item.base64 ? Buffer.from(item.value, "base64").toString("utf8") : item.value
          await kv.put(item.key, val, {
            ...(item.expiration !== undefined ? { expiration: item.expiration } : {}),
            ...(item.expiration_ttl !== undefined ? { expirationTtl: item.expiration_ttl } : {}),
            ...(item.metadata !== undefined ? { metadata: item.metadata } : {})
          })
        }
      },
      onKvGet: async (namespaceId, key) => {
        const kv = getOrCreateKvBinding(namespaceId)
        return await kv.get(key)
      },
      onKvDelete: async (namespaceId, key) => {
        const kv = getOrCreateKvBinding(namespaceId)
        await kv.delete(key)
      },
      onD1Query: async (databaseId, sql, params) => {
        const db = getOrCreateD1Binding(databaseId)
        const ps = params && params.length > 0 ? db.prepare(sql).bind(...params) : db.prepare(sql)
        const res = await ps.all()
        return { results: res.results, success: true as const, meta: res.meta as unknown as Record<string, unknown> }
      },
      onQueueConsumerPut: async (consumer) => {
        applyQueueConsumerLocal(consumer)
        const peers = getLiveClusterNodes().filter((n) => n !== selfNode)
        if (peers.length > 0) {
          await Promise.allSettled(
            peers.map((peer) =>
              Effect.runPromise(
                GenServer.call(
                  { name: NODE_ROUTER_NAME, node: peer },
                  { _tag: "SyncQueueConsumer", consumer } as NodeRouterCall,
                  { timeout: "5 seconds" }
                )
              )
            )
          )
        }
      },
      listQueueConsumers: () => queueBroker.listConsumers(),
      listSecrets: (scriptName) => Object.keys(scriptSecrets.get(scriptName) ?? {}),
      listVersions: listScriptVersions,
      getDeployed: (scriptName) => deployedScripts.get(scriptName),
      listDeployed: () => [...deployedScripts.values()],
      getTailWsUrl: (tailId) => `ws://${advertiseHost}:${boundPort}/__beamflare/tail/${tailId}`
    }

    const rollbackScript = async (
      scriptName: string,
      targetVersion?: number
    ): Promise<Record<string, unknown>> => {
      const list = scriptVersions.get(scriptName) ?? []
      if (list.length === 0) {
        throw new Error(`No deployed versions found for '${scriptName}'`)
      }
      const current = deployedScripts.get(scriptName)
      let chosen: { readonly payload: RemoteDeployPayload; readonly deployedAt: number } | undefined
      if (targetVersion !== undefined) {
        chosen = list.find((v) => v.payload.version === targetVersion)
        if (!chosen) {
          throw new Error(
            `Version v${targetVersion} not found for '${scriptName}' (available: ${list.map((v) => `v${v.payload.version}`).join(", ")})`
          )
        }
      } else {
        // Pick the most recent version that isn't currently active
        const candidates = [...list].reverse().filter((v) => v.payload.version !== current?.version)
        chosen = candidates[0] ?? list[list.length - 1]
      }

      await loadDeployPayloadLocal(chosen.payload, Date.now(), true)
      eventBus.emit(
        "wrangler_deploy",
        `rolled back '${scriptName}' to v${chosen.payload.version} (instant .beam hot-swap)`,
        {
          scriptName,
          version: chosen.payload.version,
          previousVersion: current?.version ?? null,
          rollback: true
        }
      )
      const peers = getLiveClusterNodes().filter((n) => n !== selfNode)
      if (peers.length > 0) {
        await Promise.allSettled(
          peers.map((peer) =>
            Effect.runPromise(
              GenServer.call(
                { name: NODE_ROUTER_NAME, node: peer },
                { _tag: "DeployBundle", payload: chosen!.payload } as NodeRouterCall,
                { timeout: "10 seconds" }
              )
            )
          )
        )
      }
      return {
        ok: true,
        scriptName,
        rolledBackTo: chosen.payload.version,
        previousVersion: current?.version ?? null,
        etag: chosen.payload.etag,
        replicatedPeers: peers.length
      }
    }

    const inspectLocalDo = async (
      bindingName: string,
      objectIdHex: string,
      objectName?: string
    ): Promise<Record<string, unknown>> => {
      const id = new BeamflareDurableObjectId(objectIdHex, objectName)
      const data = await callLocalFast<Record<string, unknown>>(bindingName, id, { _tag: "Inspect" })
      return { ...data, ownerNode: selfNode }
    }

    const triggerLocalDoAlarm = async (
      bindingName: string,
      objectIdHex: string,
      objectName?: string
    ): Promise<Record<string, unknown>> => {
      const id = new BeamflareDurableObjectId(objectIdHex, objectName)
      const data = await callLocalFast<Record<string, unknown>>(bindingName, id, { _tag: "TriggerAlarm" })
      return { ...data, bindingName, id: objectIdHex, ownerNode: selfNode }
    }

    const inspectDo = async (bindingName: string, nameOrHex: string): Promise<Record<string, unknown>> => {
      const isHex = /^[0-9a-f]{64}$/i.test(nameOrHex)
      const id = isHex
        ? new BeamflareDurableObjectId(nameOrHex.toLowerCase())
        : BeamflareDurableObjectId.fromName(bindingName, nameOrHex)
      const owner = ownerFor(bindingName, id.toString(), getLiveClusterNodes())
      if (owner === selfNode) {
        return await inspectLocalDo(bindingName, id.toString(), id.name)
      }
      return await Effect.runPromise(
        GenServer.call<Record<string, unknown>, NodeRouterCall, Error>(
          { name: NODE_ROUTER_NAME, node: owner },
          { _tag: "InspectDo", bindingName, objectIdHex: id.toString(), objectName: id.name },
          { timeout: "15 seconds" }
        )
      )
    }

    const triggerDoAlarm = async (bindingName: string, nameOrHex: string): Promise<Record<string, unknown>> => {
      const isHex = /^[0-9a-f]{64}$/i.test(nameOrHex)
      const id = isHex
        ? new BeamflareDurableObjectId(nameOrHex.toLowerCase())
        : BeamflareDurableObjectId.fromName(bindingName, nameOrHex)
      const owner = ownerFor(bindingName, id.toString(), getLiveClusterNodes())
      if (owner === selfNode) {
        return await triggerLocalDoAlarm(bindingName, id.toString(), id.name)
      }
      return await Effect.runPromise(
        GenServer.call<Record<string, unknown>, NodeRouterCall, Error>(
          { name: NODE_ROUTER_NAME, node: owner },
          { _tag: "TriggerDoAlarm", bindingName, objectIdHex: id.toString(), objectName: id.name },
          { timeout: "15 seconds" }
        )
      )
    }

    const renderMetrics = (): string => {
      const qp = quepaxaCtx ? quepaxaCtx.engine.getStats() : null
      return promMetrics.renderPrometheus({
        node: selfNode,
        liveNodes: getLiveClusterNodes().length,
        deployedScripts: deployedScripts.size,
        routes: routeTable.list().length,
        schedules: cronScheduler.list().length,
        activeObjects: localActors.raw.size,
        objectsSpawned: metrics.raw.get("objects_spawned") ?? 0,
        remoteHops: metrics.raw.get("remote_hops") ?? 0,
        quepaxa: qp
          ? {
              committedSlot: qp.lastSlot,
              phase0Count: qp.phase0FastDecisions,
              phase2Count: qp.phase2SlowDecisions
            }
          : null,
        cache: getGlobalCacheStats()
      })
    }

    const getStatus = () => {
      const liveNodes = getLiveClusterNodes()
      const objects: Array<ActorSummary> = []
      for (const getter of actorSummaries.raw.values()) {
        try {
          objects.push(getter())
        } catch {}
      }
      return {
        node: selfNode,
        peers: liveNodes.filter((n) => n !== selfNode),
        liveNodes,
        httpHost: advertiseHost,
        httpPort: boundPort,
        storageEngine,
        quepaxa: quepaxaCtx ? quepaxaCtx.engine.getStats() : null,
        activeScript: activeScriptName ?? null,
        deployedScripts: [...deployedScripts.values()].map((s) => ({
          name: s.scriptName,
          version: s.version,
          etag: s.etag,
          durableObjects: s.durableObjects.map((d) => `${d.name}:${d.className}`),
          tailConsumers: s.tailConsumers
        })),
        routes: routeTable.list(),
        schedules: cronScheduler.list(),
        queues: queueBroker.listStats(),
        workflows: workflowEngine.listStats(),
        cache: getGlobalCacheStats(),
        activeObjects: localActors.raw.size,
        objects,
        objectsSpawned: metrics.raw.get("objects_spawned") ?? 0,
        totalRequests: metrics.raw.get("total_requests") ?? 0,
        remoteHops: metrics.raw.get("remote_hops") ?? 0,
        bindings: [...bindingsByName.values()].map((b) => ({ name: b.name, className: b.className }))
      }
    }

    const getClusterSnapshot = async (): Promise<Record<string, unknown>> => {
      const localStatus = getStatus()
      const peers = getLiveClusterNodes().filter((n) => n !== selfNode)
      const peerStatuses = await Promise.all(
        peers.map((peer) =>
          Effect.runPromise(
            GenServer.call<Record<string, unknown>, NodeRouterCall, Error>(
              { name: NODE_ROUTER_NAME, node: peer },
              { _tag: "GetFullStatus" },
              { timeout: "2 seconds" }
            ).pipe(Effect.catch(() => Effect.succeed(null)))
          )
        )
      )
      const nodes = [localStatus, ...peerStatuses.filter((s): s is Record<string, unknown> => s !== null)].sort(
        (a, b) => String(a.node).localeCompare(String(b.node))
      )
      return {
        selfNode,
        storageEngine,
        timestamp: Date.now(),
        nodes,
        recentEvents: eventBus.recent(100)
      }
    }

    const resolveShard = (binding: string, name: string): Record<string, unknown> => {
      const hex = /^[0-9a-f]{64}$/i.test(name)
        ? name.toLowerCase()
        : BeamflareDurableObjectId.fromName(binding, name).toString()
      const liveNodes = getLiveClusterNodes()
      return {
        binding,
        name,
        objectId: hex,
        ownerNode: ownerFor(binding, hex, liveNodes),
        liveNodes
      }
    }

    // 3. Register cross-node `beamflare_node_router` GenServer (zero-Fiber raw sunbeam GenServer!)
    const nodeRouterHandlers: NodeRouterHandlers = {
      handleLocalFetchSerialized: fetchLocalSerialized,
      handleLocalRpc: (bindingName, objectIdHex, objectName, method, args) =>
        rpcLocal(bindingName, new BeamflareDurableObjectId(objectIdHex, objectName), method, args),
      handleRemoteDeploy,
      handleSyncAssetBlobs: (blobs) => {
        for (const b of blobs) {
          assetsStore.putBlob(b.hash, Buffer.from(b.bytesBase64, "base64"))
        }
      },
      handleSyncSecret: applySecretLocal,
      handleDeleteSecret: deleteSecretLocal,
      handleSyncRoute: applyRouteLocal,
      handleDeleteRoute: deleteRouteLocal,
      handleSyncSchedules: applySchedulesLocal,
      handleSyncQueueConsumer: applyQueueConsumerLocal,
      handleQueueEnqueue: (queueName, items) => queueBroker.enqueueLocal(queueName, items),
      handleLocalInspect: inspectLocalDo,
      handleLocalTriggerAlarm: triggerLocalDoAlarm,
      getDeployCatalog,
      getNodeInfo: () => ({
        node: selfNode,
        httpHost: advertiseHost,
        httpPort: boundPort,
        activeObjects: localActors.raw.size
      }),
      getFullStatus: getStatus
    }
    yield* Effect.acquireRelease(
      Effect.try({
        try: () => RawGenServer.start(NodeRouterRawHandler as any, nodeRouterHandlers, { name: NODE_ROUTER_NAME }),
        catch: (e) => (e instanceof Error ? e : new Error(String(e)))
      }),
      () =>
        Effect.sync(() => {
          try {
            RawGenServer.stop(NODE_ROUTER_NAME)
          } catch {}
        })
    )

    // 3b. Joining-node auto-sync: whenever a new peer appears, pull any deployed scripts & secrets we don't have yet
    const syncedPeers = new Set<string>()
    let syncingCatalog = false
    const syncCatalogFromPeers = async (): Promise<void> => {
      if (syncingCatalog) return
      const peers = getLiveClusterNodes().filter((n) => n !== selfNode && !syncedPeers.has(n))
      if (peers.length === 0) return
      syncingCatalog = true
      try {
        for (const peer of peers) {
          try {
            const catalog = await Effect.runPromise(
              GenServer.call<DeployCatalogSnapshot, NodeRouterCall, Error>(
                { name: NODE_ROUTER_NAME, node: peer },
                { _tag: "GetDeployCatalog" },
                { timeout: "120 seconds" }
              )
            )
            syncedPeers.add(peer)
            for (const [sName, bag] of Object.entries(catalog.secrets ?? {})) {
              for (const [k, v] of Object.entries(bag)) {
                if (scriptSecrets.get(sName)?.[k] !== v) {
                  applySecretLocal(sName, k, v)
                }
              }
            }
            for (const assetPayload of catalog.assets ?? []) {
              assetsStore.applySyncPayload(assetPayload)
            }
            for (const scriptPayload of catalog.scripts ?? []) {
              const local = deployedScripts.get(scriptPayload.scriptName)
              if (!local || scriptPayload.version > local.version || scriptPayload.etag !== local.etag) {
                await loadDeployPayloadLocal(scriptPayload, Date.now(), true)
              }
            }
            for (const r of catalog.routes ?? []) {
              applyRouteLocal(r)
            }
            for (const sch of catalog.schedules ?? []) {
              applySchedulesLocal(sch.scriptName, sch.crons)
            }
            for (const qc of catalog.queueConsumers ?? []) {
              applyQueueConsumerLocal(qc)
            }
          } catch {
            // Peer NodeRouter may still be starting; retry on next tick
          }
        }
      } finally {
        syncingCatalog = false
      }
    }

    yield* Effect.acquireRelease(
      Effect.sync(() => {
        void syncCatalogFromPeers()
        const timer = setInterval(() => {
          const liveSet = new Set(getLiveClusterNodes())
          for (const p of syncedPeers) {
            if (!liveSet.has(p)) syncedPeers.delete(p)
          }
          void syncCatalogFromPeers()
        }, 400)
        return timer
      }),
      (timer) =>
        Effect.sync(() => {
          clearInterval(timer)
          queueBroker.stop()
          workflowEngine.stop()
        })
    )

    // 4. Start HTTP/1.1 + RFC 6455 WebSocket Gateway (auto-closed on Scope exit)
    const gateway = yield* Effect.acquireRelease(
      Effect.tryPromise({
        try: () =>
          startGateway({
            host,
            port: requestedPort,
            getWorker: (scriptName) => {
              if (scriptName) {
                const rec = deployedScripts.get(scriptName)
                return rec
                  ? { scriptName: rec.scriptName, worker: rec.worker, env: scriptEnvs.get(scriptName) ?? env }
                  : undefined
              }
              return activeWorker
            },
            resolveRoute: (hostHeader, pathname) => routeTable.match(hostHeader, pathname)?.scriptName,
            listRoutes: () => routeTable.list(),
            listVersions: listScriptVersions,
            rollbackScript,
            inspectDo,
            triggerDoAlarm,
            renderMetrics,
            onHttpCompleted: (scriptName, method, status, durationMs) => {
              promMetrics.recordHttp(scriptName, method, status, durationMs)
            },
            matchStaticAsset: (scriptName, request) => {
              if (!assetsStore.getScriptBundle(scriptName)) return null
              const pathname = new URL(request.url).pathname
              if (assetsStore.shouldRunWorkerFirst(scriptName, pathname)) return null
              return assetsStore.matchAsset(scriptName, request, { allowNotFoundFallback: false })
            },
            hasTailConsumers: (scriptName) => (deployedScripts.get(scriptName)?.tailConsumers.length ?? 0) > 0,
            dispatchTailConsumers,
            wranglerCallbacks,
            apiToken: config.apiToken ?? process.env.BEAMFLARE_API_TOKEN,
            maxBodyBytes: config.maxBodyBytes,
            eventBus,
            getStatus,
            getClusterSnapshot,
            resolveShard,
            onRequest: () => {
              try {
                metrics.raw.updateCounter("total_requests", 1, 0)
              } catch {}
            }
          }),
        catch: (e) => (e instanceof Error ? e : new Error(String(e)))
      }),
      (gw) => Effect.promise(() => gw.close())
    )

    boundPort = gateway.port

    const directFetch = async (requestOrUrl: Request | string, init?: RequestInit): Promise<Response> => {
      if (!activeWorker) {
        return new Response("No Worker deployed", { status: 404 })
      }
      const req = typeof requestOrUrl === "string"
        ? new Request(requestOrUrl.startsWith("http") ? requestOrUrl : `http://${host}:${boundPort}${requestOrUrl}`, init)
        : requestOrUrl
      if ((req as any).cf === undefined) {
        attachRequestCf(req)
      }
      const ctx: ExecutionContext = {
        waitUntil(promise: Promise<unknown>) {
          promise.catch((err) => console.error("[beamflare] waitUntil error:", err))
        },
        passThroughOnException() {}
      }
      return await activeWorker.worker.fetch(req, activeWorker.env, ctx)
    }

    return {
      node: selfNode,
      host: gateway.host,
      port: gateway.port,
      url: `http://${gateway.host}:${gateway.port}`,
      storageEngine,
      quepaxa: quepaxaCtx?.engine,
      env,
      fetch: directFetch,
      ownerFor: (bindingName: string, nameOrId: string) => {
        const hex = /^[0-9a-f]{64}$/i.test(nameOrId)
          ? nameOrId.toLowerCase()
          : BeamflareDurableObjectId.fromName(bindingName, nameOrId).toString()
        return ownerFor(bindingName, hex, getLiveClusterNodes())
      },
      getStatus
    }
  })

export const layer = (config: BeamflareConfig): Layer.Layer<BeamflareService, Error> =>
  Layer.effect(BeamflareService, start(config))

/**
 * Runs a `beamflare` node indefinitely until `SIGINT`/`SIGTERM`, shutting down
 * HTTP, WebSockets, SQLite databases, and OTP supervision trees cleanly on exit.
 */
export const serve = (config: BeamflareConfig): void => {
  const program = Effect.scoped(
    Effect.gen(function*() {
      const instance = yield* start(config)
      console.log(
        `[beamflare] listening on ${instance.url} (node=${instance.node}, storage=${instance.storageEngine}, bindings=${(config.durableObjects ?? []).map((b) => b.name).join(",") || "ready for wrangler deploy"})`
      )
      yield* Effect.never
    })
  )
  BeamRuntime.runMain(program)
}
