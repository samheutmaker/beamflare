import fs from "node:fs"
import os from "node:os"
import path from "node:path"
import { Context, Effect, Layer, type Scope } from "effect"
import { BeamRuntime, Cluster, DynamicSupervisor, ETS, GenServer } from "@tsbeam/effect"
import { HotReload as RawHotReload } from "tsbeam"
import {
  OTEL_GLOBAL_SYM,
  wrapWorkerWithIsolatedOtel,
  type DeployedScriptRecord,
  type ExtraBindingSpec,
  type WranglerDeployCallbacks
} from "../api/WranglerApi"
import {
  createAnalyticsEngineBinding,
  createKVNamespaceBinding,
  createR2BucketBinding,
  createRateLimitBinding,
  createServiceBinding
} from "../bindings/CloudflareBindings"
import {
  NODE_ROUTER_NAME,
  NodeRouterDef,
  type NodeInfo,
  type NodeRouterCall,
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
import { BeamflareEventBus } from "../observability/EventBus"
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
  DurableObjectActorDef,
  type QuePaxaContext
} from "./DurableObjectActor"
import { BeamflareDurableObjectId } from "./DurableObjectId"
import { startGateway } from "./Gateway"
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
        const alive = await Effect.runPromise(GenServer.whereis(existing))
        if (alive._tag === "Some") {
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
        const spec = await Effect.runPromise(
          GenServer.childSpec(
            DurableObjectActorDef,
            {
              bindingName,
              id,
              ctor: binding.constructor,
              env,
              dataDir,
              quepaxa: quepaxaCtx,
              onSummaryRegistered: (k, getter) => actorSummaries.raw.set(k, getter),
              onSummaryRemoved: (k) => actorSummaries.raw.delete(k),
              onAlarmFired: (bName, objId) => {
                eventBus.emit("alarm_fired", `alarm() fired on ${bName}/${objId.slice(0, 10)}`, {
                  bindingName: bName,
                  objectId: objId
                })
              }
            },
            { id: actorName, name: actorName, restart: "transient" }
          )
        )
        try {
          await Effect.runPromise(DynamicSupervisor.startChild(objectSup, spec))
        } catch (err: any) {
          // Cross-process cold-start race (local Gateway vs remote NodeRouter): if already started, reuse!
          const msg = err?.message || String(err)
          if (!msg.includes("already_started")) {
            throw err
          }
          const already = await Effect.runPromise(GenServer.whereis(actorName))
          if (already._tag === "None") throw err
        }
        localActors.raw.set(key, actorName)
        await Effect.runPromise(ETS.updateCounter(metrics, "objects_spawned", 1, 0).pipe(Effect.ignore))
        eventBus.emit("do_spawn", `spawned ${bindingName}/${id.name ?? id.toString().slice(0, 12)}`, {
          bindingName,
          objectId: id.toString(),
          name: id.name
        })
        return actorName
      })()

      spawningActors.set(key, spawnPromise)
      try {
        return await spawnPromise
      } finally {
        spawningActors.delete(key)
      }
    }

    const fetchLocal = async (
      bindingName: string,
      id: DurableObjectId,
      request: Request
    ): Promise<Response> => {
      const actorName = await getOrSpawnLocalActor(bindingName, id)
      return await Effect.runPromise(
        GenServer.call<Response, DoActorCall, Error>(
          actorName,
          { _tag: "Fetch", req: request },
          { timeout: "30 seconds" }
        )
      )
    }

    const fetchLocalSerialized = async (
      bindingName: string,
      objectIdHex: string,
      objectName: string | undefined,
      req: SerializedRequest
    ): Promise<SerializedResponse> => {
      const id = new BeamflareDurableObjectId(objectIdHex, objectName)
      const actorName = await getOrSpawnLocalActor(bindingName, id)
      return await Effect.runPromise(
        GenServer.call<SerializedResponse, DoActorCall, Error>(
          actorName,
          { _tag: "FetchSerialized", req },
          { timeout: "30 seconds" }
        )
      )
    }

    const rpcLocal = async (
      bindingName: string,
      id: DurableObjectId,
      method: string,
      args: ReadonlyArray<unknown>
    ): Promise<unknown> => {
      const actorName = await getOrSpawnLocalActor(bindingName, id)
      return await Effect.runPromise(
        GenServer.call<unknown, DoActorCall, Error>(
          actorName,
          { _tag: "Rpc", method, args },
          { timeout: "30 seconds" }
        )
      )
    }

    const getPeerEndpoint = async (nodeName: string): Promise<NodeInfo> => {
      const cached = await Effect.runPromise(ETS.get(peerCache, nodeName))
      if (cached._tag === "Some") return cached.value
      const info = await Effect.runPromise(
        GenServer.call<NodeInfo, NodeRouterCall, Error>(
          { name: NODE_ROUTER_NAME, node: nodeName },
          { _tag: "GetInfo" },
          { timeout: "5 seconds" }
        )
      )
      await Effect.runPromise(ETS.set(peerCache, nodeName, info))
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

    const materializeExtraBinding = (spec: ExtraBindingSpec): unknown => {
      switch (spec.type) {
        case "ratelimit":
          return createRateLimitBinding(spec.limit ?? 300, spec.period ?? 60)
        case "analytics_engine":
          return createAnalyticsEngineBinding(spec.dataset ?? spec.name)
        case "service":
          return createServiceBinding(spec.service ?? spec.name, (svcName) => {
            const target = deployedScripts.get(svcName)
            if (!target) return undefined
            return { worker: target.worker, env: scriptEnvs.get(svcName) ?? env }
          })
        case "version_metadata":
          return { id: instanceNonce, tag: "", timestamp: new Date().toISOString() }
        case "kv_namespace":
          return createKVNamespaceBinding()
        case "r2_bucket":
          return createR2BucketBinding()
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
        const val = materializeExtraBinding(extra)
        env[extra.name] = val
        targetEnv[extra.name] = val
      }

      for (const [k, v] of Object.entries(record.vars)) {
        env[k] = v
      }
      for (const [k, v] of Object.entries(scriptSecrets.get(record.scriptName) ?? {})) {
        env[k] = v
      }

      scriptEnvs.set(record.scriptName, targetEnv)
      deployedScripts.set(record.scriptName, record)
      activeScriptName = record.scriptName
      activeWorker = { scriptName: record.scriptName, worker: record.worker, env: targetEnv }
      ;(globalThis as any).__beamflare_env = env
    }

    const handleRemoteDeploy = async (payload: RemoteDeployPayload): Promise<void> => {
      const stageBeamDir = path.join(
        os.tmpdir(),
        "beamflare-deploys",
        `peer_${payload.scriptName}_v${payload.version}_${Date.now()}`
      )
      fs.mkdirSync(stageBeamDir, { recursive: true })
      for (const f of payload.beamFiles) {
        fs.writeFileSync(path.join(stageBeamDir, f.name), Buffer.from(f.bytesBase64, "base64"))
      }
      RawHotReload.upgradeFromDir(stageBeamDir)
      const prevOtel = (globalThis as any)[OTEL_GLOBAL_SYM]
      const isolatedOtel: Record<string, unknown> = {}
      ;(globalThis as any)[OTEL_GLOBAL_SYM] = isolatedOtel
      let modExports: Record<string, any>
      try {
        modExports = await import(payload.entryModAtom)
      } finally {
        ;(globalThis as any)[OTEL_GLOBAL_SYM] = prevOtel
      }
      const durableObjects: Array<DurableObjectBindingConfig> = payload.doBindingSpecs.map((spec) => ({
        name: spec.name,
        className: spec.className,
        constructor: modExports[spec.className]
      }))
      const rawDefault = modExports.default
      const baseWorker =
        typeof rawDefault?.fetch === "function"
          ? rawDefault
          : {
              fetch: async () =>
                new Response(JSON.stringify({ ok: true, script: payload.scriptName }), {
                  status: 200,
                  headers: { "content-type": "application/json" }
                })
            }
      await activateDeployedRecord({
        scriptName: payload.scriptName,
        version: payload.version,
        etag: payload.etag,
        deploymentId: payload.deploymentId,
        mainModule: payload.mainModule,
        worker: wrapWorkerWithIsolatedOtel(baseWorker, isolatedOtel),
        durableObjects,
        extraBindings: (payload.extraBindings ?? []) as ReadonlyArray<ExtraBindingSpec>,
        vars: payload.vars,
        beamDir: stageBeamDir,
        beamFiles: payload.beamFiles,
        entryModAtom: payload.entryModAtom,
        deployedAt: Date.now()
      })
    }

    const wranglerCallbacks: WranglerDeployCallbacks = {
      onDeployed: async (record) => {
        await activateDeployedRecord(record)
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
        // Replicate compiled .beam bundle to all live peer nodes in the BEAM cluster!
        const peers = getLiveClusterNodes().filter((n) => n !== selfNode)
        if (peers.length > 0) {
          const payload: RemoteDeployPayload = {
            scriptName: record.scriptName,
            version: record.version,
            etag: record.etag,
            deploymentId: record.deploymentId,
            mainModule: record.mainModule,
            entryModAtom: record.entryModAtom,
            beamFiles: record.beamFiles,
            doBindingSpecs: record.durableObjects.map((d) => ({ name: d.name, className: d.className })),
            extraBindings: record.extraBindings,
            vars: record.vars
          }
          await Promise.allSettled(
            peers.map((peer) =>
              Effect.runPromise(
                GenServer.call(
                  { name: NODE_ROUTER_NAME, node: peer },
                  { _tag: "DeployBundle", payload } as NodeRouterCall,
                  { timeout: "15 seconds" }
                )
              )
            )
          )
        }
      },
      onSecretPut: async (scriptName, name, value) => {
        let bag = scriptSecrets.get(scriptName)
        if (!bag) {
          bag = {}
          scriptSecrets.set(scriptName, bag)
        }
        bag[name] = value
        env[name] = value
        const existingEnv = scriptEnvs.get(scriptName)
        if (existingEnv) existingEnv[name] = value
      },
      onSecretDelete: async (scriptName, name) => {
        const bag = scriptSecrets.get(scriptName)
        if (bag) delete bag[name]
        const existingEnv = scriptEnvs.get(scriptName)
        if (existingEnv) delete existingEnv[name]
      },
      listSecrets: (scriptName) => Object.keys(scriptSecrets.get(scriptName) ?? {}),
      getDeployed: (scriptName) => deployedScripts.get(scriptName),
      listDeployed: () => [...deployedScripts.values()],
      getTailWsUrl: (tailId) => `ws://${advertiseHost}:${boundPort}/__beamflare/tail/${tailId}`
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
          durableObjects: s.durableObjects.map((d) => `${d.name}:${d.className}`)
        })),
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

    // 3. Register cross-node `beamflare_node_router` GenServer (for disterl calls from peers)
    yield* GenServer.startLink(
      NodeRouterDef,
      {
        handleLocalFetchSerialized: fetchLocalSerialized,
        handleLocalRpc: (bindingName, objectIdHex, objectName, method, args) =>
          rpcLocal(bindingName, new BeamflareDurableObjectId(objectIdHex, objectName), method, args),
        handleRemoteDeploy,
        getNodeInfo: () => ({
          node: selfNode,
          httpHost: advertiseHost,
          httpPort: boundPort,
          activeObjects: localActors.raw.size
        }),
        getFullStatus: getStatus
      },
      { name: NODE_ROUTER_NAME }
    ).pipe(Effect.mapError((e) => new Error(e.message)))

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
