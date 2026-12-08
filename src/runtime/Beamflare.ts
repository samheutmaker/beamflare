import fs from "node:fs"
import os from "node:os"
import path from "node:path"
import { Context, Effect, Layer, type Scope } from "effect"
import { BeamRuntime, Cluster, DynamicSupervisor, ETS, GenServer } from "@tsbeam/effect"
import { HotReload as RawHotReload } from "tsbeam"
import type { DeployedScriptRecord, WranglerDeployCallbacks } from "../api/WranglerApi"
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

    // 1. Optional distributed Erlang Cluster topology manager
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

      yield* Cluster.startLink({ topologies: { beamflare: strategy } }).pipe(
        Effect.mapError((e) => new Error(e.message))
      )
    }

    // 2. OTP DynamicSupervisor + ETS metrics & peer cache
    const objectSup = yield* DynamicSupervisor.startLink({
      maxRestarts: 25,
      maxSeconds: 5
    }).pipe(Effect.mapError((e) => new Error(e.message)))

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

    // Map "<bindingName>:<idHex>" -> registered local GenServer name ("bf_do_<nonce>_<binding>_<hex>")
    const localActors = new Map<string, string>()
    const env: Record<string, unknown> = { ...(config.vars ?? {}) }
    const deployedScripts = new Map<string, DeployedScriptRecord>()
    let activeWorker: { readonly worker: NonNullable<BeamflareConfig["worker"]>; readonly env: Record<string, unknown> } | undefined =
      config.worker ? { worker: config.worker, env } : undefined
    let activeScriptName: string | undefined = undefined
    const selfNode = yield* Cluster.self
    let boundPort = requestedPort
    const instanceNonce = Math.random().toString(36).slice(2, 8)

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
      const onDecided = (entry: any) => {
        sm.applyEntry(entry, selfNode)
      }
      yield* GenServer.startLink(
        QuePaxaRecorderDef,
        { log: detsLog, onDecided },
        { name: QUEPAXA_RECORDER_NAME }
      ).pipe(Effect.mapError((e) => new Error(e.message)))

      const engine = new QuePaxaEngine({
        selfNode,
        log: detsLog,
        onDecided
      })
      quepaxaCtx = { engine, sm }
    }

    const getOrSpawnLocalActor = async (
      bindingName: string,
      id: DurableObjectId
    ): Promise<string> => {
      const key = `${bindingName}:${id.toString()}`
      const existing = localActors.get(key)
      if (existing !== undefined) {
        return existing
      }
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
            quepaxa: quepaxaCtx
          },
          { id: actorName, name: actorName, restart: "transient" }
        )
      )
      await Effect.runPromise(DynamicSupervisor.startChild(objectSup, spec))
      localActors.set(key, actorName)
      await Effect.runPromise(ETS.updateCounter(metrics, "objects_spawned", 1, 0).pipe(Effect.ignore))
      return actorName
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
      recordRemoteHop: () => {
        try {
          metrics.raw.updateCounter("remote_hops", 1, 0)
        } catch {}
      }
    }

    for (const b of initialBindings) {
      env[b.name] = createNamespace(b.name, dispatcher)
    }

    const activateDeployedRecord = async (record: DeployedScriptRecord): Promise<void> => {
      // Stop any running local actors whose DO binding class was upgraded so they pick up the new .beam code cleanly
      for (const b of record.durableObjects) {
        bindingsByName.set(b.name, b)
        env[b.name] = createNamespace(b.name, dispatcher)
        const prefix = `${b.name}:`
        for (const [key, actorName] of [...localActors.entries()]) {
          if (key.startsWith(prefix)) {
            localActors.delete(key)
            await Effect.runPromise(GenServer.stopServer(actorName).pipe(Effect.ignore))
          }
        }
      }
      for (const [k, v] of Object.entries(record.vars)) {
        env[k] = v
      }
      deployedScripts.set(record.scriptName, record)
      activeScriptName = record.scriptName
      activeWorker = { worker: record.worker, env }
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
      const modExports: Record<string, any> = await import(payload.entryModAtom)
      const durableObjects: Array<DurableObjectBindingConfig> = payload.doBindingSpecs.map((spec) => ({
        name: spec.name,
        className: spec.className,
        constructor: modExports[spec.className]
      }))
      await activateDeployedRecord({
        scriptName: payload.scriptName,
        version: payload.version,
        etag: payload.etag,
        deploymentId: payload.deploymentId,
        mainModule: payload.mainModule,
        worker: modExports.default,
        durableObjects,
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
      getDeployed: (scriptName) => deployedScripts.get(scriptName),
      listDeployed: () => [...deployedScripts.values()]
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
          activeObjects: localActors.size
        })
      },
      { name: NODE_ROUTER_NAME }
    ).pipe(Effect.mapError((e) => new Error(e.message)))

    const getStatus = () => {
      const liveNodes = getLiveClusterNodes()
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
        activeObjects: localActors.size,
        objectsSpawned: metrics.raw.get("objects_spawned") ?? 0,
        totalRequests: metrics.raw.get("total_requests") ?? 0,
        remoteHops: metrics.raw.get("remote_hops") ?? 0,
        bindings: [...bindingsByName.values()].map((b) => ({ name: b.name, className: b.className }))
      }
    }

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
                return rec ? { worker: rec.worker, env } : undefined
              }
              return activeWorker
            },
            wranglerCallbacks,
            getStatus,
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
