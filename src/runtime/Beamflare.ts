import path from "node:path"
import { Context, Effect, Layer, type Scope } from "effect"
import { BeamRuntime, Cluster, DynamicSupervisor, ETS, GenServer } from "@tsbeam/effect"
import {
  NODE_ROUTER_NAME,
  NodeRouterDef,
  type NodeInfo,
  type NodeRouterCall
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

    const bindingsByName = new Map<string, DurableObjectBindingConfig>()
    for (const b of config.durableObjects) {
      bindingsByName.set(b.name, b)
    }

    // Map "<bindingName>:<idHex>" -> registered local GenServer name ("bf_do:<bindingName>:<idHex>")
    const localActors = new Map<string, string>()
    const env: Record<string, unknown> = { ...(config.vars ?? {}) }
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

    for (const b of config.durableObjects) {
      env[b.name] = createNamespace(b.name, dispatcher)
    }

    // 3. Register cross-node `beamflare_node_router` GenServer (for disterl calls from peers)
    yield* GenServer.startLink(
      NodeRouterDef,
      {
        handleLocalFetchSerialized: fetchLocalSerialized,
        handleLocalRpc: (bindingName, objectIdHex, objectName, method, args) =>
          rpcLocal(bindingName, new BeamflareDurableObjectId(objectIdHex, objectName), method, args),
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
        activeObjects: localActors.size,
        objectsSpawned: metrics.raw.get("objects_spawned") ?? 0,
        totalRequests: metrics.raw.get("total_requests") ?? 0,
        remoteHops: metrics.raw.get("remote_hops") ?? 0,
        bindings: config.durableObjects.map((b) => ({ name: b.name, className: b.className }))
      }
    }

    // 4. Start HTTP/1.1 + RFC 6455 WebSocket Gateway (auto-closed on Scope exit)
    const gateway = yield* Effect.acquireRelease(
      Effect.tryPromise({
        try: () =>
          startGateway({
            host,
            port: requestedPort,
            worker: config.worker,
            env,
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
      const req = typeof requestOrUrl === "string"
        ? new Request(requestOrUrl.startsWith("http") ? requestOrUrl : `http://${host}:${boundPort}${requestOrUrl}`, init)
        : requestOrUrl
      const ctx: ExecutionContext = {
        waitUntil(promise: Promise<unknown>) {
          promise.catch((err) => console.error("[beamflare] waitUntil error:", err))
        },
        passThroughOnException() {}
      }
      return await config.worker.fetch(req, env, ctx)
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
        `[beamflare] listening on ${instance.url} (node=${instance.node}, bindings=${config.durableObjects.map((b) => b.name).join(",")})`
      )
      yield* Effect.never
    })
  )
  BeamRuntime.runMain(program)
}
