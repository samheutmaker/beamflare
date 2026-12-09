import { Effect } from "effect"
import { Cluster, GenServer } from "@tsbeam/effect"
import { NODE_ROUTER_NAME, type NodeInfo, type NodeRouterCall } from "../cluster/NodeRouter"
import { ownerFor } from "../cluster/ShardRing"
import type {
  DurableObjectId,
  DurableObjectNamespace,
  DurableObjectStub,
  SerializedResponse
} from "../types"
import { deserializeResponse, serializeRequest } from "./DurableObjectActor"
import { BeamflareDurableObjectId } from "./DurableObjectId"

export interface LocalDispatcher {
  readonly getSelfNode: () => string
  readonly getLiveNodes: () => ReadonlyArray<string>
  readonly fetchLocal: (
    bindingName: string,
    id: DurableObjectId,
    request: Request
  ) => Promise<Response>
  readonly rpcLocal: (
    bindingName: string,
    id: DurableObjectId,
    method: string,
    args: ReadonlyArray<unknown>
  ) => Promise<unknown>
  readonly getPeerEndpoint: (nodeName: string) => Promise<NodeInfo>
  readonly recordRemoteHop: (info: {
    readonly toNode: string
    readonly bindingName: string
    readonly objectId: string
    readonly kind: "fetch" | "rpc" | "ws"
  }) => void
}

const toRequest = (requestOrUrl: Request | URL | string, init?: RequestInit): Request => {
  if (requestOrUrl instanceof Request) {
    return init ? new Request(requestOrUrl, init) : requestOrUrl
  }
  const url = requestOrUrl instanceof URL ? requestOrUrl.toString() : requestOrUrl
  // Cloudflare Workers allows `stub.fetch(newUrl, existingRequest)` (used in workers-chat-demo!)
  if (init instanceof Request) {
    const headers = new Headers(init.headers)
    return new Request(url, {
      method: init.method,
      headers,
      body: init.method !== "GET" && init.method !== "HEAD" ? init.body : undefined
    })
  }
  return new Request(url, init)
}

export const createNamespace = (
  bindingName: string,
  dispatcher: LocalDispatcher
): DurableObjectNamespace => {
  const makeStub = (id: DurableObjectId): DurableObjectStub => {
    const idHex = id.toString()

    const fetchFn = async (
      requestOrUrl: Request | URL | string,
      init?: RequestInit
    ): Promise<Response> => {
      const req = toRequest(requestOrUrl, init)
      const selfNode = dispatcher.getSelfNode()
      const liveNodes = dispatcher.getLiveNodes()
      const ownerNode = ownerFor(bindingName, idHex, liveNodes)

      // Local fast path: object lives on this BEAM node
      if (ownerNode === selfNode) {
        return await dispatcher.fetchLocal(bindingName, id, req)
      }

      // Remote WebSocket upgrade: return a transparent proxy marker to the HTTP/WS Gateway
      // so the client TCP socket pipes directly to the owning node's live DO actor!
      if ((req.headers.get("upgrade") || "").toLowerCase() === "websocket") {
        dispatcher.recordRemoteHop({ toNode: ownerNode, bindingName, objectId: idHex, kind: "ws" })
        const peer = await dispatcher.getPeerEndpoint(ownerNode)
        const proxyRes = new Response(null, { status: 200 })
        Object.defineProperty(proxyRes, "status", { value: 101 })
        Object.defineProperty(proxyRes, "__beamflareProxy", {
          value: {
            host: peer.httpHost,
            port: peer.httpPort,
            ownerNode
          }
        })
        return proxyRes
      }

      dispatcher.recordRemoteHop({ toNode: ownerNode, bindingName, objectId: idHex, kind: "fetch" })

      // Remote HTTP fetch over Distributed Erlang (`disterl`) via NodeRouter GenServer!
      const serializedReq = await serializeRequest(req)
      const msg: NodeRouterCall = {
        _tag: "Fetch",
        bindingName,
        objectIdHex: idHex,
        objectName: id.name,
        req: serializedReq
      }
      const serializedRes = await Effect.runPromise(
        GenServer.call<SerializedResponse, NodeRouterCall, Error>(
          { name: NODE_ROUTER_NAME, node: ownerNode },
          msg,
          { timeout: "15 seconds" }
        )
      )
      return deserializeResponse(serializedRes)
    }

    const base = {
      id,
      name: id.name,
      fetch: fetchFn
    }

    // Proxy enables arbitrary Cloudflare Durable Object RPC: `await stub.sayHello(...)`!
    return new Proxy(base as DurableObjectStub, {
      get(target, prop, receiver) {
        if (prop in target || typeof prop === "symbol") {
          return Reflect.get(target, prop, receiver)
        }
        if (prop === "then" || prop === "catch" || prop === "finally") {
          return undefined
        }
        const method = String(prop)
        return async (...args: Array<unknown>) => {
          const selfNode = dispatcher.getSelfNode()
          const liveNodes = dispatcher.getLiveNodes()
          const ownerNode = ownerFor(bindingName, idHex, liveNodes)

          if (ownerNode === selfNode) {
            return await dispatcher.rpcLocal(bindingName, id, method, args)
          }

          dispatcher.recordRemoteHop({ toNode: ownerNode, bindingName, objectId: idHex, kind: "rpc" })

          const msg: NodeRouterCall = {
            _tag: "Rpc",
            bindingName,
            objectIdHex: idHex,
            objectName: id.name,
            method,
            args
          }
          const result = await Effect.runPromise(
            GenServer.call<{ readonly ok: boolean; readonly value?: unknown; readonly message?: string }, NodeRouterCall, Error>(
              { name: NODE_ROUTER_NAME, node: ownerNode },
              msg,
              { timeout: "15 seconds" }
            )
          )
          if (!result.ok) {
            throw new Error(result.message ?? `Remote RPC '${method}' failed on ${ownerNode}`)
          }
          return result.value
        }
      }
    })
  }

  return {
    newUniqueId(): DurableObjectId {
      return BeamflareDurableObjectId.newUnique()
    },
    idFromName(name: string): DurableObjectId {
      return BeamflareDurableObjectId.fromName(bindingName, name)
    },
    idFromString(hexId: string): DurableObjectId {
      return BeamflareDurableObjectId.fromString(hexId)
    },
    get(id: DurableObjectId): DurableObjectStub {
      return makeStub(id)
    },
    getByName(name: string): DurableObjectStub {
      return makeStub(BeamflareDurableObjectId.fromName(bindingName, name))
    }
  }
}

export const getLiveClusterNodes = (): ReadonlyArray<string> => {
  const self = Effect.runSync(Cluster.self)
  const peers = Effect.runSync(Cluster.nodes)
  return [self, ...peers].sort()
}
