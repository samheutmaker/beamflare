import { Cluster as RawCluster } from "sunbeam"
import { callNodeRouterDirect, type NodeInfo, type NodeRouterCall } from "../cluster/NodeRouter"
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

    const fetchRemote = async (ownerNode: string, req: Request): Promise<Response> => {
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
      const serializedRes = callNodeRouterDirect<SerializedResponse>(ownerNode, msg, 15000)
      return deserializeResponse(serializedRes)
    }

    const fetchFn = (
      requestOrUrl: Request | URL | string,
      init?: RequestInit
    ): Promise<Response> => {
      const req = toRequest(requestOrUrl, init)
      const selfNode = dispatcher.getSelfNode()
      const liveNodes = dispatcher.getLiveNodes()
      const ownerNode = liveNodes.length <= 1 ? selfNode : ownerFor(bindingName, idHex, liveNodes)

      // Zero-async-spawn local fast path: object lives on this BEAM node
      if (ownerNode === selfNode) {
        return dispatcher.fetchLocal(bindingName, id, req)
      }
      return fetchRemote(ownerNode, req)
    }

    const rpcRemote = async (
      ownerNode: string,
      method: string,
      args: ReadonlyArray<unknown>
    ): Promise<unknown> => {
      dispatcher.recordRemoteHop({ toNode: ownerNode, bindingName, objectId: idHex, kind: "rpc" })

      const msg: NodeRouterCall = {
        _tag: "Rpc",
        bindingName,
        objectIdHex: idHex,
        objectName: id.name,
        method,
        args
      }
      const result = callNodeRouterDirect<{ readonly ok: boolean; readonly value?: unknown; readonly message?: string }>(
        ownerNode,
        msg,
        15000
      )
      if (!result.ok) {
        throw new Error(result.message ?? `Remote RPC '${method}' failed on ${ownerNode}`)
      }
      return result.value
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
        return (...args: Array<unknown>) => {
          const selfNode = dispatcher.getSelfNode()
          const liveNodes = dispatcher.getLiveNodes()
          const ownerNode = liveNodes.length <= 1 ? selfNode : ownerFor(bindingName, idHex, liveNodes)

          if (ownerNode === selfNode) {
            return dispatcher.rpcLocal(bindingName, id, method, args)
          }
          return rpcRemote(ownerNode, method, args)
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

let cachedSelfNode: string | null = null
let cachedSoloNodes: ReadonlyArray<string> | null = null

export const getLiveClusterNodes = (): ReadonlyArray<string> => {
  if (cachedSelfNode === null) {
    cachedSelfNode = RawCluster.self()
    cachedSoloNodes = [cachedSelfNode]
  }
  const peers = RawCluster.nodes()
  if (peers.length === 0) return cachedSoloNodes!
  return [cachedSelfNode, ...peers].sort()
}
