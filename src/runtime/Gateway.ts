import net from "node:net"
import { handleWranglerApiRequest, type WranglerDeployCallbacks } from "../api/WranglerApi"
import { DASHBOARD_HTML } from "../observability/DashboardHtml"
import type { BeamflareEventBus, CloudflareTraceItem } from "../observability/EventBus"
import type { ExecutionContext, WorkerHandler } from "../types"
import {
  computeAcceptKey,
  encodeCloseFrame,
  encodeFrame,
  FrameDecoder,
  OPCODE_CLOSE,
  OPCODE_PING,
  OPCODE_PONG,
  OPCODE_TEXT
} from "../ws/rfc6455"
import type { BeamflareWebSocket } from "../ws/WebSocketPair"

export interface GatewayOptions {
  readonly host: string
  readonly port: number
  readonly getWorker: (scriptName?: string) => {
    readonly scriptName: string
    readonly worker: WorkerHandler<any>
    readonly env: Record<string, unknown>
  } | undefined
  readonly resolveRoute?: (hostHeader: string, pathname: string) => string | undefined
  readonly listRoutes?: () => ReadonlyArray<unknown>
  readonly listVersions?: (scriptName: string) => ReadonlyArray<unknown>
  readonly rollbackScript?: (scriptName: string, version?: number) => Promise<Record<string, unknown>>
  readonly inspectDo?: (binding: string, nameOrHex: string) => Promise<Record<string, unknown>>
  readonly triggerDoAlarm?: (binding: string, nameOrHex: string) => Promise<Record<string, unknown>>
  readonly renderMetrics?: () => string
  readonly onHttpCompleted?: (scriptName: string, method: string, status: number, durationMs: number) => void
  readonly matchStaticAsset?: (scriptName: string, request: Request) => Response | null
  readonly dispatchTailConsumers?: (scriptName: string, trace: CloudflareTraceItem) => void
  readonly wranglerCallbacks?: WranglerDeployCallbacks
  readonly apiToken?: string
  readonly maxBodyBytes?: number
  readonly eventBus?: BeamflareEventBus
  readonly getStatus: () => Record<string, unknown>
  readonly getClusterSnapshot: () => Promise<Record<string, unknown>>
  readonly resolveShard: (binding: string, name: string) => Record<string, unknown>
  readonly onRequest: () => void
}

export interface GatewayHandle {
  readonly server: net.Server
  readonly host: string
  readonly port: number
  readonly close: () => Promise<void>
}

interface ParsedHttpHead {
  readonly method: string
  readonly rawPath: string
  readonly httpVersion: string
  readonly keepAlive: boolean
  readonly headers: Record<string, string>
  readonly headerEntries: Array<readonly [string, string]>
  readonly contentLength: number
  readonly isChunked: boolean
  readonly rawHeadEnd: number
}

const VALID_HTTP_METHODS = new Set(["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"])
const MAX_HEADER_BYTES = 64 * 1024
const DEFAULT_MAX_BODY_BYTES = 192 * 1024 * 1024

const parseHttpHead = (buf: Buffer): ParsedHttpHead | "invalid" | null => {
  const sep = buf.indexOf("\r\n\r\n")
  if (sep === -1) {
    if (buf.length > MAX_HEADER_BYTES) return "invalid"
    return null
  }
  if (sep > MAX_HEADER_BYTES) return "invalid"
  const headStr = buf.subarray(0, sep).toString("utf8")
  const lines = headStr.split("\r\n")
  if (lines.length === 0) return "invalid"
  const reqParts = lines[0].split(" ")
  if (reqParts.length < 3 || !reqParts[2].startsWith("HTTP/")) return "invalid"
  const method = reqParts[0].toUpperCase()
  const rawPath = reqParts[1]
  if (!VALID_HTTP_METHODS.has(method) || !rawPath.startsWith("/")) return "invalid"
  const headers: Record<string, string> = {}
  const headerEntries: Array<readonly [string, string]> = []
  for (let i = 1; i < lines.length; i++) {
    const colon = lines[i].indexOf(":")
    if (colon === -1) continue
    const k = lines[i].slice(0, colon).trim()
    const v = lines[i].slice(colon + 1).trim()
    headers[k.toLowerCase()] = v
    headerEntries.push([k, v])
  }
  const contentLength = headers["content-length"] ? Math.max(0, parseInt(headers["content-length"], 10) || 0) : 0
  const isChunked = (headers["transfer-encoding"] || "").toLowerCase().includes("chunked")
  const httpVersion = reqParts[2]
  const connHdr = (headers["connection"] || "").toLowerCase()
  const keepAlive =
    httpVersion === "HTTP/1.1"
      ? !connHdr.includes("close")
      : connHdr.includes("keep-alive")
  return {
    method: method.toUpperCase(),
    rawPath,
    httpVersion,
    keepAlive,
    headers,
    headerEntries,
    contentLength,
    isChunked,
    rawHeadEnd: sep + 4
  }
}

const decodeChunkedBody = (buf: Buffer): { readonly body: Buffer; readonly consumed: number } | null => {
  const chunks: Array<Buffer> = []
  let offset = 0
  while (true) {
    const lineEnd = buf.indexOf("\r\n", offset)
    if (lineEnd === -1) return null
    const sizeHex = buf.subarray(offset, lineEnd).toString("utf8").split(";")[0].trim()
    const size = parseInt(sizeHex, 16)
    if (Number.isNaN(size)) return null
    offset = lineEnd + 2
    if (size === 0) {
      if (buf.length < offset + 2) return null
      return { body: Buffer.concat(chunks), consumed: offset + 2 }
    }
    if (buf.length < offset + size + 2) return null
    chunks.push(buf.subarray(offset, offset + size))
    offset += size + 2
  }
}

const STATUS_TEXTS: Record<number, string> = {
  101: "Switching Protocols",
  200: "OK",
  201: "Created",
  204: "No Content",
  301: "Moved Permanently",
  302: "Found",
  304: "Not Modified",
  400: "Bad Request",
  401: "Unauthorized",
  403: "Forbidden",
  404: "Not Found",
  405: "Method Not Allowed",
  409: "Conflict",
  413: "Payload Too Large",
  429: "Too Many Requests",
  431: "Request Header Fields Too Large",
  500: "Internal Server Error",
  502: "Bad Gateway",
  503: "Service Unavailable"
}

const sendHttp = (
  socket: net.Socket,
  status: number,
  contentType: string,
  body: Buffer,
  extraHeaders = ""
): void => {
  if (socket.destroyed) return
  const head = Buffer.from(
    `HTTP/1.1 ${status} ${STATUS_TEXTS[status] || "OK"}\r\n` +
      `Content-Type: ${contentType}\r\n` +
      `Content-Length: ${body.length}\r\n` +
      extraHeaders +
      `Connection: close\r\n\r\n`,
    "utf8"
  )
  socket.end(body.length > 0 ? Buffer.concat([head, body]) : head)
}

interface EdgeCacheEntry {
  readonly status: number
  readonly statusText: string
  readonly headersRaw: string
  readonly body: Buffer
  readonly varyHeaders: ReadonlyArray<string>
  readonly varyValues: string
  readonly storedAt: number
  readonly freshUntil: number
  readonly staleUntil: number
  readonly workerRef: unknown
}

const parsePublicCachePolicy = (
  ccHeader: string | null
): { readonly maxAgeMs: number; readonly swrMs: number } | null => {
  if (!ccHeader) return null
  const lower = ccHeader.toLowerCase()
  if (
    lower.includes("private") ||
    lower.includes("no-store") ||
    lower.includes("no-cache")
  ) {
    return null
  }
  if (!lower.includes("public") && !lower.includes("s-maxage")) {
    return null
  }
  const sMax = lower.match(/s-maxage=(\d+)/)
  const maxAge = lower.match(/(?:^|[,\s])max-age=(\d+)/)
  const sec = Number(sMax?.[1] ?? maxAge?.[1] ?? 0)
  if (!Number.isFinite(sec) || sec <= 0) return null
  const swr = lower.match(/stale-while-revalidate=(\d+)/)
  const swrSec = Number(swr?.[1] ?? 0)
  return {
    maxAgeMs: sec * 1000,
    swrMs: Number.isFinite(swrSec) && swrSec > 0 ? swrSec * 1000 : 0
  }
}

export const startGateway = (options: GatewayOptions): Promise<GatewayHandle> =>
  new Promise((resolve, reject) => {
    const maxBodyBytes = options.maxBodyBytes ?? DEFAULT_MAX_BODY_BYTES
    const edgeCache = new Map<string, EdgeCacheEntry>()
    const EDGE_CACHE_MAX_ENTRIES = 256
    const EDGE_CACHE_MAX_BODY = 2 * 1024 * 1024

    const computeVaryValues = (reqHeaders: Record<string, string>, varyNames: ReadonlyArray<string>): string =>
      varyNames.map((n) => `${n}=${(reqHeaders[n] || "").trim().toLowerCase()}`).join("|")

    const putEdgeCache = (key: string, entry: EdgeCacheEntry): void => {
      if (entry.body.length > EDGE_CACHE_MAX_BODY) return
      if (edgeCache.size >= EDGE_CACHE_MAX_ENTRIES && !edgeCache.has(key)) {
        const oldest = edgeCache.keys().next().value
        if (oldest !== undefined) edgeCache.delete(oldest)
      }
      edgeCache.delete(key)
      edgeCache.set(key, entry)
    }

    const server = net.createServer((socket: net.Socket) => {
      let chunks: Array<Buffer> = []
      let totalBytes = 0
      let cachedHead: ParsedHttpHead | null = null
      let upgraded = false
      let processing = false

      const coalesce = (): Buffer => {
        if (chunks.length === 0) return Buffer.alloc(0)
        if (chunks.length === 1) return chunks[0]
        const joined = Buffer.concat(chunks, totalBytes)
        chunks = [joined]
        return joined
      }

      let activeAbort: AbortController | null = null
      let activeStreamReader: ReadableStreamDefaultReader<any> | null = null

      const abortInflight = () => {
        if (activeAbort && !activeAbort.signal.aborted) {
          try {
            activeAbort.abort(new Error("Client disconnected"))
          } catch {}
        }
        if (activeStreamReader) {
          const r = activeStreamReader
          activeStreamReader = null
          try {
            void r.cancel("Client disconnected").catch(() => {})
          } catch {}
        }
      }

      socket.on("close", abortInflight)
      socket.on("error", abortInflight)

      try {
        socket.setTimeout(30_000, () => {
          if (!upgraded && !processing && !socket.destroyed) socket.destroy()
        })
      } catch {}

      const tryHandle = async () => {
        if (upgraded || processing) return
        if (!cachedHead) {
          const headBuf = coalesce()
          const parsed = parseHttpHead(headBuf)
          if (parsed === "invalid") {
            const status = headBuf.length > MAX_HEADER_BYTES ? 431 : 400
            sendHttp(socket, status, "text/plain", Buffer.from(STATUS_TEXTS[status] || "Bad Request", "utf8"))
            upgraded = true
            return
          }
          if (!parsed) return
          if (parsed.contentLength > maxBodyBytes) {
            sendHttp(socket, 413, "text/plain", Buffer.from("Payload Too Large", "utf8"))
            upgraded = true
            return
          }
          cachedHead = parsed
        }

        const parsed = cachedHead
        let body: Buffer | null = null
        let totalConsumed = parsed.rawHeadEnd
        let buf: Buffer

        if (parsed.isChunked) {
          if (totalBytes - parsed.rawHeadEnd > maxBodyBytes) {
            sendHttp(socket, 413, "text/plain", Buffer.from("Payload Too Large", "utf8"))
            upgraded = true
            return
          }
          buf = coalesce()
          const decoded = decodeChunkedBody(buf.subarray(parsed.rawHeadEnd))
          if (!decoded) return
          body = decoded.body
          totalConsumed = parsed.rawHeadEnd + decoded.consumed
        } else if (parsed.contentLength > 0) {
          if (totalBytes < parsed.rawHeadEnd + parsed.contentLength) return
          buf = coalesce()
          body = Buffer.from(buf.subarray(parsed.rawHeadEnd, parsed.rawHeadEnd + parsed.contentLength))
          totalConsumed = parsed.rawHeadEnd + parsed.contentLength
        } else {
          buf = coalesce()
        }

        const isWsUpgrade = (parsed.headers["upgrade"] || "").toLowerCase() === "websocket"
        const rawRequestPacket = isWsUpgrade ? Buffer.from(buf.subarray(0, totalConsumed)) : Buffer.alloc(0)
        const leftover = totalConsumed < buf.length ? Buffer.from(buf.subarray(totalConsumed)) : Buffer.alloc(0)
        chunks = leftover.length > 0 ? [leftover] : []
        totalBytes = leftover.length
        cachedHead = null
        processing = true

        try {
          const hostHeader = parsed.headers["host"] || `${options.host}:${options.port}`
          const fullUrl = `http://${hostHeader}${parsed.rawPath}`

          // Built-in Beamflare control-plane endpoints (status, cluster, shard, dashboard, WS streams)
          const urlPathname = parsed.rawPath.split("?")[0]

          if (parsed.method === "GET" && urlPathname === "/favicon.ico") {
            sendHttp(socket, 204, "image/x-icon", Buffer.alloc(0))
            upgraded = true
            return
          }

          if (parsed.method === "GET" && urlPathname === "/__beamflare/status") {
            sendHttp(socket, 200, "application/json", Buffer.from(JSON.stringify(options.getStatus()), "utf8"))
            upgraded = true
            return
          }

          if (parsed.method === "GET" && urlPathname === "/__beamflare/routes") {
            const routes = options.listRoutes ? options.listRoutes() : []
            sendHttp(socket, 200, "application/json", Buffer.from(JSON.stringify({ routes }), "utf8"))
            upgraded = true
            return
          }

          if (parsed.method === "GET" && (urlPathname === "/metrics" || urlPathname === "/__beamflare/metrics")) {
            const text = options.renderMetrics ? options.renderMetrics() : ""
            sendHttp(socket, 200, "text/plain; version=0.0.4; charset=utf-8", Buffer.from(text, "utf8"))
            upgraded = true
            return
          }

          const versionsRouteMatch = urlPathname.match(/^\/__beamflare\/versions\/([^/]+)$/)
          if (parsed.method === "GET" && versionsRouteMatch) {
            const scriptName = decodeURIComponent(versionsRouteMatch[1])
            const versions = options.listVersions ? options.listVersions(scriptName) : []
            sendHttp(socket, 200, "application/json", Buffer.from(JSON.stringify({ scriptName, versions }), "utf8"))
            upgraded = true
            return
          }

          const rollbackRouteMatch = urlPathname.match(/^\/__beamflare\/rollback\/([^/]+)$/)
          if (parsed.method === "POST" && rollbackRouteMatch) {
            if (options.apiToken) {
              const auth = parsed.headers["authorization"] || ""
              if (auth !== `Bearer ${options.apiToken}`) {
                sendHttp(socket, 401, "application/json", Buffer.from(JSON.stringify({ error: "Unauthorized" }), "utf8"))
                upgraded = true
                return
              }
            }
            const scriptName = decodeURIComponent(rollbackRouteMatch[1])
            const payload = body && body.length > 0 ? JSON.parse(body.toString("utf8")) : {}
            if (!options.rollbackScript) {
              sendHttp(socket, 501, "application/json", Buffer.from(JSON.stringify({ error: "Rollback unsupported" }), "utf8"))
              upgraded = true
              return
            }
            try {
              const result = await options.rollbackScript(
                scriptName,
                payload.version !== undefined ? Number(payload.version) : undefined
              )
              sendHttp(socket, 200, "application/json", Buffer.from(JSON.stringify(result), "utf8"))
            } catch (e: any) {
              sendHttp(
                socket,
                400,
                "application/json",
                Buffer.from(JSON.stringify({ error: e?.message || String(e) }), "utf8")
              )
            }
            upgraded = true
            return
          }

          const inspectAlarmMatch = urlPathname.match(/^\/__beamflare\/inspect\/([^/]+)\/([^/]+)\/trigger-alarm$/)
          if (parsed.method === "POST" && inspectAlarmMatch) {
            if (options.apiToken) {
              const auth = parsed.headers["authorization"] || ""
              if (auth !== `Bearer ${options.apiToken}`) {
                sendHttp(socket, 401, "application/json", Buffer.from(JSON.stringify({ error: "Unauthorized" }), "utf8"))
                upgraded = true
                return
              }
            }
            if (!options.triggerDoAlarm) {
              sendHttp(socket, 501, "application/json", Buffer.from(JSON.stringify({ error: "Trigger alarm unsupported" }), "utf8"))
              upgraded = true
              return
            }
            const binding = decodeURIComponent(inspectAlarmMatch[1])
            const nameOrHex = decodeURIComponent(inspectAlarmMatch[2])
            try {
              const res = await options.triggerDoAlarm(binding, nameOrHex)
              sendHttp(socket, 200, "application/json", Buffer.from(JSON.stringify(res), "utf8"))
            } catch (e: any) {
              sendHttp(socket, 400, "application/json", Buffer.from(JSON.stringify({ error: e?.message || String(e) }), "utf8"))
            }
            upgraded = true
            return
          }

          const inspectDoMatch = urlPathname.match(/^\/__beamflare\/inspect\/([^/]+)\/([^/]+)$/)
          if (parsed.method === "GET" && inspectDoMatch) {
            if (options.apiToken) {
              const auth = parsed.headers["authorization"] || ""
              if (auth !== `Bearer ${options.apiToken}`) {
                sendHttp(socket, 401, "application/json", Buffer.from(JSON.stringify({ error: "Unauthorized" }), "utf8"))
                upgraded = true
                return
              }
            }
            if (!options.inspectDo) {
              sendHttp(socket, 501, "application/json", Buffer.from(JSON.stringify({ error: "Inspector unsupported" }), "utf8"))
              upgraded = true
              return
            }
            const binding = decodeURIComponent(inspectDoMatch[1])
            const nameOrHex = decodeURIComponent(inspectDoMatch[2])
            try {
              const res = await options.inspectDo(binding, nameOrHex)
              sendHttp(socket, 200, "application/json", Buffer.from(JSON.stringify(res), "utf8"))
            } catch (e: any) {
              sendHttp(socket, 400, "application/json", Buffer.from(JSON.stringify({ error: e?.message || String(e) }), "utf8"))
            }
            upgraded = true
            return
          }

          if (parsed.method === "GET" && urlPathname === "/__beamflare/dashboard") {
            sendHttp(socket, 200, "text/html; charset=utf-8", Buffer.from(DASHBOARD_HTML, "utf8"))
            upgraded = true
            return
          }

          if (parsed.method === "GET" && urlPathname === "/__beamflare/cluster") {
            const snap = await options.getClusterSnapshot()
            sendHttp(socket, 200, "application/json", Buffer.from(JSON.stringify(snap), "utf8"))
            upgraded = true
            return
          }

          if (parsed.method === "GET" && urlPathname === "/__beamflare/shard") {
            const u = new URL(fullUrl)
            const binding = u.searchParams.get("binding") || ""
            const name = u.searchParams.get("name") || ""
            const result = options.resolveShard(binding, name)
            sendHttp(socket, 200, "application/json", Buffer.from(JSON.stringify(result), "utf8"))
            upgraded = true
            return
          }

          // Live Dashboard WebSocket stream (`WS /__beamflare/events`)
          if (
            urlPathname === "/__beamflare/events" &&
            (parsed.headers["upgrade"] || "").toLowerCase() === "websocket"
          ) {
            const wsKey = parsed.headers["sec-websocket-key"]
            if (!wsKey || !options.eventBus) {
              socket.end("HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
              upgraded = true
              return
            }
            upgraded = true
            const accept = computeAcceptKey(wsKey)
            socket.write(
              `HTTP/1.1 101 Switching Protocols\r\n` +
              `Upgrade: websocket\r\n` +
              `Connection: Upgrade\r\n` +
              `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
            )

            const sendJson = (obj: unknown) => {
              if (socket.destroyed) return
              try {
                socket.write(encodeFrame(OPCODE_TEXT, Buffer.from(JSON.stringify(obj), "utf8"), false))
              } catch {}
            }

            // Send initial cluster snapshot immediately
            options.getClusterSnapshot().then((snapshot) => sendJson({ type: "snapshot", snapshot })).catch(() => {})

            const unsub = options.eventBus.subscribe((event) => {
              sendJson({ type: "event", event })
            })

            const decoder = new FrameDecoder()
            const handleFrameBuf = (chunk: Buffer) => {
              for (const f of decoder.push(chunk)) {
                if (f.opcode === OPCODE_PING && !socket.destroyed) {
                  socket.write(encodeFrame(OPCODE_PONG, f.payload, false))
                } else if (f.opcode === OPCODE_CLOSE) {
                  unsub()
                  if (!socket.destroyed) {
                    try {
                      socket.write(encodeCloseFrame(1000, "", false))
                      socket.end()
                    } catch {}
                  }
                }
              }
            }
            if (leftover.length > 0) handleFrameBuf(leftover)
            socket.on("data", (c: Buffer) => handleFrameBuf(Buffer.from(c)))
            socket.on("close", unsub)
            socket.on("error", unsub)
            return
          }

          // Official `wrangler tail` WebSocket stream (`WS /__beamflare/tail/:tailId`, protocol `trace-v1`)
          if (
            urlPathname.startsWith("/__beamflare/tail/") &&
            (parsed.headers["upgrade"] || "").toLowerCase() === "websocket"
          ) {
            const wsKey = parsed.headers["sec-websocket-key"]
            if (!wsKey || !options.eventBus) {
              socket.end("HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
              upgraded = true
              return
            }
            upgraded = true
            const accept = computeAcceptKey(wsKey)
            const reqProto = parsed.headers["sec-websocket-protocol"] || ""
            const protoHeader = reqProto.includes("trace-v1")
              ? "Sec-WebSocket-Protocol: trace-v1\r\n"
              : ""
            socket.write(
              `HTTP/1.1 101 Switching Protocols\r\n` +
              `Upgrade: websocket\r\n` +
              `Connection: Upgrade\r\n` +
              protoHeader +
              `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
            )

            const unsub = options.eventBus.subscribeTraces((trace: CloudflareTraceItem) => {
              if (socket.destroyed) return
              try {
                socket.write(encodeFrame(OPCODE_TEXT, Buffer.from(JSON.stringify(trace), "utf8"), false))
              } catch {}
            })

            const decoder = new FrameDecoder()
            const handleFrameBuf = (chunk: Buffer) => {
              for (const f of decoder.push(chunk)) {
                if (f.opcode === OPCODE_PING && !socket.destroyed) {
                  socket.write(encodeFrame(OPCODE_PONG, f.payload, false))
                } else if (f.opcode === OPCODE_CLOSE) {
                  unsub()
                  if (!socket.destroyed) {
                    try {
                      socket.write(encodeCloseFrame(1000, "", false))
                      socket.end()
                    } catch {}
                  }
                }
              }
            }
            if (leftover.length > 0) handleFrameBuf(leftover)
            socket.on("data", (c: Buffer) => handleFrameBuf(Buffer.from(c)))
            socket.on("close", unsub)
            socket.on("error", unsub)
            return
          }

          // Built-in Cloudflare Workers v4 API (`CLOUDFLARE_API_BASE_URL=http://host:port/client/v4 wrangler deploy|tail`)
          if (
            options.wranglerCallbacks &&
            (urlPathname.startsWith("/client/v4/") || urlPathname.startsWith("/accounts/"))
          ) {
            if (options.apiToken) {
              const auth = parsed.headers["authorization"] || ""
              const expected = `Bearer ${options.apiToken}`
              const bearerVal = auth.replace(/^Bearer\s+/i, "").trim()
              const isAssetsUploadJwt =
                urlPathname.endsWith("/workers/assets/upload") &&
                options.wranglerCallbacks.assetsStore?.isValidUploadJwt(bearerVal)
              if (auth !== expected && !isAssetsUploadJwt) {
                sendHttp(
                  socket,
                  401,
                  "application/json",
                  Buffer.from(
                    JSON.stringify({
                      success: false,
                      errors: [{ code: 10000, message: "Authentication error" }],
                      messages: [],
                      result: null
                    }),
                    "utf8"
                  )
                )
                upgraded = true
                return
              }
            }
            const qIdx = parsed.rawPath.indexOf("?")
            const rawQuery = qIdx >= 0 ? parsed.rawPath.slice(qIdx + 1) : ""
            const apiRes = await handleWranglerApiRequest(
              parsed.method,
              urlPathname,
              parsed.headers["content-type"] || "",
              body,
              options.wranglerCallbacks,
              rawQuery,
              parsed.headers["authorization"] || ""
            )
            if (apiRes !== null) {
              const apiBody = Buffer.from(await apiRes.arrayBuffer())
              const st = apiRes.status || 200
              socket.write(
                `HTTP/1.1 ${st} ${STATUS_TEXTS[st] || "OK"}\r\n` +
                `Content-Type: application/json\r\n` +
                `Content-Length: ${apiBody.length}\r\n` +
                `Connection: close\r\n\r\n`
              )
              socket.end(apiBody)
              upgraded = true
              return
            }
          }

          options.onRequest()

          // Resolve target Worker:
          //  1. Explicit `/__worker/:scriptName/...`
          //  2. Persisted Cloudflare `Host` + path RouteTable match
          //  3. Default active worker
          let targetScript: string | undefined
          let effectivePath = parsed.rawPath
          const workerRouteMatch = parsed.rawPath.match(/^\/__worker\/([^/?]+)(\/.*)?$/)
          if (workerRouteMatch) {
            targetScript = decodeURIComponent(workerRouteMatch[1])
            effectivePath = workerRouteMatch[2] || "/"
          } else if (options.resolveRoute) {
            targetScript = options.resolveRoute(hostHeader, parsed.rawPath)
          }
          const active = options.getWorker(targetScript)
          if (!active) {
            const msg = Buffer.from(
              "No Worker deployed yet. Deploy with: CLOUDFLARE_API_BASE_URL=http://" +
                hostHeader +
                "/client/v4 CLOUDFLARE_ACCOUNT_ID=beamflare CLOUDFLARE_API_TOKEN=beamflare npx wrangler deploy\n",
              "utf8"
            )
            socket.write(
              `HTTP/1.1 404 Not Found\r\nContent-Type: text/plain\r\nContent-Length: ${msg.length}\r\nConnection: close\r\n\r\n`
            )
            socket.end(msg)
            upgraded = true
            return
          }

          const effectiveUrl = `http://${hostHeader}${effectivePath}`
          const isCacheEligibleReq =
            (parsed.method === "GET" || parsed.method === "HEAD") &&
            !parsed.headers["authorization"] &&
            !parsed.headers["cookie"] &&
            !(parsed.headers["cache-control"] || "").toLowerCase().includes("no-cache") &&
            !(parsed.headers["cache-control"] || "").toLowerCase().includes("no-store")
          const edgeCacheKey = `${active.scriptName || "default"}|${hostHeader.toLowerCase()}|${effectivePath}`

          if (isCacheEligibleReq) {
            const hit = edgeCache.get(edgeCacheKey)
            if (hit && hit.workerRef === active.worker) {
              const now = Date.now()
              const varyMatches =
                hit.varyHeaders.length === 0 ||
                computeVaryValues(parsed.headers, hit.varyHeaders) === hit.varyValues
              if (varyMatches && now < hit.freshUntil) {
                const ageSec = Math.max(0, Math.floor((now - hit.storedAt) / 1000))
                const bodyOut = parsed.method === "HEAD" ? Buffer.alloc(0) : hit.body
                const headOut =
                  `HTTP/1.1 ${hit.status} ${hit.statusText}\r\n` +
                  hit.headersRaw +
                  `CF-Cache-Status: HIT\r\n` +
                  `Age: ${ageSec}\r\n` +
                  `Content-Length: ${hit.body.length}\r\n` +
                  (parsed.keepAlive ? `Connection: keep-alive\r\nKeep-Alive: timeout=30\r\n\r\n` : `Connection: close\r\n\r\n`)
                const wire = bodyOut.length > 0 ? Buffer.concat([Buffer.from(headOut, "utf8"), bodyOut]) : Buffer.from(headOut, "utf8")
                if (!socket.destroyed) {
                  if (parsed.keepAlive) socket.write(wire)
                  else {
                    socket.end(wire)
                    upgraded = true
                  }
                }
                return
              }
            }
          }

          const reqHeaders = new Headers()
          for (const [k, v] of parsed.headerEntries) {
            reqHeaders.append(k, v)
          }
          if (!reqHeaders.has("cf-connecting-ip")) {
            reqHeaders.set("cf-connecting-ip", socket.remoteAddress || "127.0.0.1")
          }

          // Wire `request.signal` (`enable_request_signal`) to fire immediately on client TCP disconnect
          const abortController = new AbortController()
          activeAbort = abortController
          if (socket.destroyed) {
            abortController.abort(new Error("Client disconnected"))
          }

          const request = new Request(effectiveUrl, {
            method: parsed.method,
            headers: reqHeaders,
            body: body && parsed.method !== "GET" && parsed.method !== "HEAD" ? new Uint8Array(body) : undefined,
            signal: abortController.signal
          })

          const ctx: ExecutionContext = {
            waitUntil(promise: Promise<unknown>) {
              promise.catch((err) => console.error("[beamflare] worker waitUntil error:", err))
            },
            passThroughOnException() {}
          }

          const reqStart = Date.now()
          const staticHit = options.matchStaticAsset?.(active.scriptName, request) ?? null
          const response = staticHit ?? (await active.worker.fetch(request, active.env, ctx))
          const durationMs = Math.max(0, Date.now() - reqStart)
          options.onHttpCompleted?.(active.scriptName, parsed.method, response.status || 200, durationMs)

          if (options.eventBus || options.dispatchTailConsumers) {
            const headerObj: Record<string, string> = {}
            for (const [k, v] of parsed.headerEntries) headerObj[k.toLowerCase()] = v
            const trace: CloudflareTraceItem = {
              outcome: response.status >= 500 ? "exception" : "ok",
              scriptName: active.scriptName,
              exceptions: [],
              logs: [
                {
                  message: [`${parsed.method} ${effectivePath} -> ${response.status} (${durationMs}ms)`],
                  level: "log",
                  timestamp: Date.now()
                }
              ],
              eventTimestamp: reqStart,
              event: {
                request: {
                  url: effectiveUrl,
                  method: parsed.method,
                  headers: headerObj
                },
                response: { status: response.status || 200 }
              }
            }
            if (options.eventBus) {
              options.eventBus.emit(
                "http_request",
                `${parsed.method} ${effectivePath} -> ${response.status || 200} (${durationMs}ms)`,
                {
                  method: parsed.method,
                  path: effectivePath,
                  status: response.status || 200,
                  durationMs,
                  scriptName: active.scriptName
                },
                trace
              )
            }
            if (options.dispatchTailConsumers) {
              options.dispatchTailConsumers(active.scriptName, trace)
            }
          }

          // Case 1: Cross-node WebSocket proxy (owner Durable Object lives on a remote BEAM node)
          const proxyTarget = (response as any).__beamflareProxy as
            | { readonly host: string; readonly port: number; readonly ownerNode: string }
            | undefined
          if (proxyTarget) {
            upgraded = true
            const upstream = net.createConnection(proxyTarget.port, proxyTarget.host, () => {
              upstream.write(rawRequestPacket)
              if (leftover.length > 0) upstream.write(leftover)
            })
            upstream.on("data", (chunk: Buffer) => {
              if (!socket.destroyed) socket.write(chunk)
            })
            socket.on("data", (chunk: Buffer) => {
              if (!upstream.destroyed) upstream.write(chunk)
            })
            upstream.on("close", () => {
              if (!socket.destroyed) socket.end()
            })
            socket.on("close", () => {
              if (!upstream.destroyed) upstream.end()
            })
            upstream.on("error", () => {
              if (!socket.destroyed) socket.destroy()
            })
            socket.on("error", () => {
              if (!upstream.destroyed) upstream.destroy()
            })
            return
          }

          // Case 2: Local WebSocket upgrade (`new Response(null, { status: 101, webSocket })`)
          const ws = (response as any).webSocket as BeamflareWebSocket | undefined
          if (response.status === 101 && ws) {
            upgraded = true
            const wsKey = parsed.headers["sec-websocket-key"]
            if (!wsKey) {
              socket.end("HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
              return
            }
            const accept = computeAcceptKey(wsKey)
            socket.write(
              `HTTP/1.1 101 Switching Protocols\r\n` +
              `Upgrade: websocket\r\n` +
              `Connection: Upgrade\r\n` +
              `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
            )
            ws.attachTcpSocket(socket, leftover)
            return
          }

          // Case 3: Streaming HTTP / SSE Response (`new Response(readableStream)` -> Transfer-Encoding: chunked)
          const streamBody = (response as any).__beamflareStream ?? null
          if (streamBody) {
            const status = response.status || 200
            const statusText = response.statusText || STATUS_TEXTS[status] || "OK"
            let rawCacheHeaders = ""
            let headOut = `HTTP/1.1 ${status} ${statusText}\r\n`
            response.headers.forEach((v, k) => {
              const lower = k.toLowerCase()
              if (
                lower === "transfer-encoding" ||
                lower === "content-length" ||
                lower === "connection" ||
                lower === "set-cookie"
              ) {
                return
              }
              const line = `${k}: ${v}\r\n`
              headOut += line
              rawCacheHeaders += line
            })
            const streamSetCookies: ReadonlyArray<string> =
              typeof (response.headers as any).getSetCookie === "function"
                ? (response.headers as any).getSetCookie()
                : response.headers.get("set-cookie")
                ? [response.headers.get("set-cookie")!]
                : []
            for (const sc of streamSetCookies) {
              headOut += `Set-Cookie: ${sc}\r\n`
            }
            const cachePolicy =
              isCacheEligibleReq && status === 200 && streamSetCookies.length === 0
                ? parsePublicCachePolicy(response.headers.get("cache-control"))
                : null
            if (cachePolicy) headOut += `CF-Cache-Status: MISS\r\n`
            headOut += `Transfer-Encoding: chunked\r\n`
            headOut += parsed.keepAlive
              ? `Connection: keep-alive\r\nKeep-Alive: timeout=30\r\n\r\n`
              : `Connection: close\r\n\r\n`
            if (!socket.destroyed) {
              socket.write(Buffer.from(headOut, "utf8"))
            }

            const reader = streamBody.getReader()
            activeStreamReader = reader
            const capturedChunks: Array<Buffer> | null = cachePolicy ? [] : null
            let capturedBytes = 0
            try {
              while (!socket.destroyed) {
                const { done, value } = await reader.read()
                if (done) break
                if (socket.destroyed) break
                if (value !== undefined && value !== null) {
                  const chunkBuf =
                    typeof value === "string"
                      ? Buffer.from(value, "utf8")
                      : value instanceof Uint8Array
                      ? Buffer.from(value.buffer, value.byteOffset, value.byteLength)
                      : Buffer.from(value)
                  if (chunkBuf.length > 0) {
                    if (capturedChunks && capturedBytes + chunkBuf.length <= EDGE_CACHE_MAX_BODY) {
                      capturedChunks.push(chunkBuf)
                      capturedBytes += chunkBuf.length
                    }
                    const frame = Buffer.concat([
                      Buffer.from(`${chunkBuf.length.toString(16)}\r\n`, "ascii"),
                      chunkBuf,
                      Buffer.from("\r\n", "ascii")
                    ])
                    socket.write(frame)
                  }
                }
              }
              if (!socket.destroyed) {
                if (parsed.keepAlive) {
                  socket.write(Buffer.from("0\r\n\r\n", "ascii"))
                } else {
                  socket.end(Buffer.from("0\r\n\r\n", "ascii"))
                  upgraded = true
                }
                if (cachePolicy && capturedChunks && capturedBytes > 0 && capturedBytes <= EDGE_CACHE_MAX_BODY) {
                  const varyRaw = response.headers.get("vary") || ""
                  const varyHeaders = varyRaw
                    .split(",")
                    .map((s) => s.trim().toLowerCase())
                    .filter((s) => s && s !== "*")
                  if (!varyRaw.includes("*")) {
                    const now = Date.now()
                    putEdgeCache(edgeCacheKey, {
                      status,
                      statusText,
                      headersRaw: rawCacheHeaders,
                      body: Buffer.concat(capturedChunks),
                      varyHeaders,
                      varyValues: computeVaryValues(parsed.headers, varyHeaders),
                      storedAt: now,
                      freshUntil: now + cachePolicy.maxAgeMs,
                      staleUntil: now + cachePolicy.maxAgeMs + cachePolicy.swrMs,
                      workerRef: active.worker
                    })
                  }
                }
              }
            } finally {
              activeStreamReader = null
              activeAbort = null
              try {
                reader.releaseLock?.()
              } catch {}
            }
            return
          }

          // Case 4: Standard HTTP Response (HTTP/1.1 Keep-Alive when requested, single atomic write)
          const resBody = Buffer.from(await response.arrayBuffer())
          activeAbort = null
          const status = response.status || 200
          const statusText = response.statusText || STATUS_TEXTS[status] || "OK"
          let headOut = `HTTP/1.1 ${status} ${statusText}\r\n`
          let rawCacheHeaders = ""
          let hasContentLength = false
          response.headers.forEach((v, k) => {
            const lower = k.toLowerCase()
            if (
              lower === "transfer-encoding" ||
              lower === "connection" ||
              lower === "keep-alive" ||
              lower === "set-cookie"
            ) {
              return
            }
            if (lower === "content-length") hasContentLength = true
            const line = `${k}: ${v}\r\n`
            headOut += line
            if (lower !== "content-length") rawCacheHeaders += line
          })
          const stdSetCookies: ReadonlyArray<string> =
            typeof (response.headers as any).getSetCookie === "function"
              ? (response.headers as any).getSetCookie()
              : response.headers.get("set-cookie")
              ? [response.headers.get("set-cookie")!]
              : []
          for (const sc of stdSetCookies) {
            headOut += `Set-Cookie: ${sc}\r\n`
          }
          const stdCachePolicy =
            isCacheEligibleReq && status === 200 && stdSetCookies.length === 0
              ? parsePublicCachePolicy(response.headers.get("cache-control"))
              : null
          if (stdCachePolicy) {
            headOut += `CF-Cache-Status: MISS\r\n`
            const varyRaw = response.headers.get("vary") || ""
            const varyHeaders = varyRaw
              .split(",")
              .map((s) => s.trim().toLowerCase())
              .filter((s) => s && s !== "*")
            if (!varyRaw.includes("*")) {
              const now = Date.now()
              putEdgeCache(edgeCacheKey, {
                status,
                statusText,
                headersRaw: rawCacheHeaders,
                body: resBody,
                varyHeaders,
                varyValues: computeVaryValues(parsed.headers, varyHeaders),
                storedAt: now,
                freshUntil: now + stdCachePolicy.maxAgeMs,
                staleUntil: now + stdCachePolicy.maxAgeMs + stdCachePolicy.swrMs,
                workerRef: active.worker
              })
            }
          }
          if (!hasContentLength) {
            headOut += `Content-Length: ${resBody.length}\r\n`
          }
          if (parsed.keepAlive) {
            headOut += `Connection: keep-alive\r\nKeep-Alive: timeout=30\r\n\r\n`
          } else {
            headOut += `Connection: close\r\n\r\n`
          }
          const headBuf = Buffer.from(headOut, "utf8")
          const payloadBuf = resBody.length > 0 ? Buffer.concat([headBuf, resBody]) : headBuf
          if (!socket.destroyed) {
            if (parsed.keepAlive) {
              socket.write(payloadBuf)
            } else {
              socket.end(payloadBuf)
              upgraded = true
            }
          }
        } catch (err: any) {
          activeAbort = null
          const msg = Buffer.from(err?.stack || err?.message || String(err), "utf8")
          if (!socket.destroyed) {
            socket.write(
              `HTTP/1.1 500 Internal Server Error\r\n` +
              `Content-Type: text/plain\r\n` +
              `Content-Length: ${msg.length}\r\n` +
              `Connection: close\r\n\r\n`
            )
            socket.end(msg)
          }
          upgraded = true
        } finally {
          processing = false
          if (!upgraded && !socket.destroyed && totalBytes > 0) {
            void tryHandle()
          }
        }
      }

      socket.on("data", (chunk: Buffer) => {
        if (upgraded) return
        const copy = Buffer.from(chunk)
        chunks.push(copy)
        totalBytes += copy.length
        void tryHandle()
      })
    })

    server.on("error", reject)
    server.listen(options.port, options.host, () => {
      const addr = server.address() as net.AddressInfo
      resolve({
        server,
        host: options.host,
        port: addr.port,
        close: () =>
          new Promise<void>((res) => {
            server.close(() => res())
          })
      })
    })
  })
