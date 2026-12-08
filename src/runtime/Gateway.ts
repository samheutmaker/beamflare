import net from "node:net"
import { handleWranglerApiRequest, type WranglerDeployCallbacks } from "../api/WranglerApi"
import type { ExecutionContext, WorkerHandler } from "../types"
import { computeAcceptKey } from "../ws/rfc6455"
import type { BeamflareWebSocket } from "../ws/WebSocketPair"

export interface GatewayOptions {
  readonly host: string
  readonly port: number
  readonly getWorker: (scriptName?: string) => {
    readonly worker: WorkerHandler<any>
    readonly env: Record<string, unknown>
  } | undefined
  readonly wranglerCallbacks?: WranglerDeployCallbacks
  readonly getStatus: () => Record<string, unknown>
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
  readonly headers: Record<string, string>
  readonly headerEntries: Array<readonly [string, string]>
  readonly contentLength: number
  readonly isChunked: boolean
  readonly rawHeadEnd: number
}

const parseHttpHead = (buf: Buffer): ParsedHttpHead | null => {
  const sep = buf.indexOf("\r\n\r\n")
  if (sep === -1) return null
  const headStr = buf.subarray(0, sep).toString("utf8")
  const lines = headStr.split("\r\n")
  if (lines.length === 0) return null
  const [method = "GET", rawPath = "/"] = lines[0].split(" ")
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
  return {
    method: method.toUpperCase(),
    rawPath,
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
  429: "Too Many Requests",
  500: "Internal Server Error",
  502: "Bad Gateway",
  503: "Service Unavailable"
}

export const startGateway = (options: GatewayOptions): Promise<GatewayHandle> =>
  new Promise((resolve, reject) => {
    const server = net.createServer((socket: net.Socket) => {
      let buf = Buffer.alloc(0)
      let upgraded = false
      let processing = false

      const tryHandle = async () => {
        if (upgraded || processing) return
        const parsed = parseHttpHead(buf)
        if (!parsed) return

        let body: Buffer | null = null
        let totalConsumed = parsed.rawHeadEnd

        if (parsed.isChunked) {
          const decoded = decodeChunkedBody(buf.subarray(parsed.rawHeadEnd))
          if (!decoded) return
          body = decoded.body
          totalConsumed = parsed.rawHeadEnd + decoded.consumed
        } else if (parsed.contentLength > 0) {
          if (buf.length < parsed.rawHeadEnd + parsed.contentLength) return
          body = Buffer.from(buf.subarray(parsed.rawHeadEnd, parsed.rawHeadEnd + parsed.contentLength))
          totalConsumed = parsed.rawHeadEnd + parsed.contentLength
        }

        const rawRequestPacket = Buffer.from(buf.subarray(0, totalConsumed))
        const leftover = Buffer.from(buf.subarray(totalConsumed))
        buf = leftover
        processing = true

        try {
          const hostHeader = parsed.headers["host"] || `${options.host}:${options.port}`
          const fullUrl = `http://${hostHeader}${parsed.rawPath}`

          // Built-in Beamflare cluster status endpoint
          if (parsed.method === "GET" && parsed.rawPath === "/__beamflare/status") {
            const payload = Buffer.from(JSON.stringify(options.getStatus()), "utf8")
            socket.write(
              `HTTP/1.1 200 OK\r\n` +
              `Content-Type: application/json\r\n` +
              `Content-Length: ${payload.length}\r\n` +
              `Connection: close\r\n\r\n`
            )
            socket.end(payload)
            upgraded = true
            return
          }

          // Built-in Cloudflare Workers v4 API (`CLOUDFLARE_API_BASE_URL=http://host:port/client/v4 wrangler deploy`)
          const urlPathname = parsed.rawPath.split("?")[0]
          if (
            options.wranglerCallbacks &&
            (urlPathname.startsWith("/client/v4/") || urlPathname.startsWith("/accounts/"))
          ) {
            const apiRes = await handleWranglerApiRequest(
              parsed.method,
              urlPathname,
              parsed.headers["content-type"] || "",
              body,
              options.wranglerCallbacks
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

          // Resolve target Worker: `/__worker/:scriptName/...` or default active worker
          let targetScript: string | undefined
          let effectivePath = parsed.rawPath
          const workerRouteMatch = parsed.rawPath.match(/^\/__worker\/([^/?]+)(\/.*)?$/)
          if (workerRouteMatch) {
            targetScript = decodeURIComponent(workerRouteMatch[1])
            effectivePath = workerRouteMatch[2] || "/"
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
          const reqHeaders = new Headers()
          for (const [k, v] of parsed.headerEntries) {
            reqHeaders.append(k, v)
          }
          if (!reqHeaders.has("cf-connecting-ip")) {
            reqHeaders.set("cf-connecting-ip", socket.remoteAddress || "127.0.0.1")
          }

          const request = new Request(effectiveUrl, {
            method: parsed.method,
            headers: reqHeaders,
            body: body && parsed.method !== "GET" && parsed.method !== "HEAD" ? new Uint8Array(body) : undefined
          })

          const ctx: ExecutionContext = {
            waitUntil(promise: Promise<unknown>) {
              promise.catch((err) => console.error("[beamflare] worker waitUntil error:", err))
            },
            passThroughOnException() {}
          }

          const response = await active.worker.fetch(request, active.env, ctx)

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

          // Case 3: Standard HTTP Response
          const resBody = Buffer.from(await response.arrayBuffer())
          const status = response.status || 200
          const statusText = response.statusText || STATUS_TEXTS[status] || "OK"
          let headOut = `HTTP/1.1 ${status} ${statusText}\r\n`
          let hasContentLength = false
          response.headers.forEach((v, k) => {
            const lower = k.toLowerCase()
            if (lower === "transfer-encoding" || lower === "connection") return
            if (lower === "content-length") hasContentLength = true
            headOut += `${k}: ${v}\r\n`
          })
          if (!hasContentLength) {
            headOut += `Content-Length: ${resBody.length}\r\n`
          }
          headOut += `Connection: close\r\n\r\n`
          socket.write(headOut)
          socket.end(resBody)
          upgraded = true
        } catch (err: any) {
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
        }
      }

      socket.on("data", (chunk: Buffer) => {
        if (upgraded) return
        buf = buf.length === 0 ? Buffer.from(chunk) : Buffer.concat([buf, chunk])
        void tryHandle()
      })

      socket.on("error", () => {})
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
