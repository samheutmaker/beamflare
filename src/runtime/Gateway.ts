import http from "node:http"
import net from "node:net"
import { handleWranglerApiRequest, type WranglerDeployCallbacks } from "../api/WranglerApi"
import { DASHBOARD_HTML } from "../observability/DashboardHtml"
import type { BeamflareEventBus, CloudflareTraceItem } from "../observability/EventBus"
import type { ExecutionContext, WorkerHandler } from "../types"
import { attachRequestCf } from "./RequestCf"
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
  readonly hasTailConsumers?: (scriptName: string) => boolean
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
  readonly server: http.Server
  readonly host: string
  readonly port: number
  readonly close: () => Promise<void>
}

const DEFAULT_MAX_BODY_BYTES = 192 * 1024 * 1024
const VALID_HTTP_METHODS = new Set(["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"])

interface EdgeCacheEntry {
  readonly status: number
  readonly statusText: string
  readonly headersObj: Record<string, string>
  readonly body: Buffer
  readonly varyHeaders: ReadonlyArray<string>
  readonly varyValues: string
  readonly storedAt: number
  readonly freshUntil: number
  readonly staleUntil: number
  readonly workerRef: unknown
}

const EDGE_CACHE_MAX_ENTRIES = 512
const EDGE_CACHE_MAX_BODY = 4 * 1024 * 1024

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
  431: "Request Header Fields Too Large",
  500: "Internal Server Error",
  501: "Not Implemented",
  502: "Bad Gateway",
  503: "Service Unavailable"
}

const headerStr = (h: http.IncomingHttpHeaders, key: string): string => {
  const v = h[key]
  if (v === undefined) return ""
  return Array.isArray(v) ? v.join(", ") : String(v)
}

const computeVaryValues = (
  reqHeaders: http.IncomingHttpHeaders,
  varyHeaders: ReadonlyArray<string>
): string => {
  let out = ""
  for (let i = 0; i < varyHeaders.length; i++) {
    if (i > 0) out += "\0"
    out += headerStr(reqHeaders, varyHeaders[i])
  }
  return out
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

const sendJson = (res: http.ServerResponse, status: number, payload: unknown): void => {
  const body = JSON.stringify(payload)
  res.writeHead(status, { "content-type": "application/json" })
  res.end(body)
}

const sendText = (res: http.ServerResponse, status: number, text: string, contentType = "text/plain"): void => {
  res.writeHead(status, { "content-type": contentType })
  res.end(text)
}

const buildHeadersFromIncoming = (
  req: http.IncomingMessage
): Headers => {
  const reqHeaders = new Headers()
  const raw = req.rawHeaders
  if (Array.isArray(raw) && raw.length >= 2) {
    for (let i = 0; i + 1 < raw.length; i += 2) {
      reqHeaders.append(raw[i], raw[i + 1])
    }
  } else {
    const hdrs = req.headers
    for (const k in hdrs) {
      const v = hdrs[k]
      if (v === undefined) continue
      if (Array.isArray(v)) {
        for (let i = 0; i < v.length; i++) reqHeaders.append(k, v[i])
      } else {
        reqHeaders.set(k, String(v))
      }
    }
  }
  if (!reqHeaders.has("cf-connecting-ip")) {
    const addr = (req.socket as any)?.remoteAddress || "127.0.0.1"
    reqHeaders.set("cf-connecting-ip", addr)
  }
  return reqHeaders
}

const reconstructRawUpgradeRequest = (
  req: http.IncomingMessage
): Buffer => {
  const method = req.method || "GET"
  const rawPath = req.url || "/"
  let out = `${method} ${rawPath} HTTP/1.1\r\n`
  const raw = req.rawHeaders
  if (Array.isArray(raw) && raw.length >= 2) {
    for (let i = 0; i + 1 < raw.length; i += 2) {
      out += `${raw[i]}: ${raw[i + 1]}\r\n`
    }
  } else {
    const hdrs = req.headers
    for (const k in hdrs) {
      const v = hdrs[k]
      if (v === undefined) continue
      if (Array.isArray(v)) {
        for (let i = 0; i < v.length; i++) out += `${k}: ${v[i]}\r\n`
      } else {
        out += `${k}: ${v}\r\n`
      }
    }
  }
  out += "\r\n"
  return Buffer.from(out, "utf8")
}

const SHARED_CTX: ExecutionContext = {
  waitUntil(promise: Promise<unknown>) {
    promise.catch((err) => console.error("[beamflare] worker waitUntil error:", err))
  },
  passThroughOnException() {}
}

export const startGateway = (options: GatewayOptions): Promise<GatewayHandle> =>
  new Promise((resolve, reject) => {
    const maxBodyBytes = options.maxBodyBytes ?? DEFAULT_MAX_BODY_BYTES
    const edgeCache = new Map<string, EdgeCacheEntry>()

    const putEdgeCache = (key: string, entry: EdgeCacheEntry) => {
      if (entry.body.length > EDGE_CACHE_MAX_BODY) return
      if (edgeCache.size >= EDGE_CACHE_MAX_ENTRIES) {
        const oldest = edgeCache.keys().next().value
        if (oldest !== undefined) edgeCache.delete(oldest)
      }
      edgeCache.set(key, entry)
    }

    const resolveTargetScript = (
      hostHeader: string,
      rawPath: string
    ): { readonly targetScript: string | undefined; readonly effectivePath: string } => {
      if (rawPath.startsWith("/__worker/")) {
        const rest = rawPath.slice(10)
        const slashIdx = rest.indexOf("/")
        const qIdx = rest.indexOf("?")
        const cut =
          slashIdx >= 0 && qIdx >= 0
            ? Math.min(slashIdx, qIdx)
            : slashIdx >= 0
            ? slashIdx
            : qIdx
        const rawScript = cut >= 0 ? rest.slice(0, cut) : rest
        const tail = cut >= 0 ? rest.slice(cut) : "/"
        return {
          targetScript: decodeURIComponent(rawScript),
          effectivePath: tail.startsWith("/") ? tail : `/${tail}`
        }
      }
      return {
        targetScript: options.resolveRoute ? options.resolveRoute(hostHeader, rawPath) : undefined,
        effectivePath: rawPath
      }
    }

    const sendInternalError = (res: http.ServerResponse, err: any): void => {
      if (!(res as any).writableEnded && !(res as any).destroyed) {
        try {
          res.writeHead(500, { "content-type": "text/plain", connection: "close" })
          res.end(err?.stack || err?.message || String(err))
        } catch {}
      }
    }

    const handleHttpRequest = (
      req: http.IncomingMessage,
      res: http.ServerResponse,
      body: Buffer | null
    ): void => {
      try {
        const method = (req.method || "GET").toUpperCase()
        const rawPath = req.url || "/"
        const reqHdrs = req.headers
        const hostHeader = headerStr(reqHdrs, "host") || `${options.host}:${options.port}`
        const qIdx = rawPath.indexOf("?")
        const urlPathname = qIdx >= 0 ? rawPath.slice(0, qIdx) : rawPath

        // Built-in Beamflare control-plane endpoints (fast prefix check skips all regexes on normal traffic!)
        if (urlPathname === "/favicon.ico" && method === "GET") {
          res.writeHead(204, { "content-type": "image/x-icon" })
          res.end()
          return
        }

        if (urlPathname === "/metrics" && method === "GET") {
          const text = options.renderMetrics ? options.renderMetrics() : ""
          sendText(res, 200, text, "text/plain; version=0.0.4; charset=utf-8")
          return
        }

        if (urlPathname.startsWith("/__beamflare/")) {
          if (method === "GET" && urlPathname === "/__beamflare/status") {
            sendJson(res, 200, options.getStatus())
            return
          }
          if (method === "GET" && urlPathname === "/__beamflare/routes") {
            sendJson(res, 200, { routes: options.listRoutes ? options.listRoutes() : [] })
            return
          }
          if (method === "GET" && urlPathname === "/__beamflare/metrics") {
            const text = options.renderMetrics ? options.renderMetrics() : ""
            sendText(res, 200, text, "text/plain; version=0.0.4; charset=utf-8")
            return
          }
          if (method === "GET" && urlPathname === "/__beamflare/dashboard") {
            sendText(res, 200, DASHBOARD_HTML, "text/html; charset=utf-8")
            return
          }
          if (method === "GET" && urlPathname === "/__beamflare/cluster") {
            options.getClusterSnapshot().then(
              (snap) => sendJson(res, 200, snap),
              (e) => sendInternalError(res, e)
            )
            return
          }
          if (method === "GET" && urlPathname === "/__beamflare/shard") {
            const u = new URL(`http://${hostHeader}${rawPath}`)
            const binding = u.searchParams.get("binding") || ""
            const name = u.searchParams.get("name") || ""
            sendJson(res, 200, options.resolveShard(binding, name))
            return
          }

          const versionsRouteMatch = urlPathname.match(/^\/__beamflare\/versions\/([^/]+)$/)
          if (method === "GET" && versionsRouteMatch) {
            const scriptName = decodeURIComponent(versionsRouteMatch[1])
            const versions = options.listVersions ? options.listVersions(scriptName) : []
            sendJson(res, 200, { scriptName, versions })
            return
          }

          const rollbackRouteMatch = urlPathname.match(/^\/__beamflare\/rollback\/([^/]+)$/)
          if (method === "POST" && rollbackRouteMatch) {
            if (options.apiToken) {
              if (headerStr(reqHdrs, "authorization") !== `Bearer ${options.apiToken}`) {
                sendJson(res, 401, { error: "Unauthorized" })
                return
              }
            }
            const scriptName = decodeURIComponent(rollbackRouteMatch[1])
            const payload = body && body.length > 0 ? JSON.parse(body.toString("utf8")) : {}
            if (!options.rollbackScript) {
              sendJson(res, 501, { error: "Rollback unsupported" })
              return
            }
            options
              .rollbackScript(scriptName, payload.version !== undefined ? Number(payload.version) : undefined)
              .then(
                (result) => sendJson(res, 200, result),
                (e: any) => sendJson(res, 400, { error: e?.message || String(e) })
              )
            return
          }

          const inspectAlarmMatch = urlPathname.match(/^\/__beamflare\/inspect\/([^/]+)\/([^/]+)\/trigger-alarm$/)
          if (method === "POST" && inspectAlarmMatch) {
            if (options.apiToken && headerStr(reqHdrs, "authorization") !== `Bearer ${options.apiToken}`) {
              sendJson(res, 401, { error: "Unauthorized" })
              return
            }
            if (!options.triggerDoAlarm) {
              sendJson(res, 501, { error: "Trigger alarm unsupported" })
              return
            }
            options
              .triggerDoAlarm(decodeURIComponent(inspectAlarmMatch[1]), decodeURIComponent(inspectAlarmMatch[2]))
              .then(
                (out) => sendJson(res, 200, out),
                (e: any) => sendJson(res, 400, { error: e?.message || String(e) })
              )
            return
          }

          const inspectDoMatch = urlPathname.match(/^\/__beamflare\/inspect\/([^/]+)\/([^/]+)$/)
          if (method === "GET" && inspectDoMatch) {
            if (options.apiToken && headerStr(reqHdrs, "authorization") !== `Bearer ${options.apiToken}`) {
              sendJson(res, 401, { error: "Unauthorized" })
              return
            }
            if (!options.inspectDo) {
              sendJson(res, 501, { error: "Inspector unsupported" })
              return
            }
            options
              .inspectDo(decodeURIComponent(inspectDoMatch[1]), decodeURIComponent(inspectDoMatch[2]))
              .then(
                (out) => sendJson(res, 200, out),
                (e: any) => sendJson(res, 400, { error: e?.message || String(e) })
              )
            return
          }
        }

        // Built-in Cloudflare Workers v4 API (`CLOUDFLARE_API_BASE_URL=http://host:port/client/v4 wrangler deploy|tail`)
        if (
          options.wranglerCallbacks &&
          (urlPathname.startsWith("/client/v4/") || urlPathname.startsWith("/accounts/"))
        ) {
          if (options.apiToken) {
            const auth = headerStr(reqHdrs, "authorization")
            const expected = `Bearer ${options.apiToken}`
            const bearerVal = auth.replace(/^Bearer\s+/i, "").trim()
            const isAssetsUploadJwt =
              urlPathname.endsWith("/workers/assets/upload") &&
              options.wranglerCallbacks.assetsStore?.isValidUploadJwt(bearerVal)
            if (auth !== expected && !isAssetsUploadJwt) {
              sendJson(res, 401, {
                success: false,
                errors: [{ code: 10000, message: "Authentication error" }],
                messages: [],
                result: null
              })
              return
            }
          }
          const rawQuery = qIdx >= 0 ? rawPath.slice(qIdx + 1) : ""
          void (async () => {
            try {
              const apiRes = await handleWranglerApiRequest(
                method,
                urlPathname,
                headerStr(reqHdrs, "content-type"),
                body,
                options.wranglerCallbacks!,
                rawQuery,
                headerStr(reqHdrs, "authorization")
              )
              if (apiRes !== null) {
                const apiBody = Buffer.from(await apiRes.arrayBuffer())
                res.writeHead(apiRes.status || 200, { "content-type": "application/json" })
                res.end(apiBody)
                return
              }
              dispatchToWorker(req, res, body, method, rawPath, reqHdrs, hostHeader)
            } catch (e) {
              sendInternalError(res, e)
            }
          })()
          return
        }

        dispatchToWorker(req, res, body, method, rawPath, reqHdrs, hostHeader)
      } catch (err) {
        sendInternalError(res, err)
      }
    }

    const dispatchToWorker = (
      req: http.IncomingMessage,
      res: http.ServerResponse,
      body: Buffer | null,
      method: string,
      rawPath: string,
      reqHdrs: http.IncomingHttpHeaders,
      hostHeader: string
    ): void => {
      options.onRequest()

      const { targetScript, effectivePath } = resolveTargetScript(hostHeader, rawPath)
      const active = options.getWorker(targetScript)
      if (!active) {
        sendText(
          res,
          404,
          "No Worker deployed yet. Deploy with: CLOUDFLARE_API_BASE_URL=http://" +
            hostHeader +
            "/client/v4 CLOUDFLARE_ACCOUNT_ID=beamflare CLOUDFLARE_API_TOKEN=beamflare npx wrangler deploy\n"
        )
        return
      }

      // Ultra-fast RFC 9111 Edge HTTP Cache HIT path (100% SYNC inside Wave 19 arena — ZERO Request/Response/Promise!)
      const isGetOrHead = method === "GET" || method === "HEAD"
      const ccReq = reqHdrs["cache-control"]
      const isCacheEligibleReq =
        isGetOrHead &&
        reqHdrs["authorization"] === undefined &&
        reqHdrs["cookie"] === undefined &&
        (ccReq === undefined ||
          (!String(ccReq).toLowerCase().includes("no-cache") && !String(ccReq).toLowerCase().includes("no-store")))
      const edgeCacheKey = isCacheEligibleReq
        ? `${active.scriptName || "default"}|${hostHeader.toLowerCase()}|${effectivePath}`
        : ""

      if (isCacheEligibleReq && edgeCache.size > 0) {
        const hit = edgeCache.get(edgeCacheKey)
        if (hit && hit.workerRef === active.worker) {
          const now = Date.now()
          const varyMatches =
            hit.varyHeaders.length === 0 ||
            computeVaryValues(reqHdrs, hit.varyHeaders) === hit.varyValues
          if (varyMatches && now < hit.freshUntil) {
            const ageSec = Math.max(0, Math.floor((now - hit.storedAt) / 1000))
            const outHdrs: Record<string, string> = {
              ...hit.headersObj,
              "cf-cache-status": "HIT",
              age: String(ageSec)
            }
            res.writeHead(hit.status, hit.statusText, outHdrs)
            if (method === "HEAD" || hit.body.length === 0) {
              res.end()
            } else {
              res.end(hit.body)
            }
            return
          }
        }
      }

      const effectiveUrl = `http://${hostHeader}${effectivePath}`
      if (reqHdrs["cf-connecting-ip"] === undefined) {
        reqHdrs["cf-connecting-ip"] = (req.socket as any)?.remoteAddress || "127.0.0.1"
      }

      const request = new Request(effectiveUrl, {
        method,
        headers: reqHdrs as any,
        body: body && !isGetOrHead ? new Uint8Array(body) : undefined
      })
      attachRequestCf(request, { httpVersion: req.httpVersion })

      // Lazy `request.signal` (`enable_request_signal`): zero AbortController overhead unless accessed!
      let abortController: AbortController | null = null
      let activeStreamReader: ReadableStreamDefaultReader<any> | null = null
      let clientDisconnected = false

      const onClientDisconnect = () => {
        if (clientDisconnected) return
        clientDisconnected = true
        if (abortController && !abortController.signal.aborted) {
          try {
            abortController.abort(new Error("Client disconnected"))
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

      Object.defineProperty(request, "signal", {
        configurable: true,
        enumerable: true,
        get() {
          if (!abortController) {
            abortController = new AbortController()
            if (clientDisconnected || (req as any).aborted || (res as any).destroyed) {
              abortController.abort(new Error("Client disconnected"))
            } else {
              req.on("aborted", onClientDisconnect)
              res.on("close", () => {
                if (!(res as any).writableEnded) onClientDisconnect()
              })
            }
          }
          return abortController.signal
        }
      })

      const reqStart = Date.now()
      const finishResponse = (response: Response, allowEdgeCache = true): void => {
        try {
          const durationMs = Math.max(0, Date.now() - reqStart)
          options.onHttpCompleted?.(active.scriptName, method, response.status || 200, durationMs)

          // Zero-allocation telemetry guard: only build trace when a dashboard/tail client or tail_consumer is active!
          const needEventBus = options.eventBus?.hasActiveWatchers() === true
          const needTail =
            options.dispatchTailConsumers !== undefined &&
            (options.hasTailConsumers ? options.hasTailConsumers(active.scriptName) : true)
          if (needEventBus || needTail) {
            const headerObj: Record<string, string> = {}
            for (const k in reqHdrs) {
              headerObj[k] = headerStr(reqHdrs, k)
            }
            const trace: CloudflareTraceItem = {
              outcome: response.status >= 500 ? "exception" : "ok",
              scriptName: active.scriptName,
              exceptions: [],
              logs: [
                {
                  message: [`${method} ${effectivePath} -> ${response.status} (${durationMs}ms)`],
                  level: "log",
                  timestamp: Date.now()
                }
              ],
              eventTimestamp: reqStart,
              event: {
                request: {
                  url: effectiveUrl,
                  method,
                  headers: headerObj
                },
                response: { status: response.status || 200 }
              }
            }
            if (needEventBus && options.eventBus) {
              options.eventBus.emit(
                "http_request",
                `${method} ${effectivePath} -> ${response.status || 200} (${durationMs}ms)`,
                {
                  method,
                  path: effectivePath,
                  status: response.status || 200,
                  durationMs,
                  scriptName: active.scriptName
                },
                trace
              )
            }
            if (needTail && options.dispatchTailConsumers) {
              options.dispatchTailConsumers(active.scriptName, trace)
            }
          }

          // Case 1: Streaming HTTP / SSE Response (`new Response(readableStream)` -> Transfer-Encoding: chunked)
          const streamBody = (response as any).__beamflareStream ?? null
          if (streamBody) {
            req.on("aborted", onClientDisconnect)
            res.on("close", () => {
              if (!(res as any).writableEnded) onClientDisconnect()
            })

            const status = response.status || 200
            const statusText = response.statusText || STATUS_TEXTS[status] || "OK"
            const outHeaders: Record<string, string | Array<string>> = {}
            const cacheHeadersObj: Record<string, string> = {}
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
              outHeaders[k] = v
              cacheHeadersObj[lower] = v
            })
            const streamSetCookies: ReadonlyArray<string> =
              typeof (response.headers as any).getSetCookie === "function"
                ? (response.headers as any).getSetCookie()
                : response.headers.get("set-cookie")
                ? [response.headers.get("set-cookie")!]
                : []
            if (streamSetCookies.length > 0) {
              outHeaders["set-cookie"] = [...streamSetCookies]
            }
            const cachePolicy =
              isCacheEligibleReq && allowEdgeCache && status === 200 && streamSetCookies.length === 0
                ? parsePublicCachePolicy(response.headers.get("cache-control"))
                : null
            if (cachePolicy) {
              outHeaders["cf-cache-status"] = "MISS"
            }

            res.writeHead(status, statusText, outHeaders)
            if (
              typeof (res as any).flushHeaders === "function" &&
              String(response.headers.get("content-type") || "").toLowerCase().includes("text/event-stream")
            ) {
              ;(res as any).flushHeaders()
            }

            const reader = streamBody.getReader()
            activeStreamReader = reader
            const capturedChunks: Array<Buffer> | null = cachePolicy ? [] : null
            let capturedBytes = 0
            void (async () => {
              try {
                while (!clientDisconnected && !(res as any).destroyed) {
                  const { done, value } = await reader.read()
                  if (done || clientDisconnected || (res as any).destroyed) break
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
                      res.write(chunkBuf)
                    }
                  }
                }
                if (!clientDisconnected && !(res as any).destroyed) {
                  res.end()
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
                        headersObj: cacheHeadersObj,
                        body: Buffer.concat(capturedChunks),
                        varyHeaders,
                        varyValues: computeVaryValues(reqHdrs, varyHeaders),
                        storedAt: now,
                        freshUntil: now + cachePolicy.maxAgeMs,
                        staleUntil: now + cachePolicy.maxAgeMs + cachePolicy.swrMs,
                        workerRef: active.worker
                      })
                    }
                  }
                }
              } catch (e) {
                sendInternalError(res, e)
              } finally {
                activeStreamReader = null
                try {
                  reader.releaseLock?.()
                } catch {}
              }
            })()
            return
          }

          // Case 2: Standard HTTP Response (zero-copy Erlang -> C-NIF `http.sendWebResponse` fast path!)
          const status = response.status || 200
          const stdCachePolicy =
            isCacheEligibleReq && allowEdgeCache && status === 200
              ? parsePublicCachePolicy(response.headers.get("cache-control"))
              : null

          if (!stdCachePolicy && typeof (http as any).sendWebResponse === "function") {
            if (!(res as any).destroyed && (http as any).sendWebResponse(res, response) === true) {
              return
            }
          }

          response.arrayBuffer().then((ab) => {
            const resBody = ab.byteLength > 0 ? Buffer.from(ab) : null
            const statusText = response.statusText || STATUS_TEXTS[status] || "OK"
            const outHeaders: Record<string, string | Array<string>> = {}
            const cacheHeadersObj: Record<string, string> | null = isCacheEligibleReq ? {} : null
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
              outHeaders[k] = v
              if (cacheHeadersObj && lower !== "content-length") {
                cacheHeadersObj[lower] = v
              }
            })
            const stdSetCookies: ReadonlyArray<string> =
              typeof (response.headers as any).getSetCookie === "function"
                ? (response.headers as any).getSetCookie()
                : response.headers.get("set-cookie")
                ? [response.headers.get("set-cookie")!]
                : []
            if (stdSetCookies.length > 0) {
              outHeaders["set-cookie"] = [...stdSetCookies]
            }
            if (stdCachePolicy && stdSetCookies.length === 0 && cacheHeadersObj) {
              outHeaders["cf-cache-status"] = "MISS"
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
                  headersObj: cacheHeadersObj,
                  body: resBody ?? Buffer.alloc(0),
                  varyHeaders,
                  varyValues: computeVaryValues(reqHdrs, varyHeaders),
                  storedAt: now,
                  freshUntil: now + stdCachePolicy.maxAgeMs,
                  staleUntil: now + stdCachePolicy.maxAgeMs + stdCachePolicy.swrMs,
                  workerRef: active.worker
                })
              }
            }

            if (!(res as any).destroyed) {
              res.writeHead(status, statusText, outHeaders)
              if (resBody && resBody.length > 0) {
                res.end(resBody)
              } else {
                res.end()
              }
            }
          }, (err) => sendInternalError(res, err))
        } catch (err) {
          sendInternalError(res, err)
        }
      }

      const staticHit = options.matchStaticAsset?.(active.scriptName, request) ?? null
      if (staticHit) {
        finishResponse(staticHit, false)
        return
      }

      const fetchResult = active.worker.fetch(request, active.env, SHARED_CTX)
      if (fetchResult && typeof (fetchResult as any).then === "function") {
        ;(fetchResult as Promise<Response>).then(finishResponse, (err) => sendInternalError(res, err))
      } else {
        finishResponse(fetchResult as Response)
      }
    }

    const server = http.createServer((req: http.IncomingMessage, res: http.ServerResponse) => {
      const method = (req.method || "GET").toUpperCase()
      if (!VALID_HTTP_METHODS.has(method) || !(req.url || "").startsWith("/")) {
        res.writeHead(400, { "content-type": "text/plain", connection: "close" })
        res.end("Bad Request")
        return
      }
      const clHeader = req.headers["content-length"]
      const clNum = clHeader !== undefined ? parseInt(String(clHeader), 10) : 0
      if (Number.isFinite(clNum) && clNum > maxBodyBytes) {
        res.writeHead(413, { "content-type": "text/plain", connection: "close" })
        res.end("Payload Too Large")
        return
      }

      const hasBody =
        method !== "GET" &&
        method !== "HEAD" &&
        (clNum > 0 || req.headers["transfer-encoding"] !== undefined)

      if (!hasBody) {
        handleHttpRequest(req, res, null)
        return
      }

      const chunks: Array<Buffer> = []
      let totalBytes = 0
      let tooLarge = false
      req.on("data", (chunk: Buffer) => {
        if (tooLarge) return
        totalBytes += chunk.length
        if (totalBytes > maxBodyBytes) {
          tooLarge = true
          res.writeHead(413, { "content-type": "text/plain", connection: "close" })
          res.end("Payload Too Large")
          return
        }
        chunks.push(chunk)
      })
      req.on("end", () => {
        if (tooLarge) return
        const body = chunks.length === 1 ? chunks[0] : chunks.length > 1 ? Buffer.concat(chunks) : null
        handleHttpRequest(req, res, body)
      })
    })

    // Native WebSocket upgrade handler (`/__beamflare/events`, `/__beamflare/tail/:id`, and Worker/DO WebSockets)
    server.on("upgrade", (req: http.IncomingMessage, socket: net.Socket, head: Buffer) => {
      const rawPath = req.url || "/"
      const qIdx = rawPath.indexOf("?")
      const urlPathname = qIdx >= 0 ? rawPath.slice(0, qIdx) : rawPath
      const reqHdrs = req.headers
      const hostHeader = headerStr(reqHdrs, "host") || `${options.host}:${options.port}`

      // 1. Live Dashboard WebSocket stream (`WS /__beamflare/events`)
      if (urlPathname === "/__beamflare/events") {
        const wsKey = headerStr(reqHdrs, "sec-websocket-key")
        if (!wsKey || !options.eventBus) {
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

        const sendWsJson = (obj: unknown) => {
          if (socket.destroyed) return
          try {
            socket.write(encodeFrame(OPCODE_TEXT, Buffer.from(JSON.stringify(obj), "utf8"), false))
          } catch {}
        }

        options.getClusterSnapshot().then((snapshot) => sendWsJson({ type: "snapshot", snapshot })).catch(() => {})
        const unsub = options.eventBus.subscribe((event) => sendWsJson({ type: "event", event }))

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
        if (head && head.length > 0) handleFrameBuf(Buffer.from(head))
        socket.on("data", (c: Buffer) => handleFrameBuf(Buffer.from(c)))
        socket.on("close", unsub)
        socket.on("error", unsub)
        return
      }

      // 2. Official `wrangler tail` WebSocket stream (`WS /__beamflare/tail/:tailId`, protocol `trace-v1`)
      if (urlPathname.startsWith("/__beamflare/tail/")) {
        const wsKey = headerStr(reqHdrs, "sec-websocket-key")
        if (!wsKey || !options.eventBus) {
          socket.end("HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
          return
        }
        const accept = computeAcceptKey(wsKey)
        const reqProto = headerStr(reqHdrs, "sec-websocket-protocol")
        const protoHeader = reqProto.includes("trace-v1") ? "Sec-WebSocket-Protocol: trace-v1\r\n" : ""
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
        if (head && head.length > 0) handleFrameBuf(Buffer.from(head))
        socket.on("data", (c: Buffer) => handleFrameBuf(Buffer.from(c)))
        socket.on("close", unsub)
        socket.on("error", unsub)
        return
      }

      // 3. Worker / Durable Object WebSocket upgrade (local or cross-node TCP proxy)
      void (async () => {
        try {
          options.onRequest()
          const { targetScript, effectivePath } = resolveTargetScript(hostHeader, rawPath)
          const active = options.getWorker(targetScript)
          if (!active) {
            socket.end("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
            return
          }
          const effectiveUrl = `http://${hostHeader}${effectivePath}`
          const request = new Request(effectiveUrl, {
            method: (req.method || "GET").toUpperCase(),
            headers: buildHeadersFromIncoming(req)
          })
          attachRequestCf(request, { httpVersion: req.httpVersion })
          const response = await active.worker.fetch(request, active.env, SHARED_CTX)

          const proxyTarget = (response as any).__beamflareProxy as
            | { readonly host: string; readonly port: number; readonly ownerNode: string }
            | undefined
          if (proxyTarget) {
            const rawReqPacket = reconstructRawUpgradeRequest(req)
            const upstream = net.createConnection(proxyTarget.port, proxyTarget.host, () => {
              upstream.write(rawReqPacket)
              if (head && head.length > 0) upstream.write(head)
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

          const ws = (response as any).webSocket as BeamflareWebSocket | undefined
          if (response.status === 101 && ws) {
            const wsKey = headerStr(reqHdrs, "sec-websocket-key")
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
            ws.attachTcpSocket(socket, head ? Buffer.from(head) : Buffer.alloc(0))
            return
          }

          const resBody = Buffer.from(await response.arrayBuffer())
          const st = response.status || 400
          socket.write(
            `HTTP/1.1 ${st} ${STATUS_TEXTS[st] || "Bad Request"}\r\n` +
              `Content-Length: ${resBody.length}\r\nConnection: close\r\n\r\n`
          )
          socket.end(resBody)
        } catch (err: any) {
          if (!socket.destroyed) {
            const msg = Buffer.from(err?.message || String(err), "utf8")
            socket.write(
              `HTTP/1.1 500 Internal Server Error\r\nContent-Type: text/plain\r\nContent-Length: ${msg.length}\r\nConnection: close\r\n\r\n`
            )
            socket.end(msg)
          }
        }
      })()
    })

    server.on("error", reject)
    server.listen(options.port, options.host, () => {
      const addr = server.address() as net.AddressInfo
      resolve({
        server,
        host: addr.address,
        port: addr.port,
        close: () =>
          new Promise<void>((resClose) => {
            server.close(() => resClose())
          })
      })
    })
  })
