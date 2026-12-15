import net from "node:net"
import { createCachesGlobal } from "../bindings/CloudflareBindings"
import { HTMLRewriter } from "../bindings/HtmlRewriter"
import type { CFWebSocket } from "../types"
import {
  encodeCloseFrame,
  encodeFrame,
  FrameDecoder,
  OPCODE_BINARY,
  OPCODE_CLOSE,
  OPCODE_PING,
  OPCODE_PONG,
  OPCODE_TEXT
} from "./rfc6455"

const fastWsSendFrame: ((sock: any, opcode: number, payload: any) => boolean) | undefined =
  (net as any).__wsSendFrame
const fastWsParseFrames: ((pending: any, chunk: any) => [Array<[number, any]>, any]) | undefined =
  (net as any).__wsParseFrames

export class BeamflareWebSocket implements CFWebSocket {
  static readonly CONNECTING = 0
  static readonly OPEN = 1
  static readonly CLOSING = 2
  static readonly CLOSED = 3
  static readonly READY_STATE_CONNECTING = 0
  static readonly READY_STATE_OPEN = 1
  static readonly READY_STATE_CLOSING = 2
  static readonly READY_STATE_CLOSED = 3
  readonly CONNECTING = 0
  readonly OPEN = 1
  readonly CLOSING = 2
  readonly CLOSED = 3
  readyState = 1 // OPEN
  /** @internal */
  peer: BeamflareWebSocket | null = null
  /** @internal */
  accepted = false
  /** @internal */
  attachment: unknown = null
  /** @internal */
  tags: ReadonlyArray<string> = []
  /** @internal */
  private readonly listeners = new Map<string, Array<(event: any) => void>>()
  /** @internal */
  private readonly pendingMessages: Array<string | ArrayBuffer> = []
  /** @internal */
  private onHibernatedMessage?: (msg: string | ArrayBuffer) => void
  /** @internal */
  private onHibernatedClose?: (code: number, reason: string, wasClean: boolean) => void
  /** @internal */
  private socketSink?: (msg: string | Buffer, isBinary: boolean) => void
  /** @internal */
  private socketClose?: (code: number, reason: string) => void

  accept(): void {
    this.accepted = true
    this.flushPending()
  }

  /** @internal */
  bindHibernation(
    tags: ReadonlyArray<string>,
    onMessage: (msg: string | ArrayBuffer) => void,
    onClose: (code: number, reason: string, wasClean: boolean) => void
  ): void {
    this.accepted = true
    this.tags = tags
    this.onHibernatedMessage = onMessage
    this.onHibernatedClose = onClose
    this.flushPending()
  }

  /** @internal */
  attachTcpSocket(socket: net.Socket, initialBytes?: Buffer): void {
    if (typeof (socket as any).setNoDelay === "function") {
      try { (socket as any).setNoDelay(true) } catch {}
    }
    const peer = this.peer!
    const fallbackDecoder = fastWsParseFrames ? null : new FrameDecoder()
    let pendingRaw: any = ""

    // Outgoing from DO server -> peer (client end) -> TCP socket (1-call C-NIF ws_frame_encode + direct writer!)
    this.socketSink = fastWsSendFrame
      ? (msg, isBinary) => {
          if (socket.destroyed) throw new Error("WebSocket is closed")
          fastWsSendFrame(socket, isBinary ? OPCODE_BINARY : OPCODE_TEXT, msg)
        }
      : (msg, isBinary) => {
          if (socket.destroyed) throw new Error("WebSocket is closed")
          const payload = typeof msg === "string" ? Buffer.from(msg, "utf8") : msg
          socket.write(encodeFrame(isBinary ? OPCODE_BINARY : OPCODE_TEXT, payload, false))
        }
    this.socketClose = (code, reason) => {
      if (!socket.destroyed) {
        try {
          socket.write(encodeCloseFrame(code, reason, false))
          socket.end()
        } catch {}
      }
    }

    // Flush any messages queued before TCP socket attached
    while (this.pendingMessages.length > 0) {
      const m = this.pendingMessages.shift()!
      if (typeof m === "string") this.socketSink(m, false)
      else this.socketSink(Buffer.from(m), true)
    }

    const handleFrame = (opcode: number, payload: any) => {
      if (opcode === OPCODE_TEXT) {
        peer.deliverMessage(typeof payload === "string" ? payload : payload.toString("utf8"))
      } else if (opcode === OPCODE_BINARY) {
        const buf: Buffer = payload
        const ab = buf.buffer.slice(buf.byteOffset, buf.byteOffset + buf.byteLength) as ArrayBuffer
        peer.deliverMessage(ab)
      } else if (opcode === OPCODE_PING) {
        if (!socket.destroyed) {
          if (fastWsSendFrame) fastWsSendFrame(socket, OPCODE_PONG, payload)
          else socket.write(encodeFrame(OPCODE_PONG, payload, false))
        }
      } else if (opcode === OPCODE_CLOSE) {
        const buf: Buffer = payload
        const code = buf.length >= 2 ? buf.readUInt16BE(0) : 1000
        const reason = buf.length > 2 ? buf.subarray(2).toString("utf8") : ""
        this.readyState = 3
        peer.deliverClose(code, reason, true)
        if (!socket.destroyed) {
          try {
            socket.write(encodeCloseFrame(code, reason, false))
            socket.end()
          } catch {}
        }
      }
    }

    const processChunk = (chunk: Buffer) => {
      try {
        if (fastWsParseFrames) {
          const parsed = fastWsParseFrames(pendingRaw, chunk)
          const frames = parsed[0]
          pendingRaw = parsed[1]
          for (let i = 0; i < frames.length; i++) {
            handleFrame(frames[i][0], frames[i][1])
          }
        } else {
          for (const frame of fallbackDecoder!.push(chunk)) {
            handleFrame(frame.opcode, frame.payload)
          }
        }
      } catch {
        this.readyState = 3
        peer.deliverClose(1002, "protocol error", false)
        if (!socket.destroyed) socket.destroy()
      }
    }

    if (initialBytes && initialBytes.length > 0) {
      processChunk(initialBytes)
    }

    socket.on("data", (chunk: Buffer) => {
      processChunk(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk))
    })

    socket.on("close", () => {
      if (this.readyState !== 3) {
        this.readyState = 3
        peer.deliverClose(1006, "", false)
      }
    })

    socket.on("error", () => {
      if (this.readyState !== 3) {
        this.readyState = 3
        peer.deliverClose(1006, "socket error", false)
      }
    })
  }

  /** @internal */
  deliverMessage(data: string | ArrayBuffer): void {
    if (this.readyState === 3) return
    if (this.socketSink) {
      if (typeof data === "string") this.socketSink(data, false)
      else this.socketSink(Buffer.from(data), true)
      return
    }
    if (!this.accepted) {
      this.pendingMessages.push(data)
      return
    }
    if (this.onHibernatedMessage) {
      this.onHibernatedMessage(data)
    }
    const cbs = this.listeners.get("message")
    if (cbs) {
      const event = { data, type: "message" }
      for (const cb of [...cbs]) cb(event)
    }
  }

  /** @internal */
  deliverClose(code: number, reason: string, wasClean: boolean): void {
    if (this.readyState === 3) return
    this.readyState = 3
    if (this.socketClose) {
      this.socketClose(code, reason)
    }
    if (this.onHibernatedClose) {
      this.onHibernatedClose(code, reason, wasClean)
    }
    const cbs = this.listeners.get("close")
    if (cbs) {
      const event = { code, reason, wasClean, type: "close" }
      for (const cb of [...cbs]) cb(event)
    }
  }

  private flushPending(): void {
    while (this.pendingMessages.length > 0) {
      const msg = this.pendingMessages.shift()!
      this.deliverMessage(msg)
    }
  }

  send(message: string | ArrayBuffer | Uint8Array): void {
    if (this.readyState === 3) {
      throw new Error("WebSocket is closed")
    }
    const payload: string | ArrayBuffer =
      message instanceof Uint8Array
        ? (message.buffer.slice(message.byteOffset, message.byteOffset + message.byteLength) as ArrayBuffer)
        : message
    this.peer?.deliverMessage(payload)
  }

  close(code = 1000, reason = ""): void {
    if (this.readyState === 3) return
    this.readyState = 3
    this.peer?.deliverClose(code, reason, true)
  }

  addEventListener(type: string, listener: (event: any) => void): void {
    let list = this.listeners.get(type)
    if (!list) {
      list = []
      this.listeners.set(type, list)
    }
    list.push(listener)
  }

  removeEventListener(type: string, listener: (event: any) => void): void {
    const list = this.listeners.get(type)
    if (!list) return
    const idx = list.indexOf(listener)
    if (idx !== -1) list.splice(idx, 1)
  }

  serializeAttachment(attachment: unknown): void {
    this.attachment = attachment === undefined ? null : JSON.parse(JSON.stringify(attachment))
  }

  deserializeAttachment(): any {
    return this.attachment === null ? null : JSON.parse(JSON.stringify(this.attachment))
  }
}

export class BeamflareWebSocketPair {
  0: BeamflareWebSocket
  1: BeamflareWebSocket

  constructor() {
    const client = new BeamflareWebSocket()
    const server = new BeamflareWebSocket()
    client.peer = server
    server.peer = client
    this[0] = client
    this[1] = server
  }
}

// ===========================================================================
// Cloudflare Workers Global Shims (`WebSocketPair` + `Response` status 101)
// ===========================================================================

let globalsInstalled = false

export const installCloudflareGlobals = (): void => {
  if (globalsInstalled) return
  globalsInstalled = true

  ;(globalThis as any).WebSocketPair = BeamflareWebSocketPair
  if (typeof (globalThis as any).WebSocket === "undefined") {
    ;(globalThis as any).WebSocket = BeamflareWebSocket
  }
  if (typeof (globalThis as any).WebSocketRequestResponsePair === "undefined") {
    ;(globalThis as any).WebSocketRequestResponsePair = class WebSocketRequestResponsePair {
      readonly request: string
      readonly response: string
      constructor(request: string, response: string) {
        this.request = String(request)
        this.response = String(response)
      }
    }
  }
  if (typeof (globalThis as any).self === "undefined") {
    ;(globalThis as any).self = globalThis
  }
  if (typeof (globalThis as any).navigator === "undefined") {
    ;(globalThis as any).navigator = {
      userAgent: "Cloudflare-Workers",
      language: "en-US",
      languages: ["en-US"]
    }
  }
  if (typeof (globalThis as any).caches === "undefined") {
    ;(globalThis as any).caches = createCachesGlobal()
  }
  if (typeof (globalThis as any).HTMLRewriter === "undefined") {
    ;(globalThis as any).HTMLRewriter = HTMLRewriter
  }
  if (typeof (globalThis as any).scheduler === "undefined") {
    ;(globalThis as any).scheduler = {
      wait(ms: number): Promise<void> {
        return new Promise((resolve) => setTimeout(resolve, Math.max(0, ms)))
      }
    }
  }

  // ES2024 prototype accessor descriptors used by seroval / Next.js introspection
  const ensureGetter = (proto: any, prop: string, getter: (this: any) => any) => {
    if (!proto) return
    const desc = Object.getOwnPropertyDescriptor(proto, prop)
    if (!desc || typeof desc.get !== "function") {
      try {
        Object.defineProperty(proto, prop, { get: getter, configurable: true, enumerable: false })
      } catch {}
    }
  }
  ensureGetter(RegExp.prototype, "source", function () { return this.source })
  ensureGetter(RegExp.prototype, "flags", function () { return this.flags })
  ensureGetter(Set.prototype, "size", function () { return this.size })
  ensureGetter(Map.prototype, "size", function () { return this.size })
  ensureGetter(ArrayBuffer.prototype, "byteLength", function () { return this.byteLength })

  // Cloudflare Workers Response status 101 + `webSocket` upgrade + streaming marker
  const NativeResponse = globalThis.Response
  if (typeof NativeResponse === "function") {
    class CloudflareResponse extends NativeResponse {
      constructor(body?: any, init?: any) {
        if (init && init.status === 101 && init.webSocket) {
          super(null, { status: 200, headers: init.headers })
          Object.defineProperty(this, "status", { value: 101, enumerable: true, configurable: true })
          Object.defineProperty(this, "statusText", { value: "Switching Protocols", enumerable: true, configurable: true })
          Object.defineProperty(this, "webSocket", { value: init.webSocket, enumerable: true, configurable: true })
          return
        }
        super(body, init)
        if (typeof body === "string") {
          Object.defineProperty(this, "__beamflareRawText", {
            value: body,
            enumerable: false,
            configurable: true
          })
        } else if (body && typeof body === "object" && typeof body.getReader === "function") {
          Object.defineProperty(this, "__beamflareStream", {
            get: () => this.body,
            enumerable: false,
            configurable: true
          })
        }
      }
    }
    ;(globalThis as any).Response = CloudflareResponse
  }

  // OpenNext / Next.js Node IncomingMessage body adapter for `new Request(url, { body: incomingMsg })`
  const NativeRequest = globalThis.Request
  if (typeof NativeRequest === "function") {
    const adaptNodeStreamBody = (initBody: any): ReadableStream<Uint8Array> | null => {
      if (!initBody || typeof initBody !== "object") return null
      if (typeof initBody.getReader === "function") return null
      if (initBody.body instanceof Uint8Array || Buffer.isBuffer(initBody.body) || typeof initBody.body === "string") {
        const u8 = typeof initBody.body === "string" ? new TextEncoder().encode(initBody.body) : new Uint8Array(initBody.body)
        return new ReadableStream<Uint8Array>({
          start(ctrl) {
            if (u8.byteLength > 0) ctrl.enqueue(u8)
            ctrl.close()
          }
        })
      }
      if (typeof initBody[Symbol.asyncIterator] === "function" || typeof initBody.on === "function") {
        return new ReadableStream<Uint8Array>({
          start(ctrl) {
            if (typeof initBody.on === "function") {
              initBody.on("data", (chunk: any) => {
                ctrl.enqueue(typeof chunk === "string" ? new TextEncoder().encode(chunk) : new Uint8Array(chunk))
              })
              initBody.on("end", () => ctrl.close())
              initBody.on("error", (err: any) => ctrl.error(err))
              return
            }
            void (async () => {
              try {
                for await (const chunk of initBody) {
                  ctrl.enqueue(typeof chunk === "string" ? new TextEncoder().encode(chunk) : new Uint8Array(chunk))
                }
                ctrl.close()
              } catch (err) {
                ctrl.error(err)
              }
            })()
          }
        })
      }
      return null
    }

    class CloudflareRequest extends NativeRequest {
      constructor(input: any, init?: any) {
        const adapted = adaptNodeStreamBody(init?.body)
        if (adapted) {
          super(input, { ...init, body: adapted })
          return
        }
        super(input, init)
      }
    }
    ;(globalThis as any).Request = CloudflareRequest
  }
}
