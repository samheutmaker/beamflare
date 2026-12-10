import type net from "node:net"
import { createCachesGlobal } from "../bindings/CloudflareBindings"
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

export class BeamflareWebSocket implements CFWebSocket {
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
    const decoder = new FrameDecoder()
    const peer = this.peer!

    // Outgoing from DO server -> peer (client end) -> TCP socket
    this.socketSink = (msg, isBinary) => {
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

    const processChunk = (chunk: Buffer) => {
      try {
        for (const frame of decoder.push(chunk)) {
          if (frame.opcode === OPCODE_TEXT) {
            peer.deliverMessage(frame.payload.toString("utf8"))
          } else if (frame.opcode === OPCODE_BINARY) {
            const ab = frame.payload.buffer.slice(
              frame.payload.byteOffset,
              frame.payload.byteOffset + frame.payload.byteLength
            ) as ArrayBuffer
            peer.deliverMessage(ab)
          } else if (frame.opcode === OPCODE_PING) {
            if (!socket.destroyed) socket.write(encodeFrame(OPCODE_PONG, frame.payload, false))
          } else if (frame.opcode === OPCODE_CLOSE) {
            const code = frame.payload.length >= 2 ? frame.payload.readUInt16BE(0) : 1000
            const reason = frame.payload.length > 2 ? frame.payload.subarray(2).toString("utf8") : ""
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
      processChunk(Buffer.from(chunk))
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
  if (typeof (globalThis as any).self === "undefined") {
    ;(globalThis as any).self = globalThis
  }
  if (typeof (globalThis as any).caches === "undefined") {
    ;(globalThis as any).caches = createCachesGlobal()
  }
  if (typeof (globalThis as any).scheduler === "undefined") {
    ;(globalThis as any).scheduler = {
      wait(ms: number): Promise<void> {
        return new Promise((resolve) => setTimeout(resolve, Math.max(0, ms)))
      }
    }
  }
  if (typeof (globalThis as any).Intl === "undefined") {
    ;(globalThis as any).Intl = {
      DateTimeFormat: class DateTimeFormat {
        private readonly locale: string
        private readonly options: Record<string, unknown>
        constructor(locale?: string | ReadonlyArray<string>, options?: Record<string, unknown>) {
          this.locale = Array.isArray(locale) ? String(locale[0] ?? "en-US") : String(locale ?? "en-US")
          this.options = options ?? {}
        }
        format(d?: Date | number): string {
          const dt = d instanceof Date ? d : d !== undefined ? new Date(d) : new Date()
          return dt.toISOString()
        }
        resolvedOptions() {
          return {
            locale: this.locale,
            calendar: "gregory",
            numberingSystem: "latn",
            timeZone: (this.options.timeZone as string) || "UTC"
          }
        }
      },
      NumberFormat: class NumberFormat {
        private readonly locale: string
        private readonly options: Record<string, unknown>
        constructor(locale?: string | ReadonlyArray<string>, options?: Record<string, unknown>) {
          this.locale = Array.isArray(locale) ? String(locale[0] ?? "en-US") : String(locale ?? "en-US")
          this.options = options ?? {}
        }
        format(n: number): string {
          return String(n)
        }
        resolvedOptions() {
          return { locale: this.locale, ...this.options }
        }
      },
      Collator: class Collator {
        compare(a: string, b: string): number {
          return a < b ? -1 : a > b ? 1 : 0
        }
        resolvedOptions() {
          return { locale: "en-US" }
        }
      },
      PluralRules: class PluralRules {
        select(n: number): string {
          return n === 1 ? "one" : "other"
        }
      },
      ListFormat: class ListFormat {
        format(list: Iterable<string>): string {
          return Array.from(list).join(", ")
        }
      },
      RelativeTimeFormat: class RelativeTimeFormat {
        format(value: number, unit: string): string {
          return `${value} ${unit}`
        }
      },
      Segmenter: class Segmenter {
        segment(input: string) {
          return Array.from(input).map((segment, index) => ({ segment, index, input }))
        }
      }
    }
  }

  // ES2024 §23.2.3.32 get %TypedArray%.prototype[Symbol.toStringTag] (used by safe-stable-stringify / winston)
  try {
    const taProto = Object.getPrototypeOf(Object.getPrototypeOf(new Int8Array(0)))
    if (taProto && !Object.getOwnPropertyDescriptor(taProto, Symbol.toStringTag)) {
      Object.defineProperty(taProto, Symbol.toStringTag, {
        configurable: true,
        enumerable: false,
        get() {
          if (ArrayBuffer.isView(this) && !(this instanceof DataView)) {
            return (this as any).constructor?.name ?? "TypedArray"
          }
          return undefined
        }
      })
    }
  } catch {}
  const objProto = Object.prototype as any
  if (typeof objProto.__defineGetter__ !== "function") {
    Object.defineProperty(objProto, "__defineGetter__", {
      configurable: true,
      writable: true,
      value(prop: PropertyKey, getter: () => unknown) {
        const existing = Object.getOwnPropertyDescriptor(this, prop)
        Object.defineProperty(this, prop, {
          configurable: true,
          enumerable: existing?.enumerable ?? true,
          get: getter,
          set: existing?.set
        })
      }
    })
  }
  if (typeof objProto.__defineSetter__ !== "function") {
    Object.defineProperty(objProto, "__defineSetter__", {
      configurable: true,
      writable: true,
      value(prop: PropertyKey, setter: (v: unknown) => void) {
        const existing = Object.getOwnPropertyDescriptor(this, prop)
        Object.defineProperty(this, prop, {
          configurable: true,
          enumerable: existing?.enumerable ?? true,
          get: existing?.get,
          set: setter
        })
      }
    })
  }
  if (typeof objProto.__lookupGetter__ !== "function") {
    Object.defineProperty(objProto, "__lookupGetter__", {
      configurable: true,
      writable: true,
      value(prop: PropertyKey) {
        let cur = this
        while (cur != null) {
          const d = Object.getOwnPropertyDescriptor(cur, prop)
          if (d) return d.get
          cur = Object.getPrototypeOf(cur)
        }
        return undefined
      }
    })
  }
  if (typeof objProto.__lookupSetter__ !== "function") {
    Object.defineProperty(objProto, "__lookupSetter__", {
      configurable: true,
      writable: true,
      value(prop: PropertyKey) {
        let cur = this
        while (cur != null) {
          const d = Object.getOwnPropertyDescriptor(cur, prop)
          if (d) return d.set
          cur = Object.getPrototypeOf(cur)
        }
        return undefined
      }
    })
  }

  const NativeResponse = globalThis.Response
  if (typeof NativeResponse === "function") {
    const drainReadableStream = async (stream: ReadableStream<any>): Promise<Uint8Array> => {
      const reader = stream.getReader()
      const parts: Array<Buffer> = []
      let total = 0
      while (true) {
        const { done, value } = await reader.read()
        if (done) break
        if (value !== undefined && value !== null) {
          const chunk =
            typeof value === "string"
              ? Buffer.from(value, "utf8")
              : value instanceof Uint8Array
              ? Buffer.from(value.buffer, value.byteOffset, value.byteLength)
              : Buffer.from(value)
          parts.push(chunk)
          total += chunk.length
        }
      }
      return new Uint8Array(Buffer.concat(parts, total))
    }

    const WrappedResponse = function(this: any, body?: any, init?: any) {
      if (init && init.status === 101 && init.webSocket) {
        const res = new NativeResponse(null, { status: 200, headers: init.headers })
        Object.defineProperty(res, "status", { value: 101, enumerable: true, configurable: true })
        Object.defineProperty(res, "statusText", {
          value: "Switching Protocols",
          enumerable: true,
          configurable: true
        })
        Object.defineProperty(res, "webSocket", {
          value: init.webSocket,
          enumerable: true,
          configurable: true
        })
        return res
      }
      // Preserve real ReadableStream bodies (tsbeam's native Response coerces objects via String())
      if (body && typeof body === "object" && typeof body.getReader === "function") {
        const res = new NativeResponse(null, init)
        let currentStream: ReadableStream<any> = body
        Object.defineProperty(res, "body", {
          get() {
            return currentStream
          },
          enumerable: true,
          configurable: true
        })
        Object.defineProperty(res, "__beamflareStream", {
          get() {
            return currentStream
          },
          enumerable: false,
          configurable: true
        })
        ;(res as any).arrayBuffer = async () => {
          const u8 = await drainReadableStream(currentStream)
          return u8.buffer.slice(u8.byteOffset, u8.byteOffset + u8.byteLength)
        }
        ;(res as any).text = async () => {
          const u8 = await drainReadableStream(currentStream)
          return new TextDecoder().decode(u8)
        }
        ;(res as any).json = async () => JSON.parse(await (res as any).text())
        ;(res as any).clone = () => {
          if (typeof currentStream.tee === "function") {
            const [s1, s2] = currentStream.tee()
            currentStream = s1
            return new WrappedResponse(s2, {
              status: res.status,
              statusText: res.statusText,
              headers: res.headers
            })
          }
          return new WrappedResponse(currentStream, {
            status: res.status,
            statusText: res.statusText,
            headers: res.headers
          })
        }
        return res
      }
      return new NativeResponse(body, init)
    } as any
    WrappedResponse.prototype = NativeResponse.prototype
    Object.setPrototypeOf(WrappedResponse, NativeResponse)
    ;(globalThis as any).Response = WrappedResponse
  }
}
