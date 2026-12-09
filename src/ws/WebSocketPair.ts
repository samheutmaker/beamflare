import type net from "node:net"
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

  const NativeResponse = globalThis.Response
  if (typeof NativeResponse === "function") {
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
      return new NativeResponse(body, init)
    } as any
    WrappedResponse.prototype = NativeResponse.prototype
    Object.setPrototypeOf(WrappedResponse, NativeResponse)
    ;(globalThis as any).Response = WrappedResponse
  }
}
