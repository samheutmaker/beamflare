import crypto from "node:crypto"
import net from "node:net"

const WS_MAGIC_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

export const computeAcceptKey = (secWebSocketKey: string): string =>
  crypto.createHash("sha1").update(secWebSocketKey.trim() + WS_MAGIC_GUID).digest("base64")

export interface DecodedFrame {
  readonly fin: boolean
  readonly opcode: number
  readonly payload: Buffer
}

export const OPCODE_CONT = 0x0
export const OPCODE_TEXT = 0x1
export const OPCODE_BINARY = 0x2
export const OPCODE_CLOSE = 0x8
export const OPCODE_PING = 0x9
export const OPCODE_PONG = 0xa

/**
 * Encodes an RFC 6455 WebSocket frame.
 * Server->client frames are unmasked (`masked = false`); client->server frames are masked (`masked = true`).
 */
export const encodeFrame = (
  opcode: number,
  payload: Buffer,
  masked = false
): Buffer => {
  const len = payload.length
  let headerLen = 2
  if (len >= 126 && len <= 65535) headerLen += 2
  else if (len > 65535) headerLen += 8
  if (masked) headerLen += 4

  const buf = Buffer.allocUnsafe(headerLen + len)
  buf[0] = 0x80 | (opcode & 0x0f)

  let offset = 2
  const maskBit = masked ? 0x80 : 0x00
  if (len < 126) {
    buf[1] = maskBit | len
  } else if (len <= 65535) {
    buf[1] = maskBit | 126
    buf.writeUInt16BE(len, 2)
    offset = 4
  } else {
    buf[1] = maskBit | 127
    buf.writeUInt32BE(Math.floor(len / 0x100000000), 2)
    buf.writeUInt32BE(len >>> 0, 6)
    offset = 10
  }

  if (masked) {
    const mask = crypto.randomBytes(4)
    const mask32 = mask.readUInt32BE(0)
    mask.copy(buf, offset)
    offset += 4
    let i = 0
    const len4 = len & ~3
    for (; i < len4; i += 4) {
      buf.writeUInt32BE((payload.readUInt32BE(i) ^ mask32) >>> 0, offset + i)
    }
    for (; i < len; i++) {
      buf[offset + i] = payload[i] ^ mask[i & 3]
    }
  } else {
    payload.copy(buf, offset)
  }

  return buf
}

export const encodeCloseFrame = (code = 1000, reason = "", masked = false): Buffer => {
  const reasonBuf = Buffer.from(reason, "utf8")
  const payload = Buffer.alloc(2 + reasonBuf.length)
  payload.writeUInt16BE(code, 0)
  reasonBuf.copy(payload, 2)
  return encodeFrame(OPCODE_CLOSE, payload, masked)
}

/**
 * Incremental RFC 6455 frame parser that handles TCP chunking and multiple frames per chunk.
 */
export class FrameDecoder {
  private buf: Buffer = Buffer.alloc(0)

  push(chunk: Buffer): Array<DecodedFrame> {
    this.buf = this.buf.length === 0 ? chunk : Buffer.concat([this.buf, chunk])
    const frames: Array<DecodedFrame> = []

    while (this.buf.length >= 2) {
      const b0 = this.buf[0]
      const b1 = this.buf[1]
      const fin = (b0 & 0x80) !== 0
      const opcode = b0 & 0x0f
      const masked = (b1 & 0x80) !== 0
      let payloadLen = b1 & 0x7f
      let offset = 2

      if (payloadLen === 126) {
        if (this.buf.length < 4) break
        payloadLen = this.buf.readUInt16BE(2)
        offset = 4
      } else if (payloadLen === 127) {
        if (this.buf.length < 10) break
        const hi = this.buf.readUInt32BE(2)
        const lo = this.buf.readUInt32BE(6)
        payloadLen = hi * 0x100000000 + lo
        offset = 10
      }

      const maskLen = masked ? 4 : 0
      const totalLen = offset + maskLen + payloadLen
      if (this.buf.length < totalLen) break

      let payload: Buffer
      if (masked) {
        const mask32 = this.buf.readUInt32BE(offset)
        const dataStart = offset + 4
        payload = Buffer.allocUnsafe(payloadLen)
        let i = 0
        const len4 = payloadLen & ~3
        for (; i < len4; i += 4) {
          payload.writeUInt32BE((this.buf.readUInt32BE(dataStart + i) ^ mask32) >>> 0, i)
        }
        for (; i < payloadLen; i++) {
          const m = this.buf[offset + (i & 3)]
          payload[i] = this.buf[dataStart + i] ^ m
        }
      } else {
        payload = Buffer.from(this.buf.subarray(offset, totalLen))
      }

      this.buf = totalLen === this.buf.length ? Buffer.alloc(0) : this.buf.subarray(totalLen)
      frames.push({ fin, opcode, payload })
    }

    return frames
  }
}

export interface SimpleWebSocketClient {
  send(msg: string): void
  close(code?: number, reason?: string): void
  onMessage(cb: (msg: string) => void): void
  onClose(cb: (code: number, reason: string) => void): void
}

/**
 * Lightweight pure-TS RFC 6455 WebSocket client over `node:net`.
 * Works identically on both `tsbeam` and Node.js.
 */
export const connectWebSocket = (
  wsUrl: string,
  extraHeaders?: Record<string, string>
): Promise<SimpleWebSocketClient> =>
  new Promise((resolve, reject) => {
    const u = new URL(wsUrl)
    const port = u.port ? Number(u.port) : u.protocol === "wss:" ? 443 : 80
    const host = u.hostname
    const key = crypto.randomBytes(16).toString("base64")
    const expectedAccept = computeAcceptKey(key)

    const sock = net.createConnection(port, host, () => {
      let req =
        `GET ${u.pathname}${u.search} HTTP/1.1\r\n` +
        `Host: ${u.host}\r\n` +
        `Upgrade: websocket\r\n` +
        `Connection: Upgrade\r\n` +
        `Sec-WebSocket-Key: ${key}\r\n` +
        `Sec-WebSocket-Version: 13\r\n`
      if (extraHeaders) {
        for (const [k, v] of Object.entries(extraHeaders)) {
          req += `${k}: ${v}\r\n`
        }
      }
      req += "\r\n"
      sock.write(req)
    })

    let upgraded = false
    let headerBuf = Buffer.alloc(0)
    const decoder = new FrameDecoder()
    const msgListeners: Array<(msg: string) => void> = []
    const closeListeners: Array<(code: number, reason: string) => void> = []
    const queuedMessages: Array<string> = []

    const client: SimpleWebSocketClient = {
      send(msg: string) {
        sock.write(encodeFrame(OPCODE_TEXT, Buffer.from(msg, "utf8"), true))
      },
      close(code = 1000, reason = "") {
        try {
          sock.write(encodeCloseFrame(code, reason, true))
          sock.end()
        } catch {}
      },
      onMessage(cb) {
        msgListeners.push(cb)
        while (queuedMessages.length > 0) {
          cb(queuedMessages.shift()!)
        }
      },
      onClose(cb) {
        closeListeners.push(cb)
      }
    }

    const handleFrames = (buf: Buffer) => {
      for (const frame of decoder.push(buf)) {
        if (frame.opcode === OPCODE_TEXT) {
          const text = frame.payload.toString("utf8")
          if (msgListeners.length === 0) queuedMessages.push(text)
          else for (const cb of msgListeners) cb(text)
        } else if (frame.opcode === OPCODE_PING) {
          sock.write(encodeFrame(OPCODE_PONG, frame.payload, true))
        } else if (frame.opcode === OPCODE_CLOSE) {
          const code = frame.payload.length >= 2 ? frame.payload.readUInt16BE(0) : 1000
          const reason = frame.payload.length > 2 ? frame.payload.subarray(2).toString("utf8") : ""
          for (const cb of closeListeners) cb(code, reason)
          sock.end()
        }
      }
    }

    sock.on("data", (chunk: Buffer) => {
      if (!upgraded) {
        headerBuf = Buffer.concat([headerBuf, Buffer.from(chunk)])
        const sepIdx = headerBuf.indexOf("\r\n\r\n")
        if (sepIdx === -1) return
        const headStr = headerBuf.subarray(0, sepIdx).toString("utf8")
        const rest = headerBuf.subarray(sepIdx + 4)
        if (!headStr.includes("101") || !headStr.toLowerCase().includes(expectedAccept.toLowerCase())) {
          reject(new Error(`WebSocket upgrade failed: ${headStr.split("\r\n")[0]}`))
          sock.destroy()
          return
        }
        upgraded = true
        resolve(client)
        if (rest.length > 0) handleFrames(rest)
      } else {
        handleFrames(Buffer.from(chunk))
      }
    })

    sock.on("error", (err: unknown) => {
      if (!upgraded) reject(err)
    })

    sock.on("close", () => {
      for (const cb of closeListeners) cb(1006, "")
    })
  })
