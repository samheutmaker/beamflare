import * as nodeAssert from "node:assert"
import * as nodeAsyncHooks from "node:async_hooks"
import * as nodeBuffer from "node:buffer"
import * as nodeCrypto from "node:crypto"
import * as nodeEvents from "node:events"
import * as nodeFs from "node:fs"
import * as nodeHttp from "node:http"
import type net from "node:net"
import * as nodeOs from "node:os"
import * as nodePath from "node:path"
import * as nodeProcess from "node:process"
import * as nodeQuerystring from "node:querystring"
import * as nodeStream from "node:stream"
import * as nodeTimers from "node:timers"
import * as nodeUrl from "node:url"
import * as nodeUtil from "node:util"
import * as nodeZlib from "node:zlib"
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
    const MONTHS_SHORT = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
    const MONTHS_LONG = [
      "January", "February", "March", "April", "May", "June",
      "July", "August", "September", "October", "November", "December"
    ]
    const WEEKDAYS_SHORT = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]
    const WEEKDAYS_LONG = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"]
    const CURRENCY_SYMBOLS: Record<string, string> = {
      USD: "$", EUR: "€", GBP: "£", JPY: "¥", CNY: "¥", CAD: "CA$", AUD: "A$", INR: "₹", KRW: "₩"
    }

    const addGrouping = (intStr: string): string => intStr.replace(/\B(?=(\d{3})+(?!\d))/g, ",")

    const formatDecimalParts = (
      val: number,
      minFrac: number,
      maxFrac: number,
      useGrouping: boolean
    ): string => {
      const factor = Math.pow(10, maxFrac)
      const rounded = Math.round(val * factor) / factor
      let fixed = maxFrac > 0 ? rounded.toFixed(maxFrac) : String(Math.round(rounded))
      if (maxFrac > minFrac && fixed.includes(".")) {
        const [iPart, fPart] = fixed.split(".")
        let trimmed = fPart.replace(/0+$/, "")
        if (trimmed.length < minFrac) trimmed = trimmed.padEnd(minFrac, "0")
        fixed = trimmed.length > 0 ? `${iPart}.${trimmed}` : iPart
      }
      const [iPart, fPart] = fixed.split(".")
      const grouped = useGrouping ? addGrouping(iPart) : iPart
      return fPart !== undefined ? `${grouped}.${fPart}` : grouped
    }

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
          if (Number.isNaN(dt.getTime())) return "Invalid Date"
          const opts = this.options
          const y = dt.getUTCFullYear()
          const m = dt.getUTCMonth()
          const day = dt.getUTCDate()
          const wd = dt.getUTCDay()
          if (opts.month || opts.day || opts.year || opts.weekday) {
            const parts: Array<string> = []
            if (opts.weekday) {
              parts.push(opts.weekday === "long" ? WEEKDAYS_LONG[wd] : WEEKDAYS_SHORT[wd])
            }
            const monthStr =
              opts.month === "long"
                ? MONTHS_LONG[m]
                : opts.month === "short"
                ? MONTHS_SHORT[m]
                : opts.month === "2-digit"
                ? String(m + 1).padStart(2, "0")
                : opts.month === "numeric"
                ? String(m + 1)
                : ""
            const dayStr =
              opts.day === "2-digit" ? String(day).padStart(2, "0") : opts.day === "numeric" ? String(day) : ""
            const yearStr =
              opts.year === "2-digit" ? String(y).slice(-2) : opts.year === "numeric" ? String(y) : ""
            if (opts.month === "short" || opts.month === "long") {
              const md = [monthStr, dayStr].filter(Boolean).join(" ")
              const full = yearStr ? (md ? `${md}, ${yearStr}` : yearStr) : md
              if (parts.length > 0) return `${parts[0]}, ${full}`
              return full
            }
            if (monthStr || dayStr || yearStr) {
              return [monthStr, dayStr, yearStr].filter(Boolean).join("/")
            }
          }
          return `${m + 1}/${day}/${y}`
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
        format(raw: number): string {
          const n = Number(raw)
          if (!Number.isFinite(n)) return String(n)
          const opts = this.options
          const style = (opts.style as string) || "decimal"
          const notation = (opts.notation as string) || "standard"
          const useGrouping = opts.useGrouping !== false
          const neg = n < 0 || Object.is(n, -0)
          let abs = Math.abs(n)
          if (style === "percent") abs *= 100

          let suffix = ""
          if (notation === "compact") {
            if (abs >= 1e12) {
              abs /= 1e12
              suffix = "T"
            } else if (abs >= 1e9) {
              abs /= 1e9
              suffix = "B"
            } else if (abs >= 1e6) {
              abs /= 1e6
              suffix = "M"
            } else if (abs >= 1e3) {
              abs /= 1e3
              suffix = "K"
            }
          }

          const defaultMinFrac = style === "currency" && notation !== "compact" ? 2 : 0
          const defaultMaxFrac =
            style === "currency"
              ? notation === "compact"
                ? 1
                : 2
              : style === "percent"
              ? 0
              : notation === "compact"
              ? 1
              : 3
          const minFrac =
            typeof opts.minimumFractionDigits === "number" ? opts.minimumFractionDigits : defaultMinFrac
          const maxFrac =
            typeof opts.maximumFractionDigits === "number"
              ? opts.maximumFractionDigits
              : Math.max(minFrac, defaultMaxFrac)

          const formatted = formatDecimalParts(abs, minFrac, maxFrac, useGrouping && !suffix) + suffix
          const sign = neg ? "-" : ""
          if (style === "currency") {
            const code = String(opts.currency ?? "USD").toUpperCase()
            const sym = CURRENCY_SYMBOLS[code] ?? `${code} `
            return `${sign}${sym}${formatted}`
          }
          if (style === "percent") {
            return `${sign}${formatted}%`
          }
          return `${sign}${formatted}`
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

  // Ensure all ES2024 well-known Symbols exist (e.g. Symbol.matchAll used by seroval/TanStack Start)
  for (const symName of [
    "asyncIterator",
    "hasInstance",
    "isConcatSpreadable",
    "iterator",
    "match",
    "matchAll",
    "replace",
    "search",
    "species",
    "split",
    "toPrimitive",
    "toStringTag",
    "unscopables",
    "dispose",
    "asyncDispose"
  ]) {
    if (typeof (Symbol as any)[symName] !== "symbol") {
      try {
        Object.defineProperty(Symbol, symName, {
          value: Symbol(`Symbol.${symName}`),
          writable: false,
          enumerable: false,
          configurable: false
        })
      } catch {}
    }
  }

  // ES2024 prototype accessor descriptors (used by seroval / TanStack Start / Next.js)
  const ensureProtoGetter = (proto: object | null | undefined, prop: string) => {
    if (!proto) return
    try {
      const desc = Object.getOwnPropertyDescriptor(proto, prop)
      if (!desc || typeof desc.get !== "function") {
        Object.defineProperty(proto, prop, {
          configurable: true,
          enumerable: false,
          get() {
            return (this as any)[prop]
          }
        })
      }
    } catch {}
  }
  for (const p of ["source", "flags", "global", "ignoreCase", "multiline", "dotAll", "unicode", "sticky"]) {
    ensureProtoGetter(RegExp.prototype, p)
  }
  ensureProtoGetter(ArrayBuffer.prototype, "byteLength")
  if (typeof SharedArrayBuffer === "function") {
    ensureProtoGetter(SharedArrayBuffer.prototype, "byteLength")
  }
  for (const p of ["buffer", "byteOffset", "byteLength"]) {
    ensureProtoGetter(DataView.prototype, p)
  }
  ensureProtoGetter(Map.prototype, "size")
  ensureProtoGetter(Set.prototype, "size")

  // ES2024 %TypedArray%.prototype[Symbol.toStringTag] + search/iteration methods
  // (used by React 19 RSC Flight `Uint8Array.prototype.indexOf`, Next.js, safe-stable-stringify)
  try {
    const taProto = Object.getPrototypeOf(Object.getPrototypeOf(new Int8Array(0)))
    if (taProto) {
      if (!Object.getOwnPropertyDescriptor(taProto, Symbol.toStringTag)) {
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
      const defTa = (name: string, fn: Function) => {
        if (typeof (taProto as any)[name] !== "function") {
          Object.defineProperty(taProto, name, { configurable: true, writable: true, value: fn })
        }
      }
      defTa("indexOf", function(this: any, search: number, fromIndex = 0) {
        const len = this.length >>> 0
        if (len === 0) return -1
        let k = fromIndex < 0 ? Math.max(len + fromIndex, 0) : fromIndex
        for (; k < len; k++) if (this[k] === search) return k
        return -1
      })
      defTa("lastIndexOf", function(this: any, search: number, fromIndex?: number) {
        const len = this.length >>> 0
        if (len === 0) return -1
        let k = fromIndex === undefined ? len - 1 : fromIndex < 0 ? len + fromIndex : Math.min(fromIndex, len - 1)
        for (; k >= 0; k--) if (this[k] === search) return k
        return -1
      })
      defTa("includes", function(this: any, search: number, fromIndex = 0) {
        const len = this.length >>> 0
        let k = fromIndex < 0 ? Math.max(len + fromIndex, 0) : fromIndex
        for (; k < len; k++) {
          const v = this[k]
          if (v === search || (Number.isNaN(v) && Number.isNaN(search))) return true
        }
        return false
      })
      defTa("find", function(this: any, pred: any, thisArg?: any) {
        for (let i = 0; i < this.length; i++) if (pred.call(thisArg, this[i], i, this)) return this[i]
        return undefined
      })
      defTa("findIndex", function(this: any, pred: any, thisArg?: any) {
        for (let i = 0; i < this.length; i++) if (pred.call(thisArg, this[i], i, this)) return i
        return -1
      })
      defTa("some", function(this: any, pred: any, thisArg?: any) {
        for (let i = 0; i < this.length; i++) if (pred.call(thisArg, this[i], i, this)) return true
        return false
      })
      defTa("every", function(this: any, pred: any, thisArg?: any) {
        for (let i = 0; i < this.length; i++) if (!pred.call(thisArg, this[i], i, this)) return false
        return true
      })
      defTa("filter", function(this: any, pred: any, thisArg?: any) {
        const kept: Array<any> = []
        for (let i = 0; i < this.length; i++) if (pred.call(thisArg, this[i], i, this)) kept.push(this[i])
        return new this.constructor(kept)
      })
      defTa("reduce", function(this: any, fn: any, init?: any) {
        let i = 0
        let acc = init
        if (arguments.length < 2) {
          if (this.length === 0) throw new TypeError("Reduce of empty TypedArray with no initial value")
          acc = this[i++]
        }
        for (; i < this.length; i++) acc = fn(acc, this[i], i, this)
        return acc
      })
      defTa("reduceRight", function(this: any, fn: any, init?: any) {
        let i = this.length - 1
        let acc = init
        if (arguments.length < 2) {
          if (this.length === 0) throw new TypeError("Reduce of empty TypedArray with no initial value")
          acc = this[i--]
        }
        for (; i >= 0; i--) acc = fn(acc, this[i], i, this)
        return acc
      })
      defTa("reverse", function(this: any) {
        for (let l = 0, r = this.length - 1; l < r; l++, r--) {
          const t = this[l]
          this[l] = this[r]
          this[r] = t
        }
        return this
      })
      defTa("sort", function(this: any, cmp?: (a: any, b: any) => number) {
        const arr = Array.from(this)
        arr.sort(cmp ?? ((a: any, b: any) => (a < b ? -1 : a > b ? 1 : 0)))
        for (let i = 0; i < arr.length; i++) this[i] = arr[i]
        return this
      })
      defTa("copyWithin", function(this: any, target: number, start: number, end?: number) {
        const len = this.length
        const to = target < 0 ? Math.max(len + target, 0) : Math.min(target, len)
        const from = start < 0 ? Math.max(len + start, 0) : Math.min(start, len)
        const fin = end === undefined ? len : end < 0 ? Math.max(len + end, 0) : Math.min(end, len)
        const slice = this.slice(from, fin)
        for (let i = 0; i < slice.length && to + i < len; i++) this[to + i] = slice[i]
        return this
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

  // Serialize ReadableStream `pull()` callbacks onto the single event-loop turn (`setImmediate`)
  // so React 19 Fizz/Flight `pull()` and `setImmediate` flushes never race across BEAM schedulers.
  if (typeof ReadableStream === "function" && typeof setImmediate === "function") {
    const NativeRS = ReadableStream as any
    class EventLoopReadableStream extends NativeRS {
      constructor(underlyingSource?: any, strategy?: any) {
        if (
          underlyingSource &&
          typeof underlyingSource === "object" &&
          typeof underlyingSource.pull === "function"
        ) {
          const origPull = underlyingSource.pull.bind(underlyingSource)
          super(
            {
              ...underlyingSource,
              pull(ctrl: any) {
                return new Promise((resolve, reject) => {
                  setImmediate(() => {
                    try {
                      Promise.resolve(origPull(ctrl)).then(resolve, reject)
                    } catch (e) {
                      reject(e)
                    }
                  })
                })
              }
            },
            strategy
          )
          return
        }
        super(underlyingSource, strategy)
      }
    }
    ;(globalThis as any).ReadableStream = EventLoopReadableStream
  }

  // Spec-compliant TransformStream: strictly awaits async `transform()` and `flush()` in FIFO order
  // (sunbeam's built-in TransformStream closes immediately without awaiting async transform/flush,
  // which breaks Next.js's `createMetadataTransformStream` / `createBufferedTransformStream`!)
  if (typeof ReadableStream === "function" && typeof WritableStream === "function") {
    class SpecTransformStream {
      readonly readable: ReadableStream<any>
      readonly writable: WritableStream<any>
      constructor(transformer: any = {}) {
        let readableCtrl!: ReadableStreamDefaultController<any>
        let chain: Promise<void> = Promise.resolve()
        let closed = false

        const ctrlProxy = {
          enqueue(chunk: any) {
            if (!closed) {
              try {
                readableCtrl.enqueue(chunk)
              } catch {}
            }
          },
          terminate() {
            if (!closed) {
              closed = true
              try {
                readableCtrl.close()
              } catch {}
            }
          },
          error(reason: any) {
            if (!closed) {
              closed = true
              try {
                readableCtrl.error(reason)
              } catch {}
            }
          },
          get desiredSize() {
            return readableCtrl?.desiredSize ?? 1
          }
        }

        let startPromise: Promise<void> = Promise.resolve()
        this.readable = new ReadableStream({
          start(c) {
            readableCtrl = c
            if (typeof transformer?.start === "function") {
              startPromise = Promise.resolve(transformer.start(ctrlProxy)).then(() => {})
            }
          }
        })

        this.writable = new WritableStream({
          write(chunk) {
            chain = chain
              .then(() => startPromise)
              .then(async () => {
                if (closed) return
                if (typeof transformer?.transform === "function") {
                  await transformer.transform(chunk, ctrlProxy)
                } else {
                  ctrlProxy.enqueue(chunk)
                }
              })
            return chain
          },
          close() {
            chain = chain
              .then(() => startPromise)
              .then(async () => {
                if (closed) return
                if (typeof transformer?.flush === "function") {
                  await transformer.flush(ctrlProxy)
                }
                if (!closed) {
                  closed = true
                  try {
                    readableCtrl.close()
                  } catch {}
                }
              })
              .catch((err) => {
                ctrlProxy.error(err)
              })
            return chain
          },
          abort(reason) {
            if (!closed) {
              closed = true
              try {
                readableCtrl.error(reason)
              } catch {}
            }
          }
        })
      }
    }
    ;(globalThis as any).TransformStream = SpecTransformStream
  }

  // Sanitize JS non-unicode RegExp shorthand-escape hyphen ranges (e.g. `[\s-_]`) for Erlang PCRE2
  if (typeof RegExp === "function") {
    const NativeRegExp = RegExp
    const fixPattern = (p: string): string => {
      if (!/\\[dDsSwW]-/.test(p)) return p
      let out = ""
      let inClass = false
      for (let i = 0; i < p.length; i++) {
        const ch = p[i]
        if (ch === "\\" && i + 1 < p.length) {
          const next = p[i + 1]
          out += ch + next
          i++
          if (inClass && "dDsSwW".includes(next) && p[i + 1] === "-" && p[i + 2] && p[i + 2] !== "]") {
            out += "\\-"
            i++
          }
          continue
        }
        if (ch === "[" && !inClass) inClass = true
        else if (ch === "]" && inClass) inClass = false
        out += ch
      }
      return out
    }
    const WrappedRegExp: any = function (pattern: any, flags?: string) {
      if (typeof pattern === "string" && (!flags || (!flags.includes("u") && !flags.includes("v")))) {
        return new NativeRegExp(fixPattern(pattern), flags)
      }
      return flags !== undefined ? new NativeRegExp(pattern, flags) : new NativeRegExp(pattern)
    }
    WrappedRegExp.prototype = NativeRegExp.prototype
    Object.setPrototypeOf(WrappedRegExp, NativeRegExp)
    ;(globalThis as any).RegExp = WrappedRegExp
  }

  // Node 22+ & Cloudflare workerd `process.getBuiltinModule(id)` (used by unenv / @cloudflare/vite-plugin)
  if (typeof process === "object" && process && typeof (process as any).getBuiltinModule !== "function") {
    const builtins: Record<string, unknown> = {
      assert: nodeAssert,
      async_hooks: nodeAsyncHooks,
      buffer: nodeBuffer,
      crypto: nodeCrypto,
      events: nodeEvents,
      fs: nodeFs,
      http: nodeHttp,
      os: nodeOs,
      path: nodePath,
      process: nodeProcess,
      querystring: nodeQuerystring,
      stream: nodeStream,
      timers: nodeTimers,
      url: nodeUrl,
      util: nodeUtil,
      zlib: nodeZlib
    }
    const getBuiltinModule = (id: string) => {
      const normalized = String(id).startsWith("node:") ? String(id).slice(5) : String(id)
      return builtins[normalized]
    }
    ;(process as any).getBuiltinModule = getBuiltinModule
    if (typeof (nodeProcess as any).getBuiltinModule !== "function") {
      try {
        ;(nodeProcess as any).getBuiltinModule = getBuiltinModule
      } catch {}
    }
  }

  // Spec-compliant ReadableStream.from() (used by @opennextjs/cloudflare CustomRequest on POST/PUT bodies)
  if (
    typeof ReadableStream === "function" &&
    typeof (ReadableStream as any).from !== "function"
  ) {
    Object.defineProperty(ReadableStream, "from", {
      configurable: true,
      writable: true,
      value(source: any) {
        if (source && typeof source.getReader === "function") return source
        return new ReadableStream({
          async start(ctrl) {
            try {
              if (source && typeof source[Symbol.asyncIterator] === "function") {
                for await (const chunk of source) {
                  ctrl.enqueue(chunk)
                }
                ctrl.close()
              } else if (source && typeof source[Symbol.iterator] === "function") {
                for (const chunk of source) {
                  ctrl.enqueue(chunk)
                }
                ctrl.close()
              } else {
                ctrl.close()
              }
            } catch (err) {
              ctrl.error(err)
            }
          }
        })
      }
    })
  }

  // Spec-compliant ReadableStream.prototype.tee() (used by Next.js App Router RSC & Request/Response.clone)
  if (
    typeof ReadableStream === "function" &&
    typeof (ReadableStream.prototype as any).tee !== "function"
  ) {
    Object.defineProperty(ReadableStream.prototype, "tee", {
      configurable: true,
      writable: true,
      value() {
        const reader = this.getReader()
        let reading = false
        let closed = false
        let canceled1 = false
        let canceled2 = false
        let ctrl1: ReadableStreamDefaultController<any>
        let ctrl2: ReadableStreamDefaultController<any>

        const pull = async () => {
          if (reading || closed) return
          reading = true
          try {
            const { done, value } = await reader.read()
            reading = false
            if (done) {
              closed = true
              if (!canceled1) {
                try { ctrl1.close() } catch {}
              }
              if (!canceled2) {
                try { ctrl2.close() } catch {}
              }
              return
            }
            if (!canceled1) {
              try { ctrl1.enqueue(value) } catch {}
            }
            if (!canceled2) {
              try { ctrl2.enqueue(value) } catch {}
            }
          } catch (err) {
            reading = false
            closed = true
            if (!canceled1) {
              try { ctrl1.error(err) } catch {}
            }
            if (!canceled2) {
              try { ctrl2.error(err) } catch {}
            }
          }
        }

        const branch1 = new ReadableStream({
          start(c) {
            ctrl1 = c
          },
          pull,
          cancel(reason) {
            canceled1 = true
            if (canceled2) return reader.cancel(reason)
          }
        })
        const branch2 = new ReadableStream({
          start(c) {
            ctrl2 = c
          },
          pull,
          cancel(reason) {
            canceled2 = true
            if (canceled1) return reader.cancel(reason)
          }
        })
        return [branch1, branch2]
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

    const bytesToReadableStream = (raw: any): ReadableStream<Uint8Array> | null => {
      if (raw === null || raw === undefined) return null
      if (typeof raw === "object" && typeof raw.getReader === "function") return raw
      let u8: Uint8Array
      if (typeof raw === "string") {
        u8 = new TextEncoder().encode(raw)
      } else if (raw instanceof Uint8Array) {
        u8 = raw
      } else if (raw instanceof ArrayBuffer) {
        u8 = new Uint8Array(raw)
      } else if (ArrayBuffer.isView(raw)) {
        u8 = new Uint8Array(raw.buffer, raw.byteOffset, raw.byteLength)
      } else {
        u8 = new TextEncoder().encode(String(raw))
      }
      return new ReadableStream<Uint8Array>({
        start(ctrl) {
          if (u8.byteLength > 0) ctrl.enqueue(u8)
          ctrl.close()
        }
      })
    }

    class WrappedResponse extends NativeResponse {
      constructor(body?: any, init?: any) {
        if (init && init.status === 101 && init.webSocket) {
          super(null, { status: 200, headers: init.headers })
          Object.defineProperty(this, "status", { value: 101, enumerable: true, configurable: true })
          Object.defineProperty(this, "statusText", {
            value: "Switching Protocols",
            enumerable: true,
            configurable: true
          })
          Object.defineProperty(this, "webSocket", {
            value: init.webSocket,
            enumerable: true,
            configurable: true
          })
          return
        }
        // Preserve real ReadableStream bodies (tsbeam's native Response coerces objects via String())
        if (body && typeof body === "object" && typeof body.getReader === "function") {
          super(null, init)
          let currentStream: ReadableStream<any> = body
          Object.defineProperty(this, "body", {
            get() {
              return currentStream
            },
            enumerable: true,
            configurable: true
          })
          Object.defineProperty(this, "__beamflareStream", {
            get() {
              return currentStream
            },
            enumerable: false,
            configurable: true
          })
          ;(this as any).arrayBuffer = async () => {
            const u8 = await drainReadableStream(currentStream)
            return u8.buffer.slice(u8.byteOffset, u8.byteOffset + u8.byteLength)
          }
          ;(this as any).text = async () => {
            const u8 = await drainReadableStream(currentStream)
            return new TextDecoder().decode(u8)
          }
          ;(this as any).json = async () => JSON.parse(await (this as any).text())
          ;(this as any).clone = () => {
            if (typeof currentStream.tee === "function") {
              const [s1, s2] = currentStream.tee()
              currentStream = s1
              return new WrappedResponse(s2, {
                status: this.status,
                statusText: this.statusText,
                headers: this.headers
              })
            }
            return new WrappedResponse(currentStream, {
              status: this.status,
              statusText: this.statusText,
              headers: this.headers
            })
          }
          return
        }
        super(body, init)
        // Ensure `response.body` is a spec-compliant ReadableStream (needed by Next.js `body.pipeTo(...)`)
        if (body !== null && body !== undefined) {
          let lazyStream: ReadableStream<Uint8Array> | null = null
          const rawBody = body
          Object.defineProperty(this, "body", {
            get() {
              if (!lazyStream) lazyStream = bytesToReadableStream(rawBody)
              return lazyStream
            },
            enumerable: true,
            configurable: true
          })
        }
      }
    }
    ;(globalThis as any).Response = WrappedResponse

    const NativeRequest = globalThis.Request
    if (typeof NativeRequest === "function") {
      const toReadableStreamBody = (initBody: any): ReadableStream<Uint8Array> | null => {
        if (!initBody || typeof initBody !== "object") return null
        if (typeof initBody.getReader === "function") return initBody
        // OpenNext / Next.js IncomingMessage carries the buffered raw `body` property directly
        if (
          initBody.body instanceof Uint8Array ||
          Buffer.isBuffer(initBody.body) ||
          typeof initBody.body === "string"
        ) {
          return bytesToReadableStream(initBody.body)
        }
        // Node.js Readable / IncomingMessage (used by Next.js `fromNodeNextRequest` on POST/PUT!)
        if (typeof initBody[Symbol.asyncIterator] === "function" || typeof initBody.on === "function") {
          return new ReadableStream<Uint8Array>({
            start(ctrl) {
              if (typeof initBody.on === "function") {
                initBody.on("data", (chunk: any) => {
                  const u8 =
                    typeof chunk === "string"
                      ? new TextEncoder().encode(chunk)
                      : chunk instanceof Uint8Array
                      ? chunk
                      : new Uint8Array(chunk)
                  if (u8.byteLength > 0) ctrl.enqueue(u8)
                })
                initBody.on("end", () => {
                  try { ctrl.close() } catch {}
                })
                initBody.on("error", (err: unknown) => {
                  try { ctrl.error(err) } catch {}
                })
              } else {
                void (async () => {
                  try {
                    for await (const chunk of initBody) {
                      const u8 =
                        typeof chunk === "string"
                          ? new TextEncoder().encode(chunk)
                          : chunk instanceof Uint8Array
                          ? chunk
                          : new Uint8Array(chunk)
                      if (u8.byteLength > 0) ctrl.enqueue(u8)
                    }
                    ctrl.close()
                  } catch (err) {
                    ctrl.error(err)
                  }
                })()
              }
            }
          })
        }
        return null
      }

      const ensureSignal = (req: any, input: any, init: any) => {
        const sig = init?.signal ?? (input && typeof input === "object" ? input.signal : undefined) ?? req.signal
        const finalSig = sig ?? new AbortController().signal
        if (typeof finalSig.throwIfAborted !== "function") {
          finalSig.throwIfAborted = function () {
            if (this.aborted) throw this.reason ?? new Error("This operation was aborted")
          }
        }
        try {
          if (!req.signal) {
            Object.defineProperty(req, "signal", {
              value: finalSig,
              enumerable: true,
              configurable: true,
              writable: true
            })
          }
        } catch {}
      }

      if (typeof AbortSignal === "function" && typeof (AbortSignal.prototype as any).throwIfAborted !== "function") {
        ;(AbortSignal.prototype as any).throwIfAborted = function () {
          if (this.aborted) throw this.reason ?? new Error("This operation was aborted")
        }
      }

      class WrappedRequest extends NativeRequest {
        constructor(input: any, init?: any) {
          const initBody = init?.body
          const asStream = toReadableStreamBody(initBody)
          if (asStream) {
            const { body: _b, ...restInit } = init
            super(input, restInit)
            ensureSignal(this, input, restInit)
            let streamBody: ReadableStream<any> = asStream
            Object.defineProperty(this, "body", {
              get() {
                return streamBody
              },
              enumerable: true,
              configurable: true
            })
            ;(this as any).arrayBuffer = async () => {
              const u8 = await drainReadableStream(streamBody)
              return u8.buffer.slice(u8.byteOffset, u8.byteOffset + u8.byteLength)
            }
            ;(this as any).text = async () => {
              const u8 = await drainReadableStream(streamBody)
              return new TextDecoder().decode(u8)
            }
            ;(this as any).json = async () => JSON.parse(await (this as any).text())
            ;(this as any).clone = () => {
              const [s1, s2] = streamBody.tee()
              streamBody = s1
              return new WrappedRequest(this.url, {
                method: this.method,
                headers: this.headers,
                signal: (this as any).signal,
                body: s2
              })
            }
            return
          }
          super(input, init)
          ensureSignal(this, input, init)
          if (initBody !== null && initBody !== undefined) {
            let lazyStream: ReadableStream<Uint8Array> | null = null
            Object.defineProperty(this, "body", {
              get() {
                if (!lazyStream) lazyStream = bytesToReadableStream(initBody)
                return lazyStream
              },
              enumerable: true,
              configurable: true
            })
          }
        }
      }
      ;(globalThis as any).Request = WrappedRequest
    }
  }
}
