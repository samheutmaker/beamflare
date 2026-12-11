import crypto from "node:crypto"
import fs from "node:fs"
import path from "node:path"
import { ETS as RawETS, type EtsTable as RawEtsTable } from "sunbeam"
import type { ExecutionContext } from "../types"

export type QueueContentType = "json" | "text" | "bytes" | "v8"

export interface QueueSendOptions {
  readonly contentType?: QueueContentType
  readonly delaySeconds?: number
}

export interface QueueSendBatchOptions {
  readonly delaySeconds?: number
}

export interface MessageSendRequest<Body = unknown> {
  readonly body: Body
  readonly contentType?: QueueContentType
  readonly delaySeconds?: number
}

export interface QueueMessage<Body = unknown> {
  readonly id: string
  readonly timestamp: Date
  readonly body: Body
  readonly attempts: number
  ack(): void
  retry(options?: { readonly delaySeconds?: number }): void
}

export interface MessageBatch<Body = unknown> {
  readonly queue: string
  readonly messages: ReadonlyArray<QueueMessage<Body>>
  ackAll(): void
  retryAll(options?: { readonly delaySeconds?: number }): void
}

export interface CloudflareQueue<Body = unknown> {
  send(message: Body, options?: QueueSendOptions): Promise<void>
  sendBatch(
    messages: Iterable<MessageSendRequest<Body>>,
    options?: QueueSendBatchOptions
  ): Promise<void>
}

export interface QueueConsumerConfig {
  readonly queueName: string
  readonly scriptName: string
  readonly maxBatchSize?: number
  readonly maxBatchTimeoutSec?: number
  readonly maxRetries?: number
  readonly retryDelaySec?: number
  readonly deadLetterQueue?: string
}

export interface WireQueueItem {
  readonly id: string
  readonly bodyEncoded: string
  readonly contentType: QueueContentType
  readonly timestampMs: number
  readonly attempts: number
  readonly deliverAtMs: number
}

export interface QueueStats {
  readonly queueName: string
  readonly pending: number
  readonly delayed: number
  readonly inFlight: number
  readonly delivered: number
  readonly retried: number
  readonly deadLettered: number
  readonly consumerScript: string | null
}

const encodeQueueBody = (body: unknown, contentType: QueueContentType): string => {
  if (contentType === "bytes") {
    if (body instanceof Uint8Array) return Buffer.from(body).toString("base64")
    if (body instanceof ArrayBuffer) return Buffer.from(body).toString("base64")
    return Buffer.from(String(body ?? ""), "utf8").toString("base64")
  }
  if (contentType === "text") return String(body ?? "")
  return JSON.stringify(body)
}

const decodeQueueBody = (encoded: string, contentType: QueueContentType): unknown => {
  if (contentType === "bytes") return new Uint8Array(Buffer.from(encoded, "base64"))
  if (contentType === "text") return encoded
  try {
    return JSON.parse(encoded)
  } catch {
    return encoded
  }
}

export type QueueConsumerInvoker = (
  scriptName: string,
  batch: MessageBatch<unknown>,
  ctx: ExecutionContext
) => Promise<void>

export type RemoteQueueForwarder = (
  queueName: string,
  items: ReadonlyArray<WireQueueItem>
) => Promise<boolean>

interface QueueState {
  readonly queueName: string
  inFlight: number
  delivered: number
  retried: number
  deadLettered: number
  flushTimer: ReturnType<typeof setTimeout> | null
  delayTimer: ReturnType<typeof setTimeout> | null
  persistTimer: ReturnType<typeof setTimeout> | null
  draining: boolean
}

const padSeq = (n: number): string => String(n).padStart(16, "0")

export class QueueBroker {
  private readonly queues = new Map<string, QueueState>()
  private readonly consumers = new Map<string, QueueConsumerConfig>()
  private readonly readyEts: RawEtsTable<string, WireQueueItem>
  private readonly delayedEts: RawEtsTable<string, WireQueueItem>
  private readonly seqEts: RawEtsTable<string, number>
  private readonly queuesDir: string | null
  private readonly invokeConsumer: QueueConsumerInvoker
  private readonly forwardToOwner?: RemoteQueueForwarder
  private readonly onEvent?: (kind: string, summary: string, data: Record<string, unknown>) => void

  constructor(options: {
    readonly dataDir: string
    readonly invokeConsumer: QueueConsumerInvoker
    readonly forwardToOwner?: RemoteQueueForwarder
    readonly onEvent?: (kind: string, summary: string, data: Record<string, unknown>) => void
    readonly readyEts?: RawEtsTable<string, WireQueueItem>
    readonly delayedEts?: RawEtsTable<string, WireQueueItem>
    readonly seqEts?: RawEtsTable<string, number>
  }) {
    this.invokeConsumer = options.invokeConsumer
    this.forwardToOwner = options.forwardToOwner
    this.onEvent = options.onEvent
    this.readyEts = options.readyEts ?? RawETS.create<string, WireQueueItem>({ type: "ordered_set" })
    this.delayedEts = options.delayedEts ?? RawETS.create<string, WireQueueItem>({ type: "ordered_set" })
    this.seqEts = options.seqEts ?? RawETS.create<string, number>({ type: "set" })
    if (options.dataDir !== ":memory:") {
      this.queuesDir = path.join(options.dataDir, "queues")
      fs.mkdirSync(this.queuesDir, { recursive: true })
      this.restoreFromDisk()
    } else {
      this.queuesDir = null
    }
  }

  private getOrCreateState(queueName: string): QueueState {
    let st = this.queues.get(queueName)
    if (!st) {
      st = {
        queueName,
        inFlight: 0,
        delivered: 0,
        retried: 0,
        deadLettered: 0,
        flushTimer: null,
        delayTimer: null,
        persistTimer: null,
        draining: false
      }
      this.queues.set(queueName, st)
    }
    return st
  }

  private nextKey(queueName: string): string {
    const seq = Number(this.seqEts.updateCounter(queueName, 1, 0))
    return `${queueName}\0${padSeq(seq)}`
  }

  private readyEntriesFor(queueName: string): Array<[string, WireQueueItem]> {
    const prefix = `${queueName}\0`
    const out: Array<[string, WireQueueItem]> = []
    for (const [k, v] of this.readyEts.entries()) {
      if (k.startsWith(prefix)) out.push([k, v])
    }
    return out
  }

  private delayedEntriesFor(queueName: string): Array<[string, WireQueueItem]> {
    const prefix = `${queueName}\0`
    const out: Array<[string, WireQueueItem]> = []
    for (const [k, v] of this.delayedEts.entries()) {
      if (k.startsWith(prefix)) out.push([k, v])
    }
    return out
  }

  private schedulePersist(st: QueueState): void {
    if (!this.queuesDir || st.persistTimer !== null) return
    st.persistTimer = setTimeout(() => {
      st.persistTimer = null
      this.persistQueueNow(st)
    }, 250)
  }

  private persistQueueNow(st: QueueState): void {
    if (!this.queuesDir) return
    try {
      const safe = st.queueName.replace(/[^a-zA-Z0-9._-]/g, "_")
      const target = path.join(this.queuesDir, `${safe}.json`)
      const tmp = `${target}.tmp.${Date.now()}`
      const ready = this.readyEntriesFor(st.queueName).map(([, v]) => v)
      const delayed = this.delayedEntriesFor(st.queueName).map(([, v]) => v)
      fs.writeFileSync(tmp, JSON.stringify({ queueName: st.queueName, ready, delayed }), "utf8")
      fs.renameSync(tmp, target)
    } catch {}
  }

  private restoreFromDisk(): void {
    if (!this.queuesDir) return
    try {
      for (const file of fs.readdirSync(this.queuesDir)) {
        if (!file.endsWith(".json")) continue
        try {
          const parsed = JSON.parse(fs.readFileSync(path.join(this.queuesDir, file), "utf8"))
          if (!parsed?.queueName) continue
          const qName = String(parsed.queueName)
          this.getOrCreateState(qName)
          if (Array.isArray(parsed.ready)) {
            for (const item of parsed.ready) this.readyEts.set(this.nextKey(qName), item)
          }
          if (Array.isArray(parsed.delayed)) {
            for (const item of parsed.delayed) this.delayedEts.set(this.nextKey(qName), item)
          }
        } catch {}
      }
    } catch {}
  }

  registerConsumer(cfg: QueueConsumerConfig): void {
    this.consumers.set(cfg.queueName, cfg)
    const st = this.getOrCreateState(cfg.queueName)
    this.promoteDelayed(st)
    if (this.readyEntriesFor(cfg.queueName).length > 0) {
      this.scheduleFlush(st)
    }
  }

  listConsumers(): ReadonlyArray<QueueConsumerConfig> {
    return [...this.consumers.values()]
  }

  listStats(): ReadonlyArray<QueueStats> {
    const names = new Set<string>([...this.queues.keys(), ...this.consumers.keys()])
    const out: Array<QueueStats> = []
    for (const name of names) {
      const st = this.queues.get(name)
      const consumer = this.consumers.get(name)
      out.push({
        queueName: name,
        pending: this.readyEntriesFor(name).length,
        delayed: this.delayedEntriesFor(name).length,
        inFlight: st?.inFlight ?? 0,
        delivered: st?.delivered ?? 0,
        retried: st?.retried ?? 0,
        deadLettered: st?.deadLettered ?? 0,
        consumerScript: consumer?.scriptName ?? null
      })
    }
    return out
  }

  private readonly idPrefix = crypto.randomBytes(4).toString("hex")
  private idCounter = 0

  private nextMsgId(): string {
    return `${this.idPrefix}-${++this.idCounter}`
  }

  private reserveSeqRange(queueName: string, count: number): number {
    const end = Number(this.seqEts.updateCounter(queueName, count, 0))
    return end - count + 1
  }

  /**
   * Atomic lock-free local enqueue (safe across concurrent BEAM HTTP processes).
   */
  enqueueLocal(queueName: string, items: ReadonlyArray<WireQueueItem>): void {
    if (items.length === 0) return
    const st = this.getOrCreateState(queueName)
    const now = Date.now()
    let seq = this.reserveSeqRange(queueName, items.length)
    let addedReady = false
    let addedDelayed = false
    for (const item of items) {
      const k = `${queueName}\0${padSeq(seq++)}`
      if (item.deliverAtMs <= now) {
        this.readyEts.set(k, item)
        addedReady = true
      } else {
        this.delayedEts.set(k, item)
        addedDelayed = true
      }
    }
    this.schedulePersist(st)
    if (addedDelayed) this.scheduleDelayTimer(st)
    if (addedReady) this.scheduleFlush(st)
  }

  async enqueue(queueName: string, items: ReadonlyArray<WireQueueItem>): Promise<void> {
    if (items.length === 0) return
    if (this.forwardToOwner) {
      const forwarded = await this.forwardToOwner(queueName, items)
      if (forwarded) return
    }
    this.enqueueLocal(queueName, items)
  }

  createProducerBinding<Body = unknown>(queueName: string): CloudflareQueue<Body> {
    return {
      send: async (message: Body, options?: QueueSendOptions): Promise<void> => {
        const contentType: QueueContentType =
          options?.contentType ??
          (message instanceof Uint8Array || message instanceof ArrayBuffer
            ? "bytes"
            : typeof message === "string"
            ? "text"
            : "json")
        const now = Date.now()
        const delayMs = Math.max(0, Number(options?.delaySeconds ?? 0)) * 1000
        const item: WireQueueItem = {
          id: this.nextMsgId(),
          bodyEncoded: encodeQueueBody(message, contentType),
          contentType,
          timestampMs: now,
          attempts: 0,
          deliverAtMs: now + delayMs
        }
        await this.enqueue(queueName, [item])
      },

      sendBatch: async (
        messages: Iterable<MessageSendRequest<Body>>,
        options?: QueueSendBatchOptions
      ): Promise<void> => {
        const now = Date.now()
        const defaultDelaySec = Math.max(0, Number(options?.delaySeconds ?? 0))
        const items: Array<WireQueueItem> = []
        for (const req of messages) {
          const contentType: QueueContentType =
            req.contentType ??
            (req.body instanceof Uint8Array || req.body instanceof ArrayBuffer
              ? "bytes"
              : typeof req.body === "string"
              ? "text"
              : "json")
          const delaySec = req.delaySeconds !== undefined ? Math.max(0, Number(req.delaySeconds)) : defaultDelaySec
          items.push({
            id: this.nextMsgId(),
            bodyEncoded: encodeQueueBody(req.body, contentType),
            contentType,
            timestampMs: now,
            attempts: 0,
            deliverAtMs: now + delaySec * 1000
          })
        }
        if (items.length > 0) {
          await this.enqueue(queueName, items)
        }
      }
    }
  }

  private promoteDelayed(st: QueueState): void {
    const delayed = this.delayedEntriesFor(st.queueName)
    if (delayed.length === 0) return
    const now = Date.now()
    let promoted = false
    for (const [k, item] of delayed) {
      if (item.deliverAtMs <= now) {
        this.delayedEts.delete(k)
        this.readyEts.set(this.nextKey(st.queueName), item)
        promoted = true
      }
    }
    if (promoted) {
      this.schedulePersist(st)
      this.scheduleFlush(st)
    }
    this.scheduleDelayTimer(st)
  }

  private scheduleDelayTimer(st: QueueState): void {
    if (st.delayTimer !== null) {
      clearTimeout(st.delayTimer)
      st.delayTimer = null
    }
    const delayed = this.delayedEntriesFor(st.queueName)
    if (delayed.length === 0) return
    let nextAt = Infinity
    for (const [, item] of delayed) {
      if (item.deliverAtMs < nextAt) nextAt = item.deliverAtMs
    }
    const waitMs = Math.max(10, nextAt - Date.now())
    st.delayTimer = setTimeout(() => {
      st.delayTimer = null
      this.promoteDelayed(st)
    }, waitMs)
  }

  private scheduleFlush(st: QueueState): void {
    const consumer = this.consumers.get(st.queueName)
    if (!consumer) return
    if (st.flushTimer !== null) return
    // Always dispatch asynchronously so producer `send()`/`sendBatch()` never blocks on consumer execution,
    // and coalesce rapid bursts cleanly into full `maxBatchSize` batches!
    const timeoutMs =
      consumer.maxBatchTimeoutSec !== undefined
        ? Math.max(2, Math.min(consumer.maxBatchTimeoutSec * 1000, 15))
        : 5
    st.flushTimer = setTimeout(() => {
      st.flushTimer = null
      void this.drainNextBatch(st)
    }, timeoutMs)
  }

  private popBatchFromEts(st: QueueState, maxBatch: number): Array<WireQueueItem> {
    const entries = this.readyEntriesFor(st.queueName)
    if (entries.length === 0) return []
    const take = entries.slice(0, maxBatch)
    const out: Array<WireQueueItem> = []
    for (const [k, item] of take) {
      this.readyEts.delete(k)
      out.push(item)
    }
    return out
  }

  private async drainNextBatch(st: QueueState): Promise<void> {
    if (st.draining) {
      this.scheduleFlush(st)
      return
    }
    const consumer = this.consumers.get(st.queueName)
    if (!consumer) return

    st.draining = true
    try {
      while (true) {
        const maxBatch = Math.max(1, consumer.maxBatchSize ?? 10)
        const slice = this.popBatchFromEts(st, maxBatch)
        if (slice.length === 0) break
        st.inFlight += slice.length
        this.schedulePersist(st)

        const decisions = new Map<string, { readonly action: "ack" | "retry"; readonly delaySeconds?: number }>()
        const batchState: {
          action: { readonly action: "ackAll" | "retryAll"; readonly delaySeconds?: number } | null
        } = { action: null }

        const messages: Array<QueueMessage<unknown>> = slice.map((item) => {
          const attempts = item.attempts + 1
          return {
            id: item.id,
            timestamp: new Date(item.timestampMs),
            body: decodeQueueBody(item.bodyEncoded, item.contentType),
            attempts,
            ack() {
              decisions.set(item.id, { action: "ack" })
            },
            retry(opts?: { readonly delaySeconds?: number }) {
              decisions.set(item.id, { action: "retry", delaySeconds: opts?.delaySeconds })
            }
          }
        })

        const batch: MessageBatch<unknown> = {
          queue: st.queueName,
          messages,
          ackAll() {
            batchState.action = { action: "ackAll" }
          },
          retryAll(opts?: { readonly delaySeconds?: number }) {
            batchState.action = { action: "retryAll", delaySeconds: opts?.delaySeconds }
          }
        }

        const waitPromises: Array<Promise<unknown>> = []
        const ctx: ExecutionContext = {
          waitUntil(p: Promise<unknown>) {
            waitPromises.push(Promise.resolve(p).catch(() => {}))
          },
          passThroughOnException() {}
        }

        let handlerThrew = false
        try {
          await this.invokeConsumer(consumer.scriptName, batch, ctx)
          if (waitPromises.length > 0) {
            await Promise.allSettled(waitPromises)
          }
        } catch (err) {
          handlerThrew = true
          console.error(`[beamflare] queue '${st.queueName}' consumer '${consumer.scriptName}' error:`, err)
        }

        st.inFlight = Math.max(0, st.inFlight - slice.length)
        const maxRetries = Math.max(0, consumer.maxRetries ?? 3)
        const defaultRetryDelaySec = Math.max(0, consumer.retryDelaySec ?? 0)
        const now = Date.now()
        const dlqItems: Array<WireQueueItem> = []

        const batchAction = batchState.action
        for (let i = 0; i < slice.length; i++) {
          const item = slice[i]
          const nextAttempts = item.attempts + 1
          const dec = decisions.get(item.id)
          const shouldRetry =
            dec?.action === "retry" ||
            (dec === undefined && (batchAction?.action === "retryAll" || (handlerThrew && batchAction?.action !== "ackAll")))

          if (shouldRetry) {
            if (nextAttempts > maxRetries) {
              st.deadLettered++
              if (consumer.deadLetterQueue) {
                dlqItems.push({
                  ...item,
                  attempts: 0,
                  deliverAtMs: now
                })
              }
            } else {
              st.retried++
              const delaySec =
                dec?.delaySeconds ??
                (batchAction?.action === "retryAll" ? batchAction.delaySeconds : undefined) ??
                defaultRetryDelaySec
              const retriedItem: WireQueueItem = {
                ...item,
                attempts: nextAttempts,
                deliverAtMs: now + Math.max(0, delaySec) * 1000
              }
              if (retriedItem.deliverAtMs <= now) {
                this.readyEts.set(this.nextKey(st.queueName), retriedItem)
              } else {
                this.delayedEts.set(this.nextKey(st.queueName), retriedItem)
              }
            }
          } else {
            st.delivered++
          }
        }

        this.schedulePersist(st)
        if (this.delayedEntriesFor(st.queueName).length > 0) this.scheduleDelayTimer(st)

        if (dlqItems.length > 0 && consumer.deadLetterQueue) {
          await this.enqueue(consumer.deadLetterQueue, dlqItems)
          this.onEvent?.("queue_dlq", `routed ${dlqItems.length} msg(s) ${st.queueName} -> ${consumer.deadLetterQueue}`, {
            from: st.queueName,
            dlq: consumer.deadLetterQueue,
            count: dlqItems.length
          })
        }
        this.onEvent?.("queue_batch", `processed ${slice.length} msg(s) on '${st.queueName}'`, {
          queue: st.queueName,
          script: consumer.scriptName,
          size: slice.length,
          handlerThrew
        })
      }
    } finally {
      st.draining = false
      if (this.readyEntriesFor(st.queueName).length > 0) {
        this.scheduleFlush(st)
      }
    }
  }

  stop(): void {
    for (const st of this.queues.values()) {
      if (st.flushTimer !== null) clearTimeout(st.flushTimer)
      if (st.delayTimer !== null) clearTimeout(st.delayTimer)
      if (st.persistTimer !== null) clearTimeout(st.persistTimer)
      st.flushTimer = null
      st.delayTimer = null
      st.persistTimer = null
      this.persistQueueNow(st)
    }
  }
}
