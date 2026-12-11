import crypto from "node:crypto"
import { Cluster as RawCluster, Process as RawProcess } from "sunbeam"

export const EVENTS_PG_GROUP = "beamflare.events"

export type BeamflareEventKind =
  | "http_request"
  | "quepaxa_decision"
  | "do_spawn"
  | "remote_hop"
  | "wrangler_deploy"
  | "alarm_fired"
  | "analytics_point"
  | "cron_fired"
  | "tail_dispatched"

export interface BeamflareEvent {
  readonly id: string
  readonly kind: BeamflareEventKind
  readonly timestamp: number
  readonly node: string
  readonly summary: string
  readonly data: Record<string, unknown>
}

export interface CloudflareTraceItem {
  readonly outcome: "ok" | "exception"
  readonly scriptName: string
  readonly exceptions: ReadonlyArray<{ readonly name: string; readonly message: string; readonly timestamp: number }>
  readonly logs: ReadonlyArray<{ readonly message: ReadonlyArray<unknown>; readonly level: string; readonly timestamp: number }>
  readonly eventTimestamp: number
  readonly event: {
    readonly request: {
      readonly url: string
      readonly method: string
      readonly headers: Record<string, string>
    }
    readonly response?: {
      readonly status: number
    }
  }
}

export type EventSubscriber = (event: BeamflareEvent) => void
export type TraceSubscriber = (trace: CloudflareTraceItem) => void

const MAX_BUFFER = 200
const MAILBOX_STOP = "__bf_event_bus_stop__"

/**
 * Cluster-wide live observability event bus backed by Erlang/OTP `pg` process groups.
 *
 * Every emitted event is stored in the local ring buffer, pushed to local dashboard
 * & `wrangler tail` WebSocket subscribers, and broadcast via `Cluster.pgBroadcast`
 * so connecting to ANY node's dashboard or `wrangler tail` shows live cluster-wide
 * telemetry across all BEAM machines!
 */
export class BeamflareEventBus {
  private readonly selfNode: string
  private readonly buffer: Array<BeamflareEvent> = []
  private readonly seenIds = new Set<string>()
  private readonly subscribers = new Set<EventSubscriber>()
  private readonly traceSubscribers = new Set<TraceSubscriber>()
  private readonly receiverPid: any
  private closed = false

  constructor(selfNode: string) {
    this.selfNode = selfNode

    // Spawn a dedicated lightweight BEAM receiver joined to OTP `pg` group `beamflare.events`
    this.receiverPid = RawProcess.spawn(() => {
      try {
        RawCluster.pgJoin(EVENTS_PG_GROUP)
      } catch {}
      while (true) {
        const msg = RawProcess.receive<unknown>()
        if (msg === MAILBOX_STOP) break
        if (typeof msg === "object" && msg !== null && (msg as any).__bf_ev === true) {
          const ev = (msg as any).event as BeamflareEvent
          const trace = (msg as any).trace as CloudflareTraceItem | undefined
          queueMicrotask(() => {
            this.ingest(ev, trace)
          })
        }
      }
      try {
        RawCluster.pgLeave(EVENTS_PG_GROUP)
      } catch {}
    })
  }

  emit(
    kind: BeamflareEventKind,
    summary: string,
    data: Record<string, unknown>,
    trace?: CloudflareTraceItem
  ): BeamflareEvent {
    const event: BeamflareEvent = {
      id: `${this.selfNode}:${crypto.randomBytes(6).toString("hex")}`,
      kind,
      timestamp: Date.now(),
      node: this.selfNode,
      summary,
      data
    }
    this.ingest(event, trace)

    // Fan out across all peer BEAM nodes via distributed OTP `pg`
    try {
      RawCluster.pgBroadcast(EVENTS_PG_GROUP, {
        __bf_ev: true,
        event,
        ...(trace ? { trace } : {})
      })
    } catch {}

    return event
  }

  private ingest(event: BeamflareEvent, trace?: CloudflareTraceItem): void {
    if (this.closed) return
    if (this.seenIds.has(event.id)) return
    this.seenIds.add(event.id)
    if (this.seenIds.size > MAX_BUFFER * 3) {
      const oldest = this.seenIds.values().next().value
      if (oldest !== undefined) this.seenIds.delete(oldest)
    }

    this.buffer.push(event)
    if (this.buffer.length > MAX_BUFFER) {
      this.buffer.shift()
    }

    for (const cb of this.subscribers) {
      try {
        cb(event)
      } catch {}
    }

    if (trace) {
      for (const cb of this.traceSubscribers) {
        try {
          cb(trace)
        } catch {}
      }
    }
  }

  recent(limit = 100): ReadonlyArray<BeamflareEvent> {
    return this.buffer.slice(-limit)
  }

  subscribe(cb: EventSubscriber): () => void {
    this.subscribers.add(cb)
    return () => {
      this.subscribers.delete(cb)
    }
  }

  subscribeTraces(cb: TraceSubscriber): () => void {
    this.traceSubscribers.add(cb)
    return () => {
      this.traceSubscribers.delete(cb)
    }
  }

  close(): void {
    if (this.closed) return
    this.closed = true
    this.subscribers.clear()
    this.traceSubscribers.clear()
    try {
      if (RawProcess.alive(this.receiverPid)) {
        RawProcess.send(this.receiverPid, MAILBOX_STOP)
      }
    } catch {}
  }
}
