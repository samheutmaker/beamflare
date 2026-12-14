import { Cluster as RawCluster, Process as RawProcess } from "sunbeam"

export const EVENTS_PG_GROUP = "beamflare.events"
export const EVENTS_WATCHERS_PG_GROUP = "beamflare.events.watchers"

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
const MAILBOX_WATCH_JOIN = "__bf_watch_join__"
const MAILBOX_WATCH_LEAVE = "__bf_watch_leave__"

/**
 * High-throughput cluster-wide live observability event bus backed by Erlang/OTP `pg`.
 *
 * - Zero overhead on the HTTP hot path when no dashboard or `wrangler tail` clients
 *   are subscribed anywhere in the cluster (`hasActiveWatchers() === false`).
 * - Whenever any dashboard WS or `wrangler tail` connects on any node, that node's
 *   receiver joins `beamflare.events.watchers`, and events/traces stream live across
 *   all BEAM peers without self-delivery loopback overhead.
 */
export class BeamflareEventBus {
  private readonly selfNode: string
  private readonly buffer: Array<BeamflareEvent> = []
  private readonly subscribers = new Set<EventSubscriber>()
  private readonly traceSubscribers = new Set<TraceSubscriber>()
  private readonly receiverPid: any
  private seq = 0
  private closed = false
  private watcherJoined = false
  private cachedWatchers: ReadonlyArray<unknown> = []
  private watchersCheckedAt = 0

  constructor(selfNode: string) {
    this.selfNode = selfNode

    this.receiverPid = RawProcess.spawn(() => {
      try {
        RawCluster.pgJoin(EVENTS_PG_GROUP)
      } catch {}
      while (true) {
        const msg = RawProcess.receive<unknown>()
        if (msg === MAILBOX_STOP) break
        if (msg === MAILBOX_WATCH_JOIN) {
          try {
            RawCluster.pgJoin(EVENTS_WATCHERS_PG_GROUP)
          } catch {}
          continue
        }
        if (msg === MAILBOX_WATCH_LEAVE) {
          try {
            RawCluster.pgLeave(EVENTS_WATCHERS_PG_GROUP)
          } catch {}
          continue
        }
        if (typeof msg === "object" && msg !== null && (msg as any).__bf_ev === true) {
          const ev = (msg as any).event as BeamflareEvent
          const trace = (msg as any).trace as CloudflareTraceItem | undefined
          queueMicrotask(() => {
            this.ingest(ev, trace)
          })
        }
      }
      try {
        RawCluster.pgLeave(EVENTS_WATCHERS_PG_GROUP)
      } catch {}
      try {
        RawCluster.pgLeave(EVENTS_PG_GROUP)
      } catch {}
    })
  }

  private refreshWatchers(now: number): ReadonlyArray<unknown> {
    if (now - this.watchersCheckedAt >= 20) {
      this.watchersCheckedAt = now
      try {
        this.cachedWatchers = RawCluster.pgMembers(EVENTS_WATCHERS_PG_GROUP) ?? []
      } catch {
        this.cachedWatchers = []
      }
    }
    return this.cachedWatchers
  }

  /**
   * O(1) hot-path guard: returns `true` iff at least one dashboard WS or `wrangler tail`
   * subscriber is active on ANY node in the cluster.
   */
  hasActiveWatchers(): boolean {
    if (this.closed) return false
    if (this.subscribers.size > 0 || this.traceSubscribers.size > 0) return true
    return this.refreshWatchers(Date.now()).length > 0
  }

  emit(
    kind: BeamflareEventKind,
    summary: string,
    data: Record<string, unknown>,
    trace?: CloudflareTraceItem
  ): BeamflareEvent {
    const now = Date.now()
    const event: BeamflareEvent = {
      id: `${this.selfNode}:${++this.seq}`,
      kind,
      timestamp: now,
      node: this.selfNode,
      summary,
      data
    }
    this.ingest(event, trace)

    // Only fan out to remote watcher PIDs (zero self-loopback, zero traffic when no watchers!)
    const watchers = this.refreshWatchers(now)
    if (watchers.length > 0) {
      const payload = trace ? { __bf_ev: true, event, trace } : { __bf_ev: true, event }
      for (let i = 0; i < watchers.length; i++) {
        const pid = watchers[i]
        if (pid === this.receiverPid) continue
        try {
          RawProcess.send(pid as any, payload)
        } catch {}
      }
    }

    return event
  }

  private ingest(event: BeamflareEvent, trace?: CloudflareTraceItem): void {
    if (this.closed) return
    this.buffer.push(event)
    if (this.buffer.length > MAX_BUFFER) {
      this.buffer.shift()
    }

    if (this.subscribers.size > 0) {
      for (const cb of this.subscribers) {
        try {
          cb(event)
        } catch {}
      }
    }

    if (trace && this.traceSubscribers.size > 0) {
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

  private syncWatcherMembership(): void {
    const need = this.subscribers.size > 0 || this.traceSubscribers.size > 0
    if (need && !this.watcherJoined) {
      this.watcherJoined = true
      try {
        RawProcess.send(this.receiverPid, MAILBOX_WATCH_JOIN)
      } catch {}
    } else if (!need && this.watcherJoined) {
      this.watcherJoined = false
      try {
        RawProcess.send(this.receiverPid, MAILBOX_WATCH_LEAVE)
      } catch {}
    }
  }

  subscribe(cb: EventSubscriber): () => void {
    this.subscribers.add(cb)
    this.syncWatcherMembership()
    return () => {
      this.subscribers.delete(cb)
      this.syncWatcherMembership()
    }
  }

  subscribeTraces(cb: TraceSubscriber): () => void {
    this.traceSubscribers.add(cb)
    this.syncWatcherMembership()
    return () => {
      this.traceSubscribers.delete(cb)
      this.syncWatcherMembership()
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
