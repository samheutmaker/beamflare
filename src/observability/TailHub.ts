import crypto from "node:crypto"
import { Cluster as RawCluster, Process as RawProcess } from "sunbeam"

export const TAIL_PG_GROUP = "beamflare.tail.events"

export interface BeamflareTailEvent {
  readonly id: string
  readonly kind: "http" | "quepaxa" | "deploy" | "do_spawn" | "error"
  readonly node: string
  readonly timestamp: number
  readonly scriptName: string
  // HTTP fields
  readonly method?: string
  readonly url?: string
  readonly status?: number
  readonly durationMs?: number
  readonly outcome?: "ok" | "exception"
  readonly logs?: ReadonlyArray<{ readonly level: string; readonly message: ReadonlyArray<unknown>; readonly timestamp: number }>
  readonly exceptions?: ReadonlyArray<{ readonly name: string; readonly message: string; readonly timestamp: number }>
  // QuePaxa fields
  readonly slot?: number
  readonly decidedPhase?: 0 | 2
  readonly rounds?: number
  readonly scopeKey?: string
  readonly opCount?: number
  // Deploy / DO fields
  readonly version?: number
  readonly beamCount?: number
  readonly bindingName?: string
  readonly objectId?: string
  readonly message?: string
}

export interface TailSubscriber {
  readonly id: string
  readonly format: "trace-v1" | "dashboard"
  readonly scriptName?: string
  readonly send: (jsonText: string) => void
  readonly close?: () => void
}

/**
 * Formats a Beamflare event into Cloudflare's official `wrangler tail`
 * `trace-v1` WebSocket payload format.
 */
export const toWranglerTraceV1 = (ev: BeamflareTailEvent): string => {
  const logs: Array<{ readonly level: string; readonly message: ReadonlyArray<unknown>; readonly timestamp: number }> = [
    ...(ev.logs ?? [])
  ]

  if (ev.kind === "quepaxa") {
    logs.push({
      level: "log",
      message: [
        `[QuePaxa] slot=${ev.slot} phase=${ev.decidedPhase === 0 ? "0 (1-RTT fast)" : "2 (3-RTT leaderless)"} rounds=${ev.rounds} scope=${ev.scopeKey} ops=${ev.opCount} node=${ev.node}`
      ],
      timestamp: ev.timestamp
    })
  } else if (ev.kind === "deploy") {
    logs.push({
      level: "log",
      message: [
        `[Deploy] script=${ev.scriptName} v${ev.version} compiled=${ev.beamCount} .beam module(s) node=${ev.node}`
      ],
      timestamp: ev.timestamp
    })
  } else if (ev.kind === "do_spawn") {
    logs.push({
      level: "log",
      message: [`[DO Spawn] ${ev.bindingName}:${ev.objectId} on ${ev.node}`],
      timestamp: ev.timestamp
    })
  }

  const trace = {
    outcome: ev.outcome ?? (ev.kind === "error" ? "exception" : "ok"),
    scriptName: ev.scriptName,
    exceptions: ev.exceptions ?? [],
    logs,
    eventTimestamp: ev.timestamp,
    event: {
      request: {
        url: ev.url ?? `http://${ev.node}/__beamflare/${ev.kind}`,
        method: ev.method ?? (ev.kind === "http" ? "GET" : ev.kind.toUpperCase()),
        headers: {
          "x-beamflare-node": ev.node
        }
      },
      response: ev.status !== undefined ? { status: ev.status } : undefined
    }
  }
  return JSON.stringify(trace)
}

const TAIL_STOP = "__beamflare_tail_stop__"

/**
 * Cluster-wide real-time event & `wrangler tail` streaming hub.
 *
 * Uses Erlang/OTP distributed `pg` (`Cluster.pgJoin` / `Cluster.pgBroadcast`)
 * so every BEAM node automatically receives live HTTP, QuePaxa, DO, and Deploy
 * events emitted on ANY node in the cluster.
 */
export class TailHub {
  private readonly selfNode: string
  private readonly subscribers = new Map<string, TailSubscriber>()
  private readonly activeTails = new Map<string, { readonly scriptName: string; readonly createdAt: number }>()
  private readonly history: Array<BeamflareTailEvent> = []
  private readonly maxHistory = 120
  private receiverPid: any = null
  private closed = false

  constructor(selfNode: string) {
    this.selfNode = selfNode
    this.startPgListener()
  }

  private startPgListener(): void {
    try {
      const pid = RawProcess.spawn(() => {
        while (true) {
          const msg = RawProcess.receive<unknown>()
          if (msg === TAIL_STOP) break
          if (typeof msg === "object" && msg !== null && "kind" in (msg as any)) {
            queueMicrotask(() => {
              this.deliverLocal(msg as BeamflareTailEvent)
            })
          }
        }
      })
      this.receiverPid = pid
      RawCluster.pgJoin(TAIL_PG_GROUP, pid)
    } catch {
      // Fallback: local-only delivery if pg unavailable
    }
  }

  registerTailSession(scriptName: string): { readonly id: string; readonly expiresAt: string } {
    const id = `tail_${crypto.randomBytes(6).toString("hex")}`
    this.activeTails.set(id, { scriptName, createdAt: Date.now() })
    return {
      id,
      expiresAt: new Date(Date.now() + 60 * 60 * 1000).toISOString()
    }
  }

  removeTailSession(id: string): void {
    this.activeTails.delete(id)
    const sub = this.subscribers.get(id)
    if (sub) {
      this.subscribers.delete(id)
      try {
        sub.close?.()
      } catch {}
    }
  }

  getTailSession(id: string): { readonly scriptName: string; readonly createdAt: number } | undefined {
    return this.activeTails.get(id)
  }

  subscribe(sub: TailSubscriber): () => void {
    this.subscribers.set(sub.id, sub)
    // Send recent history immediately to dashboard viewers
    if (sub.format === "dashboard") {
      for (const ev of this.history.slice(-40)) {
        try {
          sub.send(JSON.stringify(ev))
        } catch {}
      }
    }
    return () => {
      this.subscribers.delete(sub.id)
    }
  }

  getHistory(): ReadonlyArray<BeamflareTailEvent> {
    return [...this.history]
  }

  /**
   * Publishes an event to ALL nodes in the BEAM cluster via distributed `pg`.
   */
  emit(partial: Omit<BeamflareTailEvent, "id" | "node" | "timestamp"> & { readonly timestamp?: number }): void {
    if (this.closed) return
    const event: BeamflareTailEvent = {
      id: crypto.randomBytes(6).toString("hex"),
      node: this.selfNode,
      timestamp: partial.timestamp ?? Date.now(),
      ...partial
    }
    if (this.receiverPid !== null) {
      try {
        RawCluster.pgBroadcast(TAIL_PG_GROUP, event)
        return
      } catch {}
    }
    this.deliverLocal(event)
  }

  private deliverLocal(event: BeamflareTailEvent): void {
    if (this.closed) return
    this.history.push(event)
    if (this.history.length > this.maxHistory) {
      this.history.shift()
    }
    for (const [id, sub] of [...this.subscribers.entries()]) {
      try {
        if (sub.format === "trace-v1") {
          if (sub.scriptName && event.scriptName !== sub.scriptName && event.scriptName !== "beamflare") {
            continue
          }
          sub.send(toWranglerTraceV1(event))
        } else {
          sub.send(JSON.stringify(event))
        }
      } catch {
        this.subscribers.delete(id)
      }
    }
  }

  close(): void {
    this.closed = true
    if (this.receiverPid !== null) {
      try {
        RawCluster.pgLeave(TAIL_PG_GROUP, this.receiverPid)
      } catch {}
      try {
        if (RawProcess.alive(this.receiverPid)) {
          RawProcess.send(this.receiverPid, TAIL_STOP)
        }
      } catch {}
      this.receiverPid = null
    }
    for (const sub of this.subscribers.values()) {
      try {
        sub.close?.()
      } catch {}
    }
    this.subscribers.clear()
  }
}
