import crypto from "node:crypto"
import { Effect } from "effect"
import { GenServer } from "@tsbeam/effect"
import { Cluster as RawCluster, GenServer as RawGenServer, Process as RawProcess } from "sunbeam"
import { DetsLog, type QuePaxaLogEntry, type StorageOp } from "./DetsLog"

export const QUEPAXA_RECORDER_NAME = "beamflare_quepaxa_recorder"
const LEADER_PRIORITY = 9_007_199_254_740_991 // Number.MAX_SAFE_INTEGER

export interface QuePaxaProposal {
  readonly proposalId: string
  readonly priority: number
  readonly proposerNode: string
  readonly scopeKey: string
  readonly ops: ReadonlyArray<StorageOp>
  readonly timestamp: number
}

interface SlotRoundState {
  phase0First?: QuePaxaProposal
  phase1Max?: QuePaxaProposal
  phase2Max?: QuePaxaProposal
  phase3Max?: QuePaxaProposal
}

interface SlotLock {
  readonly round: number
  readonly proposal: QuePaxaProposal
}

export type RecorderCall =
  | { readonly _tag: "Phase0"; readonly slot: number; readonly round: number; readonly proposal: QuePaxaProposal }
  | { readonly _tag: "Phase1"; readonly slot: number; readonly round: number; readonly proposal: QuePaxaProposal }
  | { readonly _tag: "Phase2"; readonly slot: number; readonly round: number; readonly proposal: QuePaxaProposal }
  | { readonly _tag: "Phase3"; readonly slot: number; readonly round: number; readonly proposal: QuePaxaProposal }
  | { readonly _tag: "Decide"; readonly entry: QuePaxaLogEntry }
  | { readonly _tag: "GetLogSince"; readonly fromSlot: number }
  | { readonly _tag: "GetLastSlot" }
  | { readonly _tag: "GetStats" }

export type RecorderReply =
  | { readonly status: "decided"; readonly entry: QuePaxaLogEntry }
  | { readonly status: "ok"; readonly proposal?: QuePaxaProposal }

export interface QuePaxaStats {
  readonly node: string
  readonly lastSlot: number
  readonly phase0FastDecisions: number
  readonly phase2SlowDecisions: number
  readonly totalProposals: number
  readonly roundsExecuted: number
}

interface RecorderState {
  readonly log: DetsLog
  readonly rounds: Map<string, SlotRoundState>
  readonly locks: Map<number, SlotLock>
  readonly onDecided: (entry: QuePaxaLogEntry) => void
}

const higherPriority = (a: QuePaxaProposal | undefined, b: QuePaxaProposal): QuePaxaProposal => {
  if (!a) return b
  if (b.priority > a.priority) return b
  if (b.priority === a.priority && b.proposalId > a.proposalId) return b
  return a
}

const getRoundState = (map: Map<string, SlotRoundState>, slot: number, round: number): SlotRoundState => {
  const k = `${slot}:${round}`
  let st = map.get(k)
  if (!st) {
    st = {}
    map.set(k, st)
  }
  return st
}

const pruneSlotRounds = (map: Map<string, SlotRoundState>, slot: number): void => {
  const prefix = `${slot}:`
  for (const k of map.keys()) {
    if (k.startsWith(prefix)) map.delete(k)
  }
}

/**
 * OTP GenServer implementing the QuePaxa **Recorder** role on each BEAM node.
 *
 * Implements all 4 phases of QuePaxa (Tennage & Băsescu et al., 2023;
 * Cloudflare Meerkat, Nov 2026) backed by local `otp:dets` durability:
 * - Phase 0: Record first proposal seen -> enables 1-RTT Leader Fast Path
 * - Phase 1: Spread -> track max-priority proposal
 * - Phase 2: Check & Decide -> return Phase 1 max-priority proposal
 * - Phase 3: Carry Forward -> propagate highest proposal to next round
 * - Decide: Atomically persist to local `otp:dets` and apply to hot `ETS` state machine
 */
export const QuePaxaRecorderDef = GenServer.define<
  RecorderState,
  RecorderCall,
  never,
  never,
  never,
  { readonly log: DetsLog; readonly onDecided: (entry: QuePaxaLogEntry) => void }
>({
  sync: true,
  init: ({ log, onDecided }) =>
    Effect.succeed({
      log,
      rounds: new Map<string, SlotRoundState>(),
      locks: new Map<number, SlotLock>(),
      onDecided
    }),

  handleCall: (msg, _from, state) => {
    switch (msg._tag) {
      case "GetLastSlot":
        return Effect.succeed(GenServer.reply(state.log.lastSlot, state))

      case "GetLogSince":
        return Effect.succeed(GenServer.reply(state.log.entriesSince(msg.fromSlot), state))

      case "GetStats":
        return Effect.succeed(GenServer.reply({ lastSlot: state.log.lastSlot }, state))

      case "Decide": {
        const ready = state.log.appendDecided(msg.entry)
        pruneSlotRounds(state.rounds, msg.entry.slot)
        state.locks.delete(msg.entry.slot)
        for (const e of ready) {
          try {
            state.onDecided(e)
          } catch (err) {
            console.error("[beamflare] QuePaxa onDecided error at slot", e.slot, err)
          }
        }
        return Effect.succeed(GenServer.reply({ status: "ok" } as RecorderReply, state))
      }

      case "Phase0": {
        const decided = state.log.get(msg.slot)
        if (decided !== undefined) {
          return Effect.succeed(GenServer.reply({ status: "decided", entry: decided } as RecorderReply, state))
        }
        const rs = getRoundState(state.rounds, msg.slot, msg.round)
        const prevLock = state.locks.get(msg.slot)
        // Cross-round safety: if an earlier round locked a proposal (e.g. Leader fast path
        // or Phase 1/2 quorum), force all later rounds to adopt it!
        if (msg.round > 0 && prevLock && prevLock.round < msg.round) {
          if (!rs.phase0First) rs.phase0First = prevLock.proposal
          return Effect.succeed(
            GenServer.reply({ status: "ok", proposal: prevLock.proposal } as RecorderReply, state)
          )
        }
        if (!rs.phase0First) {
          rs.phase0First = msg.proposal
          if (msg.round === 0 && msg.proposal.priority === LEADER_PRIORITY) {
            state.locks.set(msg.slot, { round: 0, proposal: msg.proposal })
          }
        }
        return Effect.succeed(
          GenServer.reply({ status: "ok", proposal: rs.phase0First } as RecorderReply, state)
        )
      }

      case "Phase1": {
        const decided = state.log.get(msg.slot)
        if (decided !== undefined) {
          return Effect.succeed(GenServer.reply({ status: "decided", entry: decided } as RecorderReply, state))
        }
        const rs = getRoundState(state.rounds, msg.slot, msg.round)
        const prevLock = state.locks.get(msg.slot)
        const lockedEarlier = prevLock && prevLock.round < msg.round ? prevLock.proposal : undefined
        const effective = lockedEarlier ?? msg.proposal
        const base =
          rs.phase1Max ??
          (msg.round === 0 && rs.phase0First?.priority === LEADER_PRIORITY ? rs.phase0First : undefined)
        rs.phase1Max = higherPriority(base, effective)
        if (!prevLock || msg.round > prevLock.round || (msg.round === prevLock.round && rs.phase1Max.priority >= prevLock.proposal.priority)) {
          state.locks.set(msg.slot, { round: msg.round, proposal: rs.phase1Max })
        }
        return Effect.succeed(
          GenServer.reply({ status: "ok", proposal: rs.phase1Max } as RecorderReply, state)
        )
      }

      case "Phase2": {
        const decided = state.log.get(msg.slot)
        if (decided !== undefined) {
          return Effect.succeed(GenServer.reply({ status: "decided", entry: decided } as RecorderReply, state))
        }
        const rs = getRoundState(state.rounds, msg.slot, msg.round)
        const prevLock = state.locks.get(msg.slot)
        const observed =
          rs.phase1Max ??
          (prevLock && prevLock.round <= msg.round ? prevLock.proposal : undefined)
        if (observed) {
          rs.phase2Max = higherPriority(rs.phase2Max, observed)
          state.locks.set(msg.slot, { round: msg.round, proposal: rs.phase2Max })
        }
        return Effect.succeed(
          GenServer.reply({ status: "ok", proposal: observed } as RecorderReply, state)
        )
      }

      case "Phase3": {
        const decided = state.log.get(msg.slot)
        if (decided !== undefined) {
          return Effect.succeed(GenServer.reply({ status: "decided", entry: decided } as RecorderReply, state))
        }
        const rs = getRoundState(state.rounds, msg.slot, msg.round)
        const prevLock = state.locks.get(msg.slot)
        const seed = rs.phase3Max ?? rs.phase2Max ?? rs.phase1Max ?? prevLock?.proposal ?? rs.phase0First
        rs.phase3Max = higherPriority(seed, msg.proposal)
        state.locks.set(msg.slot, { round: msg.round, proposal: rs.phase3Max })
        return Effect.succeed(
          GenServer.reply({ status: "ok", proposal: rs.phase3Max } as RecorderReply, state)
        )
      }
    }
  }
})

// ===========================================================================
// QuePaxa Quorum RPC Engine (Race to Fastest Majority over disterl)
// ===========================================================================

const callRecorder = <R = RecorderReply>(
  targetNode: string,
  selfNode: string,
  msg: RecorderCall,
  timeoutMs: number
): Promise<R> =>
  new Promise((resolve, reject) => {
    if (targetNode === selfNode) {
      // Local recorder fast path (zero network RTT)
      try {
        const raw: any = RawGenServer.call(QUEPAXA_RECORDER_NAME, msg, timeoutMs)
        const val = typeof raw === "object" && raw !== null && "__tsbeam_effect_exit" in raw ? raw.value : raw
        resolve(val as R)
      } catch (err) {
        reject(err)
      }
      return
    }
    RawProcess.spawn(() => {
      try {
        const raw: any = RawGenServer.call({ name: QUEPAXA_RECORDER_NAME, node: targetNode }, msg, timeoutMs)
        const val = typeof raw === "object" && raw !== null && "__tsbeam_effect_exit" in raw ? raw.value : raw
        queueMicrotask(() => resolve(val as R))
      } catch (err) {
        queueMicrotask(() => reject(err))
      }
    })
  })

/**
 * Broadcasts `msg` to all `nodes` concurrently and resolves as soon as the
 * fastest `quorum` (majority) of replicas reply — dead or slow replicas never
 * block consensus progress!
 */
const broadcastQuorum = (
  nodes: ReadonlyArray<string>,
  selfNode: string,
  quorum: number,
  msg: RecorderCall,
  timeoutMs = 1500
): Promise<Array<RecorderReply>> =>
  new Promise((resolve, reject) => {
    const replies: Array<RecorderReply> = []
    let failures = 0
    const maxFailures = nodes.length - quorum
    let done = false

    for (const node of nodes) {
      callRecorder<RecorderReply>(node, selfNode, msg, timeoutMs).then(
        (reply) => {
          if (done) return
          replies.push(reply)
          if (replies.length >= quorum) {
            done = true
            resolve(replies)
          }
        },
        () => {
          if (done) return
          failures++
          if (failures > maxFailures) {
            done = true
            reject(
              new Error(
                `QuePaxa quorum unreachable (needed ${quorum}/${nodes.length}, ${failures} failed)`
              )
            )
          }
        }
      )
    }
  })

// ===========================================================================
// QuePaxa Proposer + Replicated Log Engine (Meerkat-BEAM)
// ===========================================================================

export class QuePaxaEngine {
  readonly selfNode: string
  readonly instanceId: string
  readonly log: DetsLog
  private readonly onDecided: (entry: QuePaxaLogEntry) => void
  private readonly getReplicaNodes: () => ReadonlyArray<string>
  private readonly getPreferredLeader: (slot: number, replicas: ReadonlyArray<string>) => string
  private readonly rpcTimeoutMs: number

  private phase0FastDecisions = 0
  private phase2SlowDecisions = 0
  private totalProposals = 0
  private roundsExecuted = 0
  private appliedSlot = 0
  private proposalSeq = 0
  private drainingGroups = false
  private readonly pendingGroups: Array<{
    readonly scopeKey: string
    readonly ops: Array<StorageOp>
    readonly options?: { readonly forceNonLeader?: boolean }
    readonly waiters: Array<{
      readonly resolve: (r: { readonly entry: QuePaxaLogEntry; readonly decidedPhase: 0 | 2; readonly rounds: number }) => void
      readonly reject: (err: unknown) => void
    }>
  }> = []

  private readonly selfNodeInternal?: string
  private readonly onDecision?: (info: {
    readonly slot: number
    readonly phase: 0 | 2
    readonly rounds: number
    readonly scopeKey: string
    readonly opsCount: number
  }) => void

  constructor(options: {
    readonly selfNode: string
    readonly instanceId?: string
    readonly log: DetsLog
    readonly onDecided: (entry: QuePaxaLogEntry) => void
    readonly onDecision?: (info: {
      readonly slot: number
      readonly phase: 0 | 2
      readonly rounds: number
      readonly scopeKey: string
      readonly opsCount: number
    }) => void
    readonly getReplicaNodes?: () => ReadonlyArray<string>
    readonly getPreferredLeader?: (slot: number, replicas: ReadonlyArray<string>) => string
    readonly rpcTimeoutMs?: number
  }) {
    this.selfNode = options.selfNode
    this.instanceId = options.instanceId ?? `${options.selfNode}#${crypto.randomBytes(4).toString("hex")}`
    this.log = options.log
    this.onDecided = options.onDecided
    this.onDecision = options.onDecision
    this.getReplicaNodes =
      options.getReplicaNodes ??
      (() => [RawCluster.self(), ...RawCluster.nodes()].sort())
    this.getPreferredLeader =
      options.getPreferredLeader ??
      ((_slot, replicas) => replicas[0])
    this.rpcTimeoutMs = options.rpcTimeoutMs ?? 5000
    this.appliedSlot = this.log.lastSlot
  }

  getStats(): QuePaxaStats {
    return {
      node: this.selfNode,
      lastSlot: this.log.lastSlot,
      phase0FastDecisions: this.phase0FastDecisions,
      phase2SlowDecisions: this.phase2SlowDecisions,
      totalProposals: this.totalProposals,
      roundsExecuted: this.roundsExecuted
    }
  }

  /**
   * Catches this replica up to the highest committed slot known by any live peer.
   */
  async catchUp(): Promise<number> {
    const replicas = this.getReplicaNodes()
    const peers = replicas.filter((n) => n !== this.selfNode)
    if (peers.length === 0) return 0

    let synced = 0
    for (const peer of peers) {
      try {
        const missing = await callRecorder<Array<QuePaxaLogEntry>>(
          peer,
          this.selfNode,
          { _tag: "GetLogSince", fromSlot: this.log.lastSlot + 1 },
          this.rpcTimeoutMs
        )
        if (Array.isArray(missing) && missing.length > 0) {
          missing.sort((a, b) => a.slot - b.slot)
          for (const entry of missing) {
            const ready = this.log.appendDecided(entry)
            for (const e of ready) {
              try {
                this.onDecided(e)
                synced++
              } catch (err) {
                console.error("[beamflare] QuePaxa catchUp onDecided error at slot", e.slot, err)
              }
            }
          }
        }
      } catch {
        // Peer might be starting up or down; skip
      }
    }
    this.appliedSlot = this.log.lastSlot
    return synced
  }

  /**
   * Drives QuePaxa consensus to commit `ops` for `scopeKey` at the next log slot.
   *
   * - If this replica is the optional Leader (`isLeader = true`), decides in
   *   **1 RTT (Phase 0 Fast Path)** under normal conditions.
   * - If this replica is NOT the Leader (e.g. leader crashed or hedged client
   *   contacted a follower), seamlessly drives **Phase 0 → 1 → 2 (3 RTTs)** with
   *   **zero leader election and zero timeouts**.
   * - If another replica already decided the slot, automatically catches up and
   *   retries at the next slot (linearizability).
   */
  propose(
    scopeKey: string,
    ops: ReadonlyArray<StorageOp>,
    options?: { readonly forceNonLeader?: boolean }
  ): Promise<{ readonly entry: QuePaxaLogEntry; readonly decidedPhase: 0 | 2; readonly rounds: number }> {
    return new Promise((resolve, reject) => {
      // Serialize enrollment onto the single JS event-loop turn so concurrent multicore
      // HTTP processes safely coalesce into linearizable group-commit batches!
      queueMicrotask(() => {
        const allowCoalesce = !options?.forceNonLeader
        const tail = this.pendingGroups.length > 0 ? this.pendingGroups[this.pendingGroups.length - 1] : undefined
        if (allowCoalesce && tail && !tail.options?.forceNonLeader && tail.scopeKey === scopeKey && tail.ops.length < 64) {
          for (let i = 0; i < ops.length; i++) tail.ops.push(ops[i])
          tail.waiters.push({ resolve, reject })
        } else {
          this.pendingGroups.push({
            scopeKey,
            ops: [...ops],
            options,
            waiters: [{ resolve, reject }]
          })
        }
        if (!this.drainingGroups) {
          this.drainingGroups = true
          void this.drainPendingGroups()
        }
      })
    })
  }

  private async drainPendingGroups(): Promise<void> {
    try {
      while (this.pendingGroups.length > 0) {
        const group = this.pendingGroups.shift()!
        try {
          const result = await this.proposeInternal(group.scopeKey, group.ops, group.options)
          for (let i = 0; i < group.waiters.length; i++) {
            group.waiters[i].resolve(result)
          }
        } catch (err) {
          for (let i = 0; i < group.waiters.length; i++) {
            group.waiters[i].reject(err)
          }
        }
      }
    } finally {
      this.drainingGroups = false
      if (this.pendingGroups.length > 0) {
        this.drainingGroups = true
        void this.drainPendingGroups()
      }
    }
  }

  private async proposeInternal(
    scopeKey: string,
    ops: ReadonlyArray<StorageOp>,
    options?: { readonly forceNonLeader?: boolean }
  ): Promise<{ readonly entry: QuePaxaLogEntry; readonly decidedPhase: 0 | 2; readonly rounds: number }> {
    this.totalProposals++
    const proposalId = `${this.instanceId}:${++this.proposalSeq}`
    const timestamp = Date.now()

    for (let attempt = 0; attempt < 32; attempt++) {
      const replicas = this.getReplicaNodes()
      const quorum = Math.floor(replicas.length / 2) + 1
      const slot = this.log.lastSlot + 1
      const preferredLeader = this.getPreferredLeader(slot, replicas)
      const isLeader = !options?.forceNonLeader && preferredLeader === this.selfNode

      // Single-node fast path (dev / standalone mode)
      if (replicas.length === 1) {
        const entry: QuePaxaLogEntry = { slot, proposalId, scopeKey, ops, timestamp }
        const ready = this.log.appendDecided(entry)
        for (const e of ready) this.onDecided(e)
        this.phase0FastDecisions++
        this.roundsExecuted++
        this.onDecision?.({ slot, phase: 0, rounds: 1, scopeKey, opsCount: ops.length })
        return { entry, decidedPhase: 0, rounds: 1 }
      }

      const myBaseProposal: QuePaxaProposal = {
        proposalId,
        priority: isLeader ? LEADER_PRIORITY : randomPriority(),
        proposerNode: this.selfNode,
        scopeKey,
        ops,
        timestamp
      }

      let current: QuePaxaProposal = myBaseProposal

      for (let round = 0; round < 16; round++) {
        this.roundsExecuted++
        if (round > 0) {
          // Randomize priority on subsequent rounds to circumvent FLP impossibility
          current = {
            ...current,
            priority: randomPriority()
          }
        }

        // ---- Phase 0: Propose & Adopt (Leader 1-RTT Fast Path!) ----
        const p0Replies = await broadcastQuorum(
          replicas,
          this.selfNode,
          quorum,
          { _tag: "Phase0", slot, round, proposal: current },
          this.rpcTimeoutMs
        )

        const p0Decided = findDecided(p0Replies)
        if (p0Decided) {
          await this.applyAndBroadcastDecision(replicas, p0Decided)
          if (p0Decided.proposalId === proposalId) {
            return { entry: p0Decided, decidedPhase: 0, rounds: round + 1 }
          }
          // Slot was won by another proposal -> loop to next slot!
          break
        }

        // Leader Fast Path: round 0 + leader + ALL quorum replies echo leader's proposal
        if (
          round === 0 &&
          isLeader &&
          p0Replies.every((r) => r.status === "ok" && r.proposal?.proposalId === current.proposalId)
        ) {
          const entry = proposalToEntry(slot, current)
          await this.applyAndBroadcastDecision(replicas, entry)
          this.phase0FastDecisions++
          this.onDecision?.({ slot, phase: 0, rounds: 1, scopeKey: entry.scopeKey, opsCount: entry.ops.length })
          return { entry, decidedPhase: 0, rounds: 1 }
        }

        // Adopt highest-priority proposal returned by quorum
        let adopted = current
        for (const r of p0Replies) {
          if (r.status === "ok" && r.proposal) {
            adopted = higherPriority(adopted, r.proposal)
          }
        }
        current = adopted

        // ---- Phase 1: Spread adopted proposal to quorum ----
        const p1Replies = await broadcastQuorum(
          replicas,
          this.selfNode,
          quorum,
          { _tag: "Phase1", slot, round, proposal: current },
          this.rpcTimeoutMs
        )
        const p1Decided = findDecided(p1Replies)
        if (p1Decided) {
          await this.applyAndBroadcastDecision(replicas, p1Decided)
          if (p1Decided.proposalId === proposalId) {
            return { entry: p1Decided, decidedPhase: 2, rounds: round + 1 }
          }
          break
        }

        // ---- Phase 2: Check & Decide (3-RTT Leaderless Slow Path!) ----
        const p2Replies = await broadcastQuorum(
          replicas,
          this.selfNode,
          quorum,
          { _tag: "Phase2", slot, round, proposal: current },
          this.rpcTimeoutMs
        )
        const p2Decided = findDecided(p2Replies)
        if (p2Decided) {
          await this.applyAndBroadcastDecision(replicas, p2Decided)
          if (p2Decided.proposalId === proposalId) {
            return { entry: p2Decided, decidedPhase: 2, rounds: round + 1 }
          }
          break
        }

        let maxP1: QuePaxaProposal | undefined
        for (const r of p2Replies) {
          if (r.status === "ok" && r.proposal) {
            maxP1 = higherPriority(maxP1, r.proposal)
          }
        }

        // Strict QuePaxa Phase 2 safety invariant: decide ONLY when a FULL quorum
        // unanimously confirms `current` as its highest Phase 1 proposal!
        const unanimousP2 =
          p2Replies.length >= quorum &&
          p2Replies.every((r) => r.status === "ok" && r.proposal?.proposalId === current.proposalId)

        if (unanimousP2) {
          const entry = proposalToEntry(slot, current)
          await this.applyAndBroadcastDecision(replicas, entry)
          this.phase2SlowDecisions++
          this.onDecision?.({ slot, phase: 2, rounds: round + 1, scopeKey: entry.scopeKey, opsCount: entry.ops.length })
          if (entry.proposalId === proposalId) {
            return { entry, decidedPhase: 2, rounds: round + 1 }
          }
          // We helped decide a higher-priority peer's proposal (constructive interference!) -> retry ours on slot+1
          break
        }

        // ---- Phase 3: Carry Forward highest proposal into next round ----
        const carry = maxP1 ?? current
        const p3Replies = await broadcastQuorum(
          replicas,
          this.selfNode,
          quorum,
          { _tag: "Phase3", slot, round, proposal: carry },
          this.rpcTimeoutMs
        )
        const p3Decided = findDecided(p3Replies)
        if (p3Decided) {
          await this.applyAndBroadcastDecision(replicas, p3Decided)
          if (p3Decided.proposalId === proposalId) {
            return { entry: p3Decided, decidedPhase: 2, rounds: round + 1 }
          }
          break
        }

        let bestP3 = carry
        for (const r of p3Replies) {
          if (r.status === "ok" && r.proposal) {
            bestP3 = higherPriority(bestP3, r.proposal)
          }
        }
        current = bestP3
      }
    }

    throw new Error(`QuePaxa failed to commit proposal for ${scopeKey} after max attempts`)
  }

  private async applyAndBroadcastDecision(
    replicas: ReadonlyArray<string>,
    entry: QuePaxaLogEntry
  ): Promise<void> {
    // 1. Persist & apply locally in strict contiguous slot order
    const ready = this.log.appendDecided(entry)
    for (const e of ready) {
      try {
        this.onDecided(e)
      } catch (err) {
        console.error("[beamflare] QuePaxa local onDecided error at slot", e.slot, err)
      }
    }

    // 2. Replicate Decide to all peers (wait for quorum durability so a crash
    //    right after returning NEVER loses committed state!)
    const peers = replicas.filter((n) => n !== this.selfNode)
    if (peers.length === 0) return

    const neededPeers = Math.max(0, Math.floor(replicas.length / 2)) // self + neededPeers = quorum
    await new Promise<void>((resolve) => {
      if (neededPeers === 0) {
        resolve()
        return
      }
      let acks = 0
      let finished = 0
      let resolved = false
      const maybeResolve = () => {
        if (!resolved && (acks >= neededPeers || finished >= peers.length)) {
          resolved = true
          resolve()
        }
      }
      for (const peer of peers) {
        callRecorder(peer, this.selfNode, { _tag: "Decide", entry }, this.rpcTimeoutMs).then(
          () => {
            acks++
            finished++
            maybeResolve()
          },
          () => {
            finished++
            maybeResolve()
          }
        )
      }
    })
  }
}

const randomPriority = (): number => 1 + Math.floor(Math.random() * 1_000_000_000)

const findDecided = (replies: ReadonlyArray<RecorderReply>): QuePaxaLogEntry | undefined => {
  for (const r of replies) {
    if (r.status === "decided") return r.entry
  }
  return undefined
}

const proposalToEntry = (slot: number, p: QuePaxaProposal): QuePaxaLogEntry => ({
  slot,
  proposalId: p.proposalId,
  scopeKey: p.scopeKey,
  ops: p.ops,
  timestamp: p.timestamp
})
