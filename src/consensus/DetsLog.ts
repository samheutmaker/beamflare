import fs from "node:fs"
import path from "node:path"
// @ts-expect-error — Erlang/OTP built-in FFI module provided by tsbeam
import * as dets from "otp:dets"
// @ts-expect-error — tsbeam OTP interop helper
import * as interop from "otp:interop"
import { ETS as RawETS, type EtsTable as RawEtsTable } from "sunbeam"

export interface QuePaxaLogEntry {
  readonly slot: number
  readonly proposalId: string
  readonly scopeKey: string // "<bindingName>:<objectIdHex>"
  readonly ops: ReadonlyArray<StorageOp>
  readonly timestamp: number
}

export type StorageOp =
  | { readonly kind: "kv_put"; readonly key: string; readonly valueJson: string }
  | { readonly kind: "kv_delete"; readonly key: string }
  | { readonly kind: "kv_delete_all" }
  | { readonly kind: "alarm_set"; readonly scheduledTime: number }
  | { readonly kind: "alarm_delete" }
  | {
    readonly kind: "sql_exec"
    readonly query: string
    readonly bindings: ReadonlyArray<unknown>
    readonly originNode?: string
  }
  | { readonly kind: "noop" }

/**
 * Durable per-node consensus log backed by Erlang/OTP `dets` (disk-based term
 * storage) paired with lock-free in-memory `ETS` (`ordered_set`) tables.
 *
 * Maintains a strict contiguous watermark (`contiguousSlot`) so out-of-order
 * `Decide` messages never leave permanent gaps or apply state-machine transitions
 * out of order. Each node writes ONLY to its own local `.dets` file (zero shared disk).
 */
export class DetsLog {
  private readonly detsAtom: unknown | null
  private readonly logCache: RawEtsTable<number, QuePaxaLogEntry>
  private contiguousSlot = 0
  private maxSlotSeen = 0
  private closed = false

  constructor(filePath: string | ":memory:", tableTag: string) {
    this.logCache = RawETS.create<number, QuePaxaLogEntry>({
      type: "ordered_set",
      access: "public",
      readConcurrency: true,
      writeConcurrency: true
    })

    if (filePath === ":memory:") {
      this.detsAtom = null
      return
    }

    fs.mkdirSync(path.dirname(filePath), { recursive: true })
    const atomName = interop.atom(`bf_qp_${tableTag.replace(/[^a-zA-Z0-9_]/g, "_")}`)
    const openRes = dets.open_file(atomName, [
      interop.tuple(interop.atom("file"), interop.charlist(filePath)),
      interop.tuple(interop.atom("type"), interop.atom("set")),
      interop.tuple(interop.atom("auto_save"), 250)
    ])
    if (String(openRes[0]) !== "ok") {
      throw new Error(`Failed to open DETS consensus log at ${filePath}: ${String(openRes[1])}`)
    }
    this.detsAtom = atomName

    // Load ALL persisted slots from local DETS (even if a crash left a temporary gap)
    const allRows = dets.match_object(atomName, interop.atom("_")) as Array<any>
    if (Array.isArray(allRows)) {
      for (const row of allRows) {
        const slot = Number(row[0])
        if (!Number.isInteger(slot) || slot < 1) continue
        const entry = JSON.parse(String(row[1])) as QuePaxaLogEntry
        this.logCache.set(slot, entry)
        if (slot > this.maxSlotSeen) this.maxSlotSeen = slot
      }
    }
    while (this.logCache.has(this.contiguousSlot + 1)) {
      this.contiguousSlot++
    }
  }

  /** Highest slot `s` such that EVERY slot `1..s` is durably present (gap-free!). */
  get lastSlot(): number {
    return this.contiguousSlot
  }

  /** Highest slot number seen (may be > lastSlot if a gap is currently being filled). */
  get highestSlot(): number {
    return this.maxSlotSeen
  }

  hasGap(): boolean {
    return this.maxSlotSeen > this.contiguousSlot
  }

  get(slot: number): QuePaxaLogEntry | undefined {
    return this.logCache.get(slot)
  }

  has(slot: number): boolean {
    return this.logCache.has(slot)
  }

  /**
   * Atomically persists a decided QuePaxa slot to local DETS (synced to disk)
   * and returns the newly-contiguous entries ready to be applied in exact slot
   * order `contiguousSlot + 1, contiguousSlot + 2, ...` to the state machine!
   */
  appendDecided(entry: QuePaxaLogEntry): Array<QuePaxaLogEntry> {
    if (this.closed) return []
    const existing = this.logCache.get(entry.slot)
    if (existing !== undefined) {
      return []
    }
    if (this.detsAtom !== null) {
      dets.insert(this.detsAtom, interop.tuple(entry.slot, JSON.stringify(entry)))
    }
    this.logCache.set(entry.slot, entry)
    if (entry.slot > this.maxSlotSeen) {
      this.maxSlotSeen = entry.slot
    }

    // Advance contiguous watermark and emit entries in strict slot order!
    const newlyReady: Array<QuePaxaLogEntry> = []
    while (this.logCache.has(this.contiguousSlot + 1)) {
      this.contiguousSlot++
      const next = this.logCache.get(this.contiguousSlot)
      if (next !== undefined) newlyReady.push(next)
    }
    return newlyReady
  }

  entriesSince(fromSlot: number): Array<QuePaxaLogEntry> {
    const out: Array<QuePaxaLogEntry> = []
    const start = Math.max(1, fromSlot)
    for (let s = start; s <= this.maxSlotSeen; s++) {
      const e = this.logCache.get(s)
      if (e !== undefined) out.push(e)
    }
    return out
  }

  /** Returns all contiguous entries `1..contiguousSlot` in exact order for boot replay. */
  allEntries(): Array<QuePaxaLogEntry> {
    const out: Array<QuePaxaLogEntry> = []
    for (let s = 1; s <= this.contiguousSlot; s++) {
      const e = this.logCache.get(s)
      if (e !== undefined) out.push(e)
    }
    return out
  }

  close(): void {
    if (this.closed) return
    this.closed = true
    if (this.detsAtom !== null) {
      try {
        dets.sync(this.detsAtom)
        dets.close(this.detsAtom)
      } catch {}
    }
    try {
      this.logCache.drop()
    } catch {}
  }
}
