import fs from "node:fs"
import path from "node:path"
// @ts-expect-error — Erlang/OTP built-in FFI module provided by tsbeam
import * as dets from "otp:dets"
// @ts-expect-error — tsbeam OTP interop helper
import * as interop from "otp:interop"
import { ETS as RawETS, type EtsTable as RawEtsTable } from "tsbeam"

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
  | { readonly kind: "sql_exec"; readonly query: string; readonly bindings: ReadonlyArray<unknown>; readonly originNode?: string }
  | { readonly kind: "noop" }

/**
 * Durable per-node consensus log backed by Erlang/OTP `dets` (disk-based term
 * storage) paired with lock-free in-memory `ETS` (`ordered_set`) tables.
 *
 * Each node writes ONLY to its own local `.dets` file — zero shared disk!
 */
export class DetsLog {
  private readonly detsAtom: unknown | null
  private readonly logCache: RawEtsTable<number, QuePaxaLogEntry>
  private highestSlot = 0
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
      interop.tuple(interop.atom("auto_save"), 1000)
    ])
    if (String(openRes[0]) !== "ok") {
      throw new Error(`Failed to open DETS consensus log at ${filePath}: ${String(openRes[1])}`)
    }
    this.detsAtom = atomName

    // Replay all persisted decided slots from local DETS into hot ETS cache
    let slot = 1
    while (true) {
      const found = dets.lookup(atomName, slot) as Array<any>
      if (!found || found.length === 0) break
      const rawJson = String(found[0][1])
      const entry = JSON.parse(rawJson) as QuePaxaLogEntry
      this.logCache.set(slot, entry)
      this.highestSlot = slot
      slot++
    }
  }

  get lastSlot(): number {
    return this.highestSlot
  }

  get(slot: number): QuePaxaLogEntry | undefined {
    return this.logCache.get(slot)
  }

  has(slot: number): boolean {
    return this.logCache.has(slot)
  }

  /**
   * Atomically persists a decided QuePaxa slot to local DETS (synced to disk)
   * and inserts it into the hot ETS ordered_set. Idempotent for duplicate decides.
   */
  appendDecided(entry: QuePaxaLogEntry): boolean {
    if (this.closed) return false
    const existing = this.logCache.get(entry.slot)
    if (existing !== undefined) {
      return false
    }
    if (this.detsAtom !== null) {
      dets.insert(this.detsAtom, interop.tuple(entry.slot, JSON.stringify(entry)))
      dets.sync(this.detsAtom)
    }
    this.logCache.set(entry.slot, entry)
    if (entry.slot > this.highestSlot) {
      this.highestSlot = entry.slot
    }
    return true
  }

  entriesSince(fromSlot: number): Array<QuePaxaLogEntry> {
    const out: Array<QuePaxaLogEntry> = []
    for (let s = Math.max(1, fromSlot); s <= this.highestSlot; s++) {
      const e = this.logCache.get(s)
      if (e !== undefined) out.push(e)
    }
    return out
  }

  allEntries(): Array<QuePaxaLogEntry> {
    return this.entriesSince(1)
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
