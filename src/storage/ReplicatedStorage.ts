import { DatabaseSync } from "node:sqlite"
import { ETS as RawETS, type EtsTable as RawEtsTable } from "sunbeam"
import type { QuePaxaEngine } from "../consensus/QuePaxa"
import type { QuePaxaLogEntry, StorageOp } from "../consensus/DetsLog"
import type {
  DurableObjectListOptions,
  DurableObjectStorage,
  DurableObjectTransaction,
  SqlStorage,
  SqlStorageCursor
} from "../types"

// Structured Value Codec (matches SqliteStorage)
const encodeValue = (value: unknown): string =>
  JSON.stringify(value, function(this: any, k: string, v: unknown) {
    const raw = this && typeof this === "object" ? this[k] : v
    if (raw instanceof Date) return { __bf_type: "date", iso: raw.toISOString() }
    if (v instanceof Uint8Array) return { __bf_type: "u8", data: Buffer.from(v).toString("base64") }
    if (v instanceof ArrayBuffer) return { __bf_type: "ab", data: Buffer.from(v).toString("base64") }
    if (v instanceof Map) return { __bf_type: "map", entries: Array.from(v.entries()) }
    if (v instanceof Set) return { __bf_type: "set", values: Array.from(v.values()) }
    if (typeof v === "bigint") return { __bf_type: "bigint", str: v.toString() }
    return v
  })

const decodeValue = <T = unknown>(raw: string): T => {
  if (!raw.includes("__bf_type")) {
    return JSON.parse(raw) as T
  }
  return JSON.parse(raw, (_k, v) => {
    if (typeof v === "object" && v !== null && "__bf_type" in v) {
      switch (v.__bf_type) {
        case "u8": return new Uint8Array(Buffer.from(v.data, "base64"))
        case "ab": {
          const buf = Buffer.from(v.data, "base64")
          return buf.buffer.slice(buf.byteOffset, buf.byteOffset + buf.byteLength)
        }
        case "date": return new Date(v.iso)
        case "map": return new Map(v.entries)
        case "set": return new Set(v.values)
        case "bigint": return BigInt(v.str)
      }
    }
    return v
  }) as T
}

class MemorySqlCursor<T = Record<string, unknown>> implements SqlStorageCursor<T> {
  private readonly rows: Array<T>
  private idx = 0
  readonly columnNames: ReadonlyArray<string>
  readonly rowsRead: number
  readonly rowsWritten: number

  constructor(rows: Array<T>, columnNames: ReadonlyArray<string>, rowsRead: number, rowsWritten: number) {
    this.rows = rows
    this.columnNames = columnNames
    this.rowsRead = rowsRead
    this.rowsWritten = rowsWritten
  }

  toArray(): Array<T> {
    const rest = this.rows.slice(this.idx)
    this.idx = this.rows.length
    return rest
  }

  one(): T {
    if (this.rows.length !== 1) {
      throw new Error(`Expected exactly one row from SQL query, got ${this.rows.length}`)
    }
    this.idx = 1
    return this.rows[0]
  }

  *raw<U extends ReadonlyArray<unknown> = ReadonlyArray<unknown>>(): IterableIterator<U> {
    while (this.idx < this.rows.length) {
      const row = this.rows[this.idx++] as Record<string, unknown>
      yield this.columnNames.map((c) => row[c]) as unknown as U
    }
  }

  next(): IteratorResult<T, void> {
    if (this.idx < this.rows.length) return { value: this.rows[this.idx++], done: false }
    return { value: undefined, done: true }
  }

  [Symbol.iterator](): IterableIterator<T> {
    return this
  }
}

/**
 * Per-Durable-Object State Machine materialized from the QuePaxa consensus log:
 * - Hot KV stored in a BEAM `ETS` (`ordered_set`) -> 0.4µs reads & ordered prefix scans!
 * - Optional SQLite (`:memory:`) state machine for `ctx.storage.sql.exec()` compatibility
 * - Durable storage persisted across replicas in each node's local `otp:dets` log
 *   (ZERO shared disk required!)
 */
export class QuePaxaStateMachine {
  private readonly kvTable: RawEtsTable<string, string>
  private readonly scopeKvIndex = new Map<string, Map<string, string>>()
  private readonly sqlDbs: RawEtsTable<string, DatabaseSync>
  private readonly sqlTables: RawEtsTable<string, ReadonlyArray<string>>
  private readonly alarms: RawEtsTable<string, number>
  private readonly alarmListeners: RawEtsTable<string, (ts: number | null) => void>

  constructor(kvTable?: RawEtsTable<string, string>) {
    this.kvTable =
      kvTable ??
      RawETS.create<string, string>({
        type: "ordered_set",
        access: "public",
        readConcurrency: true,
        writeConcurrency: true
      })
    this.sqlDbs = RawETS.create<string, DatabaseSync>({
      type: "set",
      access: "public",
      readConcurrency: true,
      writeConcurrency: true
    })
    this.sqlTables = RawETS.create<string, ReadonlyArray<string>>({
      type: "set",
      access: "public",
      readConcurrency: true,
      writeConcurrency: true
    })
    this.alarms = RawETS.create<string, number>({
      type: "set",
      access: "public",
      readConcurrency: true,
      writeConcurrency: true
    })
    this.alarmListeners = RawETS.create<string, (ts: number | null) => void>({
      type: "set",
      access: "public",
      readConcurrency: true,
      writeConcurrency: true
    })
  }

  private compositeKey(scopeKey: string, key: string): string {
    return `${scopeKey}\0${key}`
  }

  kvGet(scopeKey: string, key: string): string | undefined {
    return this.kvTable.get(this.compositeKey(scopeKey, key))
  }

  kvHas(scopeKey: string, key: string): boolean {
    return this.kvTable.has(this.compositeKey(scopeKey, key))
  }

  kvSet(scopeKey: string, key: string, valueJson: string): void {
    this.kvTable.set(this.compositeKey(scopeKey, key), valueJson)
    let bucket = this.scopeKvIndex.get(scopeKey)
    if (!bucket) {
      bucket = new Map<string, string>()
      this.scopeKvIndex.set(scopeKey, bucket)
    }
    bucket.set(key, valueJson)
  }

  kvDelete(scopeKey: string, key: string): boolean {
    const bucket = this.scopeKvIndex.get(scopeKey)
    if (bucket) bucket.delete(key)
    return this.kvTable.delete(this.compositeKey(scopeKey, key))
  }

  kvClearScope(scopeKey: string): void {
    const bucket = this.scopeKvIndex.get(scopeKey)
    if (bucket) {
      for (const k of bucket.keys()) {
        this.kvTable.delete(this.compositeKey(scopeKey, k))
      }
      bucket.clear()
      return
    }
    const prefix = `${scopeKey}\0`
    for (const [ck] of this.kvTable.entries()) {
      if (ck.startsWith(prefix)) this.kvTable.delete(ck)
    }
  }

  kvEntries(scopeKey: string): Array<readonly [string, string]> {
    const bucket = this.scopeKvIndex.get(scopeKey)
    if (!bucket || bucket.size === 0) return []
    const out: Array<readonly [string, string]> = []
    for (const [k, v] of bucket.entries()) {
      out.push([k, v])
    }
    if (out.length > 1) {
      out.sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0))
    }
    return out
  }

  getOrCreateSql(scopeKey: string): DatabaseSync {
    let db = this.sqlDbs.get(scopeKey)
    if (!db) {
      db = new DatabaseSync(":memory:")
      this.sqlDbs.set(scopeKey, db)
    }
    return db
  }

  trackSqlQueryTables(scopeKey: string, query: string): void {
    const createRe = /CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?["'`]?([a-zA-Z_][a-zA-Z0-9_]*)["'`]?/gi
    const dropRe = /DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?["'`]?([a-zA-Z_][a-zA-Z0-9_]*)["'`]?/gi
    let list = new Set<string>(this.sqlTables.get(scopeKey) ?? [])
    let changed = false
    let m: RegExpExecArray | null
    while ((m = createRe.exec(query)) !== null) {
      if (!m[1].startsWith("sqlite_") && !m[1].startsWith("__bf_") && !list.has(m[1])) {
        list.add(m[1])
        changed = true
      }
    }
    while ((m = dropRe.exec(query)) !== null) {
      if (list.delete(m[1])) changed = true
    }
    if (changed) {
      this.sqlTables.set(scopeKey, [...list])
    }
  }

  listSqlTables(scopeKey: string): ReadonlyArray<string> {
    return this.sqlTables.get(scopeKey) ?? []
  }

  getAlarm(scopeKey: string): number | null {
    return this.alarms.get(scopeKey) ?? null
  }

  registerAlarmListener(scopeKey: string, cb: (ts: number | null) => void): void {
    this.alarmListeners.set(scopeKey, cb)
  }

  unregisterAlarmListener(scopeKey: string): void {
    this.alarmListeners.delete(scopeKey)
  }

  /**
   * Deterministically applies a committed QuePaxa log entry to the local
   * ETS + in-memory SQLite state machines on every replica.
   */
  applyEntry(entry: QuePaxaLogEntry, skipSqlFromNode?: string): void {
    const scope = entry.scopeKey
    for (const op of entry.ops) {
      switch (op.kind) {
        case "kv_put":
          this.kvSet(scope, op.key, op.valueJson)
          break
        case "kv_delete":
          this.kvDelete(scope, op.key)
          break
        case "kv_delete_all":
          this.kvClearScope(scope)
          this.alarms.delete(scope)
          this.alarmListeners.get(scope)?.(null)
          break
        case "alarm_set":
          this.alarms.set(scope, op.scheduledTime)
          this.alarmListeners.get(scope)?.(op.scheduledTime)
          break
        case "alarm_delete":
          this.alarms.delete(scope)
          this.alarmListeners.get(scope)?.(null)
          break
        case "sql_exec": {
          this.trackSqlQueryTables(scope, op.query)
          if (skipSqlFromNode !== undefined && op.originNode === skipSqlFromNode) {
            break
          }
          const db = this.getOrCreateSql(scope)
          const trimmed = op.query.trim()
          if (op.bindings.length === 0 && trimmed.includes(";") && trimmed.indexOf(";") < trimmed.length - 1) {
            db.exec(op.query)
          } else {
            db.prepare(op.query).run(...(op.bindings as Array<any>))
          }
          break
        }
        case "noop":
          break
      }
    }
  }

  close(): void {
    try { this.kvTable.drop() } catch {}
    for (const db of this.sqlDbs.values()) {
      try { db.close() } catch {}
    }
    try { this.sqlDbs.drop() } catch {}
    try { this.alarms.drop() } catch {}
    try { this.alarmListeners.drop() } catch {}
  }
}

/**
 * Cloudflare `DurableObjectStorage` implementation backed by:
 *   `ETS` (hot RAM ordered_set) + `otp:dets` (local disk log) + `QuePaxa` (consensus over `disterl`).
 */
export class QuePaxaDurableObjectStorage implements DurableObjectStorage {
  private readonly scopeKey: string
  private readonly engine: QuePaxaEngine
  private readonly sm: QuePaxaStateMachine
  private readonly pendingSqlOps: Array<StorageOp> = []
  readonly sql: SqlStorage
  readonly kv: {
    get<T = unknown>(key: string): T | undefined
    put<T = unknown>(key: string, value: T): void
    delete(key: string): boolean
    list<T = unknown>(options?: DurableObjectListOptions): Iterable<[string, T]>
  }

  constructor(
    scopeKey: string,
    engine: QuePaxaEngine,
    sm: QuePaxaStateMachine,
    onAlarmChanged?: (ts: number | null) => void
  ) {
    this.scopeKey = scopeKey
    this.engine = engine
    this.sm = sm
    if (onAlarmChanged) {
      sm.registerAlarmListener(scopeKey, onAlarmChanged)
    }

    const db = sm.getOrCreateSql(scopeKey)
    const pendingSql = this.pendingSqlOps
    const qpEngine = this.engine

    interface CachedDoStmt {
      readonly ps: ReturnType<DatabaseSync["prepare"]> | null
      readonly returnsRows: boolean
      readonly isMultiStmt: boolean
    }
    const stmtCache = new Map<string, CachedDoStmt>()
    const getStmt = (query: string): CachedDoStmt => {
      let entry = stmtCache.get(query)
      if (!entry) {
        const trimmed = query.trim()
        sm.trackSqlQueryTables(scopeKey, trimmed)
        const upper = trimmed.toUpperCase()
        const returnsRows =
          upper.startsWith("SELECT") ||
          upper.startsWith("PRAGMA") ||
          upper.startsWith("WITH") ||
          upper.startsWith("EXPLAIN") ||
          upper.includes("RETURNING")
        const isMultiStmt = !returnsRows && trimmed.includes(";") && trimmed.indexOf(";") < trimmed.length - 1
        entry = {
          ps: isMultiStmt ? null : db.prepare(query),
          returnsRows,
          isMultiStmt
        }
        if (stmtCache.size >= 128) {
          const oldest = stmtCache.keys().next().value
          if (oldest !== undefined) stmtCache.delete(oldest)
        }
        stmtCache.set(query, entry)
      }
      return entry
    }

    this.sql = {
      exec<T = Record<string, unknown>>(
        query: string,
        ...bindings: ReadonlyArray<unknown>
      ): SqlStorageCursor<T> {
        const entry = getStmt(query)

        if (entry.returnsRows) {
          const ps = entry.ps!
          const rows = (
            bindings.length > 0
              ? (ps.all as (...a: Array<any>) => Array<T>)(...(bindings as Array<any>))
              : (ps.all as () => Array<T>)()
          ) as Array<T>
          const colNames = rows.length > 0 && typeof rows[0] === "object" && rows[0] !== null
            ? Object.keys(rows[0] as Record<string, unknown>)
            : []
          return new MemorySqlCursor<T>(rows, colNames, rows.length, 0)
        }

        // Apply locally immediately for read-your-own-writes inside the synchronous SQL call,
        // and queue the deterministic SQL mutation to be replicated via QuePaxa before reply!
        let written = 0
        if (bindings.length === 0 && entry.isMultiStmt) {
          db.exec(query)
        } else {
          const ps = entry.ps ?? db.prepare(query)
          const res = (
            bindings.length > 0
              ? (ps.run as (...a: Array<any>) => any)(...(bindings as Array<any>))
              : (ps.run as () => any)()
          ) as { changes?: number }
          written = typeof res?.changes === "number" ? res.changes : 0
        }
        pendingSql.push({
          kind: "sql_exec",
          query,
          bindings: [...bindings],
          originNode: qpEngine.instanceId
        })
        return new MemorySqlCursor<T>([], [], 0, written)
      },

      get databaseSize(): number {
        try {
          let kvBytes = 0
          for (const [k, v] of sm.kvEntries(scopeKey)) {
            kvBytes += k.length + v.length
          }
          const tbls = db.prepare("SELECT count(*) as c FROM sqlite_master").get() as { c?: number } | undefined
          const sqlPages = Number(tbls?.c ?? 0) * 4096
          return Math.max(kvBytes + sqlPages, 4096)
        } catch {
          return 4096
        }
      }
    }

    const self = this
    this.kv = {
      get<T = unknown>(key: string): T | undefined {
        const raw = sm.kvGet(scopeKey, key)
        return raw === undefined ? undefined : decodeValue<T>(raw)
      },
      put<T = unknown>(key: string, value: T): void {
        const valueJson = encodeValue(value)
        sm.kvSet(scopeKey, key, valueJson)
        pendingSql.push({ kind: "kv_put", key, valueJson })
      },
      delete(key: string): boolean {
        const existed = sm.kvHas(scopeKey, key)
        if (existed) {
          sm.kvDelete(scopeKey, key)
          pendingSql.push({ kind: "kv_delete", key })
        }
        return existed
      },
      list<T = unknown>(options?: DurableObjectListOptions): Iterable<[string, T]> {
        return self.listSync<T>(options)
      }
    }
  }

  hasPendingSql(): boolean {
    return this.pendingSqlOps.length > 0
  }

  /**
   * Flushes any queued synchronous `storage.sql.exec()` writes through QuePaxa
   * consensus so every replica persists them to its local `otp:dets` log before
   * the Durable Object returns its response!
   */
  flushPendingSql(): Promise<void> {
    if (this.pendingSqlOps.length === 0) return Promise.resolve()
    const batch = this.pendingSqlOps.splice(0, this.pendingSqlOps.length)
    return this.engine.propose(this.scopeKey, batch).then(
      () => undefined,
      (err) => {
        this.pendingSqlOps.unshift(...batch)
        throw err
      }
    )
  }

  get<T = unknown>(key: string): Promise<T | undefined>
  get<T = unknown>(keys: ReadonlyArray<string>): Promise<Map<string, T>>
  get<T = unknown>(
    keyOrKeys: string | ReadonlyArray<string>
  ): Promise<T | undefined | Map<string, T>> {
    if (Array.isArray(keyOrKeys)) {
      const out = new Map<string, T>()
      for (let i = 0; i < keyOrKeys.length; i++) {
        const k = keyOrKeys[i]
        const raw = this.sm.kvGet(this.scopeKey, k)
        if (raw !== undefined) out.set(k, decodeValue<T>(raw))
      }
      return Promise.resolve(out)
    }
    const raw = this.sm.kvGet(this.scopeKey, keyOrKeys as string)
    return Promise.resolve(raw === undefined ? undefined : decodeValue<T>(raw))
  }

  put<T = unknown>(key: string, value: T): Promise<void>
  put<T = unknown>(entries: Record<string, T>): Promise<void>
  async put<T = unknown>(keyOrEntries: string | Record<string, T>, value?: T): Promise<void> {
    const ops: Array<StorageOp> =
      typeof keyOrEntries === "string"
        ? [{ kind: "kv_put", key: keyOrEntries, valueJson: encodeValue(value) }]
        : Object.entries(keyOrEntries).map(([k, v]) => ({
          kind: "kv_put",
          key: k,
          valueJson: encodeValue(v)
        }))
    await this.engine.propose(this.scopeKey, ops)
  }

  delete(key: string): Promise<boolean>
  delete(keys: ReadonlyArray<string>): Promise<number>
  async delete(keyOrKeys: string | ReadonlyArray<string>): Promise<boolean | number> {
    if (typeof keyOrKeys === "string") {
      const existed = this.sm.kvHas(this.scopeKey, keyOrKeys)
      if (existed) await this.engine.propose(this.scopeKey, [{ kind: "kv_delete", key: keyOrKeys }])
      return existed
    }
    const existing = keyOrKeys.filter((k) => this.sm.kvHas(this.scopeKey, k))
    if (existing.length > 0) {
      await this.engine.propose(
        this.scopeKey,
        existing.map((key) => ({ kind: "kv_delete", key }))
      )
    }
    return existing.length
  }

  async deleteAll(): Promise<void> {
    await this.engine.propose(this.scopeKey, [{ kind: "kv_delete_all" }])
  }

  private listSync<T = unknown>(options?: DurableObjectListOptions): Map<string, T> {
    let pairs = this.sm.kvEntries(this.scopeKey)

    if (options?.prefix !== undefined) {
      const p = options.prefix
      pairs = pairs.filter(([k]) => k.startsWith(p))
    }
    if (options?.start !== undefined) {
      const s = options.start
      pairs = pairs.filter(([k]) => k >= s)
    }
    if (options?.startAfter !== undefined) {
      const sa = options.startAfter
      pairs = pairs.filter(([k]) => k > sa)
    }
    if (options?.end !== undefined) {
      const e = options.end
      pairs = pairs.filter(([k]) => k < e)
    }
    if (options?.reverse) {
      pairs = pairs.reverse()
    }
    if (options?.limit !== undefined) {
      pairs = pairs.slice(0, options.limit)
    }

    const out = new Map<string, T>()
    for (let i = 0; i < pairs.length; i++) {
      out.set(pairs[i][0], decodeValue<T>(pairs[i][1]))
    }
    return out
  }

  list<T = unknown>(options?: DurableObjectListOptions): Promise<Map<string, T>> {
    return Promise.resolve(this.listSync<T>(options))
  }

  transactionSync<T>(closure: () => T): T {
    return closure()
  }

  async transaction<T>(closure: (txn: DurableObjectTransaction) => Promise<T>): Promise<T> {
    const stagedOps: Array<StorageOp> = []
    let rolledBack = false
    const self = this
    const txn: DurableObjectTransaction = {
      sql: this.sql,
      kv: this.kv,
      get: ((k: any) => self.get(k)) as any,
      list: (opts) => self.list(opts),
      getAlarm: () => self.getAlarm(),
      sync: () => self.sync(),
      transactionSync: (fn) => fn(),
      transaction: (fn) => self.transaction(fn),
      put: (async (k: any, v?: any) => {
        if (typeof k === "string") {
          stagedOps.push({ kind: "kv_put", key: k, valueJson: encodeValue(v) })
        } else {
          for (const [ek, ev] of Object.entries(k)) {
            stagedOps.push({ kind: "kv_put", key: ek, valueJson: encodeValue(ev) })
          }
        }
      }) as any,
      delete: (async (k: any) => {
        if (typeof k === "string") {
          stagedOps.push({ kind: "kv_delete", key: k })
          return true
        }
        for (const dk of k) stagedOps.push({ kind: "kv_delete", key: dk })
        return k.length
      }) as any,
      deleteAll: async () => {
        stagedOps.push({ kind: "kv_delete_all" })
      },
      setAlarm: async (t) => {
        const ts = t instanceof Date ? t.getTime() : Math.floor(t)
        stagedOps.push({ kind: "alarm_set", scheduledTime: ts })
      },
      deleteAlarm: async () => {
        stagedOps.push({ kind: "alarm_delete" })
      },
      rollback: () => {
        rolledBack = true
      }
    }

    const res = await closure(txn)
    if (!rolledBack && stagedOps.length > 0) {
      await this.engine.propose(this.scopeKey, stagedOps)
    }
    return res
  }

  async getAlarm(): Promise<number | null> {
    return this.sm.getAlarm(this.scopeKey)
  }

  listSqlTableNames(): ReadonlyArray<string> {
    return this.sm.listSqlTables(this.scopeKey)
  }

  getAlarmSync(): number | null {
    return this.sm.getAlarm(this.scopeKey)
  }

  async setAlarm(scheduledTime: number | Date): Promise<void> {
    const ts = scheduledTime instanceof Date ? scheduledTime.getTime() : Math.floor(scheduledTime)
    await this.engine.propose(this.scopeKey, [{ kind: "alarm_set", scheduledTime: ts }])
  }

  async deleteAlarm(): Promise<void> {
    await this.engine.propose(this.scopeKey, [{ kind: "alarm_delete" }])
  }

  clearAlarmSync(): void {
    // Cleared via QuePaxa on alarm firing
  }

  async sync(): Promise<void> {
    await this.flushPendingSql()
  }

  close(): void {
    this.sm.unregisterAlarmListener(this.scopeKey)
  }
}
