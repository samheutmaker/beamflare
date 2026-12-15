import fs from "node:fs"
import path from "node:path"
import { DatabaseSync } from "node:sqlite"
import type {
  DurableObjectListOptions,
  DurableObjectStorage,
  DurableObjectTransaction,
  SqlStorage,
  SqlStorageCursor
} from "../types"

// ===========================================================================
// Structured Value Codec (JSON + Date / Uint8Array / Map / Set / undefined)
// ===========================================================================

const encodeValue = (value: unknown): string =>
  JSON.stringify(value, function(this: any, k: string, v: unknown) {
    const raw = this && typeof this === "object" ? this[k] : v
    if (raw instanceof Date) {
      return { __bf_type: "date", iso: raw.toISOString() }
    }
    if (v instanceof Uint8Array) {
      return { __bf_type: "u8", data: Buffer.from(v).toString("base64") }
    }
    if (v instanceof ArrayBuffer) {
      return { __bf_type: "ab", data: Buffer.from(v).toString("base64") }
    }
    if (v instanceof Map) {
      return { __bf_type: "map", entries: Array.from(v.entries()) }
    }
    if (v instanceof Set) {
      return { __bf_type: "set", values: Array.from(v.values()) }
    }
    if (typeof v === "bigint") {
      return { __bf_type: "bigint", str: v.toString() }
    }
    return v
  })

const decodeValue = <T = unknown>(raw: string): T => {
  if (!raw.includes("__bf_type")) {
    return JSON.parse(raw) as T
  }
  return JSON.parse(raw, (_k, v) => {
    if (typeof v === "object" && v !== null && "__bf_type" in v) {
      switch (v.__bf_type) {
        case "u8":
          return new Uint8Array(Buffer.from(v.data, "base64"))
        case "ab": {
          const buf = Buffer.from(v.data, "base64")
          return buf.buffer.slice(buf.byteOffset, buf.byteOffset + buf.byteLength)
        }
        case "date":
          return new Date(v.iso)
        case "map":
          return new Map(v.entries)
        case "set":
          return new Set(v.values)
        case "bigint":
          return BigInt(v.str)
      }
    }
    return v
  }) as T
}

// ===========================================================================
// Cloudflare-Compatible SQLite Cursor (`ctx.storage.sql.exec(...)`)
// ===========================================================================

class BeamflareSqlCursor<T = Record<string, unknown>> implements SqlStorageCursor<T> {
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
    if (this.idx < this.rows.length) {
      return { value: this.rows[this.idx++], done: false }
    }
    return { value: undefined, done: true }
  }

  [Symbol.iterator](): IterableIterator<T> {
    return this
  }
}

// ===========================================================================
// Per-Durable-Object Embedded SQLite Storage (`node:sqlite` / libsqlite3 NIF)
// ===========================================================================

export class BeamflareSqliteStorage implements DurableObjectStorage {
  private readonly db: DatabaseSync
  private readonly onAlarmChanged?: (scheduledTime: number | null) => void
  private readonly kvGetStmt: ReturnType<DatabaseSync["prepare"]>
  private readonly kvPutStmt: ReturnType<DatabaseSync["prepare"]>
  private readonly kvDelStmt: ReturnType<DatabaseSync["prepare"]>
  readonly sql: SqlStorage
  readonly kv: {
    get<T = unknown>(key: string): T | undefined
    put<T = unknown>(key: string, value: T): void
    delete(key: string): boolean
    list<T = unknown>(options?: DurableObjectListOptions): Iterable<[string, T]>
  }

  constructor(
    dbPath: string,
    onAlarmChanged?: (scheduledTime: number | null) => void
  ) {
    if (dbPath !== ":memory:") {
      fs.mkdirSync(path.dirname(dbPath), { recursive: true })
    }
    this.db = new DatabaseSync(dbPath)
    this.onAlarmChanged = onAlarmChanged

    if (dbPath !== ":memory:") {
      try {
        this.db.exec("PRAGMA journal_mode = WAL;")
        this.db.exec("PRAGMA synchronous = NORMAL;")
        this.db.exec("PRAGMA busy_timeout = 5000;")
      } catch {}
    }

    this.db.exec(`
      CREATE TABLE IF NOT EXISTS __beamflare_kv (
        k TEXT PRIMARY KEY,
        v TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS __beamflare_alarm (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        scheduled_time INTEGER NOT NULL
      );
    `)

    this.kvGetStmt = this.db.prepare("SELECT v FROM __beamflare_kv WHERE k = ?")
    this.kvPutStmt = this.db.prepare("INSERT OR REPLACE INTO __beamflare_kv (k, v) VALUES (?, ?)")
    this.kvDelStmt = this.db.prepare("DELETE FROM __beamflare_kv WHERE k = ?")

    const db = this.db
    interface CachedSqlStmt {
      readonly ps: ReturnType<DatabaseSync["prepare"]> | null
      readonly returnsRows: boolean
      readonly isMultiStmt: boolean
    }
    const stmtCache = new Map<string, CachedSqlStmt>()
    const getStmt = (query: string): CachedSqlStmt => {
      let entry = stmtCache.get(query)
      if (!entry) {
        const trimmed = query.trim()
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
        // Multi-statement DDL/exec without bindings (e.g. CREATE TABLE ...; CREATE INDEX ...;)
        if (bindings.length === 0 && entry.isMultiStmt) {
          db.exec(query)
          return new BeamflareSqlCursor<T>([], [], 0, 0)
        }
        const stmt = entry.ps ?? db.prepare(query)

        if (entry.returnsRows) {
          const rows = (
            bindings.length > 0
              ? (stmt.all as (...a: Array<any>) => Array<T>)(...(bindings as Array<any>))
              : (stmt.all as () => Array<T>)()
          ) as Array<T>
          const colNames = rows.length > 0 && typeof rows[0] === "object" && rows[0] !== null
            ? Object.keys(rows[0] as Record<string, unknown>)
            : []
          return new BeamflareSqlCursor<T>(rows, colNames, rows.length, 0)
        }

        const res = (
          bindings.length > 0
            ? (stmt.run as (...a: Array<any>) => any)(...(bindings as Array<any>))
            : (stmt.run as () => any)()
        ) as { changes?: number }
        const written = typeof res?.changes === "number" ? res.changes : 0
        return new BeamflareSqlCursor<T>([], [], 0, written)
      },

      get databaseSize(): number {
        try {
          if (dbPath !== ":memory:" && fs.existsSync(dbPath)) {
            let total = fs.statSync(dbPath).size
            if (fs.existsSync(dbPath + "-wal")) total += fs.statSync(dbPath + "-wal").size
            if (total > 0) return total
          }
          const tbls = db.prepare("SELECT count(*) as c FROM sqlite_master").get() as { c?: number } | undefined
          return Math.max(1, Number(tbls?.c ?? 1)) * 4096
        } catch {
          return 4096
        }
      }
    }

    const self = this
    this.kv = {
      get<T = unknown>(key: string): T | undefined {
        const row = self.kvGetStmt.get(key) as { v: string } | undefined
        return row === undefined ? undefined : decodeValue<T>(row.v)
      },
      put<T = unknown>(key: string, value: T): void {
        self.kvPutStmt.run(key, encodeValue(value))
      },
      delete(key: string): boolean {
        const res = self.kvDelStmt.run(key) as { changes?: number }
        return (res?.changes ?? 0) > 0
      },
      list<T = unknown>(options?: DurableObjectListOptions): Iterable<[string, T]> {
        return self.listSync<T>(options)
      }
    }
  }

  get<T = unknown>(key: string): Promise<T | undefined>
  get<T = unknown>(keys: ReadonlyArray<string>): Promise<Map<string, T>>
  get<T = unknown>(
    keyOrKeys: string | ReadonlyArray<string>
  ): Promise<T | undefined | Map<string, T>> {
    try {
      if (Array.isArray(keyOrKeys)) {
        const out = new Map<string, T>()
        for (let i = 0; i < keyOrKeys.length; i++) {
          const k = keyOrKeys[i]
          const row = this.kvGetStmt.get(k) as { v: string } | undefined
          if (row !== undefined) {
            out.set(k, decodeValue<T>(row.v))
          }
        }
        return Promise.resolve(out)
      }
      const row = this.kvGetStmt.get(keyOrKeys as string) as { v: string } | undefined
      return Promise.resolve(row === undefined ? undefined : decodeValue<T>(row.v))
    } catch (err) {
      return Promise.reject(err)
    }
  }

  put<T = unknown>(key: string, value: T): Promise<void>
  put<T = unknown>(entries: Record<string, T>): Promise<void>
  put<T = unknown>(keyOrEntries: string | Record<string, T>, value?: T): Promise<void> {
    try {
      if (typeof keyOrEntries === "string") {
        this.kvPutStmt.run(keyOrEntries, encodeValue(value))
        return Promise.resolve()
      }
      this.db.exec("BEGIN")
      try {
        for (const [k, v] of Object.entries(keyOrEntries)) {
          this.kvPutStmt.run(k, encodeValue(v))
        }
        this.db.exec("COMMIT")
      } catch (err) {
        try {
          this.db.exec("ROLLBACK")
        } catch {}
        throw err
      }
      return Promise.resolve()
    } catch (err) {
      return Promise.reject(err)
    }
  }

  delete(key: string): Promise<boolean>
  delete(keys: ReadonlyArray<string>): Promise<number>
  delete(keyOrKeys: string | ReadonlyArray<string>): Promise<boolean | number> {
    try {
      if (typeof keyOrKeys === "string") {
        const res = this.kvDelStmt.run(keyOrKeys) as { changes?: number }
        return Promise.resolve((res?.changes ?? 0) > 0)
      }
      let deleted = 0
      this.db.exec("BEGIN")
      try {
        for (let i = 0; i < keyOrKeys.length; i++) {
          const res = this.kvDelStmt.run(keyOrKeys[i]) as { changes?: number }
          if ((res?.changes ?? 0) > 0) deleted++
        }
        this.db.exec("COMMIT")
      } catch (err) {
        try {
          this.db.exec("ROLLBACK")
        } catch {}
        throw err
      }
      return Promise.resolve(deleted)
    } catch (err) {
      return Promise.reject(err)
    }
  }

  async deleteAll(): Promise<void> {
    this.db.exec("DELETE FROM __beamflare_kv;")
    this.db.exec("DELETE FROM __beamflare_alarm;")
    this.onAlarmChanged?.(null)
  }

  private listSync<T = unknown>(options?: DurableObjectListOptions): Map<string, T> {
    const clauses: Array<string> = []
    const params: Array<any> = []

    if (options?.prefix !== undefined) {
      clauses.push("k >= ? AND k < ?")
      params.push(options.prefix, nextPrefix(options.prefix))
    }
    if (options?.start !== undefined) {
      clauses.push("k >= ?")
      params.push(options.start)
    }
    if (options?.startAfter !== undefined) {
      clauses.push("k > ?")
      params.push(options.startAfter)
    }
    if (options?.end !== undefined) {
      clauses.push("k < ?")
      params.push(options.end)
    }

    let query = "SELECT k, v FROM __beamflare_kv"
    if (clauses.length > 0) {
      query += " WHERE " + clauses.join(" AND ")
    }
    query += options?.reverse ? " ORDER BY k DESC" : " ORDER BY k ASC"
    if (options?.limit !== undefined) {
      query += " LIMIT ?"
      params.push(options.limit)
    }

    const rows = this.db.prepare(query).all(...params) as Array<{ k: string; v: string }>
    const out = new Map<string, T>()
    for (const r of rows) {
      out.set(r.k, decodeValue<T>(r.v))
    }
    return out
  }

  async list<T = unknown>(options?: DurableObjectListOptions): Promise<Map<string, T>> {
    return this.listSync<T>(options)
  }

  transactionSync<T>(closure: () => T): T {
    this.db.exec("BEGIN IMMEDIATE")
    try {
      const result = closure()
      this.db.exec("COMMIT")
      return result
    } catch (err) {
      try {
        this.db.exec("ROLLBACK")
      } catch {}
      throw err
    }
  }

  async transaction<T>(closure: (txn: DurableObjectTransaction) => Promise<T>): Promise<T> {
    let rolledBack = false
    const txn: DurableObjectTransaction = Object.assign(Object.create(this), {
      rollback: () => {
        rolledBack = true
      }
    })
    this.db.exec("BEGIN IMMEDIATE")
    try {
      const res = await closure(txn)
      if (rolledBack) {
        this.db.exec("ROLLBACK")
      } else {
        this.db.exec("COMMIT")
      }
      return res
    } catch (err) {
      try {
        this.db.exec("ROLLBACK")
      } catch {}
      throw err
    }
  }

  async getAlarm(): Promise<number | null> {
    const row = this.db
      .prepare("SELECT scheduled_time FROM __beamflare_alarm WHERE id = 1")
      .get() as { scheduled_time: number } | undefined
    return row ? Number(row.scheduled_time) : null
  }

  getAlarmSync(): number | null {
    const row = this.db
      .prepare("SELECT scheduled_time FROM __beamflare_alarm WHERE id = 1")
      .get() as { scheduled_time: number } | undefined
    return row ? Number(row.scheduled_time) : null
  }

  async setAlarm(scheduledTime: number | Date): Promise<void> {
    const ts = scheduledTime instanceof Date ? scheduledTime.getTime() : Math.floor(scheduledTime)
    this.db
      .prepare("INSERT OR REPLACE INTO __beamflare_alarm (id, scheduled_time) VALUES (1, ?)")
      .run(ts)
    this.onAlarmChanged?.(ts)
  }

  async deleteAlarm(): Promise<void> {
    this.db.exec("DELETE FROM __beamflare_alarm WHERE id = 1;")
    this.onAlarmChanged?.(null)
  }

  clearAlarmSync(): void {
    this.db.exec("DELETE FROM __beamflare_alarm WHERE id = 1;")
  }

  async sync(): Promise<void> {
    // WAL writes are immediately visible to SQLite readers
  }

  close(): void {
    try {
      this.db.close()
    } catch {}
  }
}

const nextPrefix = (prefix: string): string => {
  if (prefix.length === 0) return "\uffff"
  const last = prefix.charCodeAt(prefix.length - 1)
  return prefix.slice(0, -1) + String.fromCharCode(last + 1)
}
