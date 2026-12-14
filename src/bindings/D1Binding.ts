import fs from "node:fs"
import path from "node:path"
import { DatabaseSync } from "node:sqlite"
import type { QuePaxaEngine } from "../consensus/QuePaxa"
import type { QuePaxaStateMachine } from "../storage/ReplicatedStorage"

export interface D1Meta {
  readonly duration: number
  readonly served_by: string
  readonly served_by_region?: string
  readonly served_by_primary?: boolean
  readonly changes: number
  readonly last_row_id: number
  readonly changed_db: boolean
  readonly size_after: number
  readonly rows_read: number
  readonly rows_written: number
}

export interface D1Result<T = Record<string, unknown>> {
  readonly results: Array<T>
  readonly success: true
  readonly meta: D1Meta
}

export interface D1ExecResult {
  readonly count: number
  readonly duration: number
}

export interface D1PreparedStatement {
  bind(...values: Array<unknown>): D1PreparedStatement
  first<T = Record<string, unknown>>(colName?: string): Promise<T | null>
  run<T = Record<string, unknown>>(): Promise<D1Result<T>>
  all<T = Record<string, unknown>>(): Promise<D1Result<T>>
  raw<T = Array<unknown>>(options?: { readonly columnNames?: boolean }): Promise<Array<T>>
}

export interface D1DatabaseSession {
  prepare(query: string): D1PreparedStatement
  batch<T = Record<string, unknown>>(statements: ReadonlyArray<D1PreparedStatement>): Promise<Array<D1Result<T>>>
  getBookmark(): string | null
}

export interface D1Database {
  prepare(query: string): D1PreparedStatement
  batch<T = Record<string, unknown>>(statements: ReadonlyArray<D1PreparedStatement>): Promise<Array<D1Result<T>>>
  exec(query: string): Promise<D1ExecResult>
  withSession(constraintOrBookmark?: string): D1DatabaseSession
  dump(): Promise<ArrayBuffer>
}

export interface D1BindingOptions {
  readonly databaseId: string
  readonly databaseName?: string
  readonly dataDir: string
  readonly nodeName?: string
  readonly quepaxa?: {
    readonly engine: QuePaxaEngine
    readonly sm: QuePaxaStateMachine
  } | null
}

const WRITE_SQL_RE = /^\s*(?:INSERT|UPDATE|DELETE|REPLACE|CREATE|DROP|ALTER|VACUUM|REINDEX|ATTACH|DETACH|PRAGMA\s+\w+\s*=)/i
const SELECT_SQL_RE = /^\s*(?:SELECT|PRAGMA|EXPLAIN|WITH)\b/i
const RETURNING_SQL_RE = /\bRETURNING\b/i

const normalizeBinding = (v: unknown): unknown => {
  if (v === undefined) return null
  if (typeof v === "boolean") return v ? 1 : 0
  if (v instanceof ArrayBuffer) return new Uint8Array(v)
  return v
}

/**
 * Splits a multi-statement SQL string on semicolons outside single/double quotes and line comments.
 */
const splitSqlStatements = (sql: string): Array<string> => {
  const out: Array<string> = []
  let cur = ""
  let inSingle = false
  let inDouble = false
  let inLineComment = false
  for (let i = 0; i < sql.length; i++) {
    const ch = sql[i]
    const next = sql[i + 1]
    if (inLineComment) {
      if (ch === "\n") {
        inLineComment = false
        cur += ch
      }
      continue
    }
    if (!inSingle && !inDouble && ch === "-" && next === "-") {
      inLineComment = true
      i++
      continue
    }
    if (ch === "'" && !inDouble) {
      inSingle = !inSingle
      cur += ch
      continue
    }
    if (ch === '"' && !inSingle) {
      inDouble = !inDouble
      cur += ch
      continue
    }
    if (ch === ";" && !inSingle && !inDouble) {
      const trimmed = cur.trim()
      if (trimmed.length > 0) out.push(trimmed)
      cur = ""
      continue
    }
    cur += ch
  }
  const tail = cur.trim()
  if (tail.length > 0) out.push(tail)
  return out
}

interface InternalBoundStmt {
  readonly __d1Query: string
  readonly __d1Bindings: ReadonlyArray<unknown>
}

export const createD1DatabaseBinding = (options: D1BindingOptions): D1Database => {
  const scopeKey = `d1:${options.databaseId}`
  const servedBy = options.nodeName || "beamflare-d1"
  let sqliteFilePath: string | null = null
  let standaloneDb: DatabaseSync | null = null

  const getDb = (): DatabaseSync => {
    if (options.quepaxa) {
      return options.quepaxa.sm.getOrCreateSql(scopeKey)
    }
    if (!standaloneDb) {
      if (options.dataDir !== ":memory:") {
        const d1Dir = path.join(options.dataDir, "d1")
        fs.mkdirSync(d1Dir, { recursive: true })
        const safeId = options.databaseId.replace(/[^a-zA-Z0-9._-]/g, "_")
        sqliteFilePath = path.join(d1Dir, `${safeId}.sqlite`)
        standaloneDb = new DatabaseSync(sqliteFilePath)
        try {
          standaloneDb.exec("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA temp_store = MEMORY; PRAGMA cache_size = -16000;")
        } catch {}
      } else {
        standaloneDb = new DatabaseSync(":memory:")
      }
    }
    return standaloneDb
  }

  // Cached prepared statement + pre-classified SQL flags (zero RegExp per query!)
  interface CachedStmt {
    readonly ps: ReturnType<DatabaseSync["prepare"]>
    readonly isWrite: boolean
    readonly returnsRows: boolean
    readonly isDdl: boolean
  }
  const stmtCache = new Map<string, CachedStmt>()
  const getPrepared = (db: DatabaseSync, sql: string): CachedStmt => {
    let entry = stmtCache.get(sql)
    if (!entry) {
      if (stmtCache.size >= 256) {
        const firstKey = stmtCache.keys().next().value
        if (firstKey !== undefined) stmtCache.delete(firstKey)
      }
      entry = {
        ps: db.prepare(sql),
        isWrite: WRITE_SQL_RE.test(sql),
        returnsRows: SELECT_SQL_RE.test(sql) || RETURNING_SQL_RE.test(sql),
        isDdl: /^\s*(?:CREATE|DROP|ALTER)/i.test(sql)
      }
      stmtCache.set(sql, entry)
    }
    return entry
  }

  const normalizeBindingsFast = (raw: ReadonlyArray<unknown>): ReadonlyArray<unknown> => {
    const len = raw.length
    if (len === 0) return raw
    for (let i = 0; i < len; i++) {
      const v = raw[i]
      if (v === undefined || typeof v === "boolean" || v instanceof ArrayBuffer) {
        return raw.map(normalizeBinding)
      }
    }
    return raw
  }

  const replicateWriteOps = async (
    ops: ReadonlyArray<{ readonly query: string; readonly bindings: ReadonlyArray<unknown> }>
  ): Promise<void> => {
    if (!options.quepaxa || ops.length === 0) return
    const originNode = options.quepaxa.engine.instanceId
    await options.quepaxa.engine.propose(
      scopeKey,
      ops.map((o) => ({
        kind: "sql_exec" as const,
        query: o.query,
        bindings: o.bindings,
        originNode
      }))
    )
  }

  const executeSingleSync = <T = Record<string, unknown>>(
    db: DatabaseSync,
    query: string,
    rawBindings: ReadonlyArray<unknown>
  ): {
    readonly res: D1Result<T>
    readonly isWrite: boolean
    readonly isDdl: boolean
    readonly bindings: ReadonlyArray<unknown>
  } => {
    const t0 = performance.now()
    const bindings = normalizeBindingsFast(rawBindings)
    const { ps, isWrite, returnsRows, isDdl } = getPrepared(db, query)

    let results: Array<T> = []
    let changes = 0
    let lastRowId = 0

    if (returnsRows) {
      const rows =
        bindings.length > 0
          ? (ps.all as (...a: Array<unknown>) => Array<T>)(...bindings)
          : (ps.all as () => Array<T>)()
      results = Array.isArray(rows) ? rows : []
      if (isWrite) {
        changes = results.length
      }
    } else {
      const info: any =
        bindings.length > 0
          ? (ps.run as (...a: Array<unknown>) => any)(...bindings)
          : (ps.run as () => any)()
      changes = Number(info?.changes ?? 0)
      lastRowId = Number(info?.lastInsertRowid ?? 0)
    }

    const duration = Math.round((performance.now() - t0) * 1000) / 1000
    return {
      res: {
        results,
        success: true,
        meta: {
          duration,
          served_by: servedBy,
          served_by_primary: true,
          changes,
          last_row_id: lastRowId,
          changed_db: isWrite && (changes > 0 || isDdl),
          size_after: 0,
          rows_read: returnsRows ? results.length : 0,
          rows_written: isWrite ? Math.max(changes, results.length) : 0
        }
      },
      isWrite,
      isDdl,
      bindings
    }
  }

  const executeSingle = <T = Record<string, unknown>>(
    query: string,
    rawBindings: ReadonlyArray<unknown>,
    skipReplicate = false
  ): Promise<D1Result<T>> => {
    try {
      const db = getDb()
      const { res, isWrite, isDdl, bindings } = executeSingleSync<T>(db, query, rawBindings)
      if (isWrite && !skipReplicate && options.quepaxa) {
        if (isDdl) options.quepaxa.sm.trackSqlQueryTables(scopeKey, query)
        return replicateWriteOps([{ query, bindings }]).then(() => res)
      }
      return Promise.resolve(res)
    } catch (err) {
      return Promise.reject(err)
    }
  }

  const makeStatement = (query: string, bindings: ReadonlyArray<unknown>): D1PreparedStatement & InternalBoundStmt => ({
    __d1Query: query,
    __d1Bindings: bindings,

    bind(...values: Array<unknown>): D1PreparedStatement {
      return makeStatement(query, values)
    },

    first<T = Record<string, unknown>>(colName?: string): Promise<T | null> {
      try {
        // Zero-array synchronous fast path using SQLite prepared `get()` for read-only point lookups!
        const db = getDb()
        const { ps, isWrite, returnsRows } = getPrepared(db, query)
        if (!isWrite && returnsRows && typeof (ps as any).get === "function") {
          const norm = normalizeBindingsFast(bindings)
          const row: any =
            norm.length > 0 ? (ps as any).get(...norm) : (ps as any).get()
          if (row === undefined || row === null) return Promise.resolve(null)
          if (colName !== undefined) {
            if (!(colName in row)) {
              return Promise.reject(new Error(`D1_COLUMN_NOTFOUND: Column '${colName}' not found`))
            }
            return Promise.resolve((row[colName] ?? null) as T | null)
          }
          return Promise.resolve(row as T)
        }
        return executeSingle<Record<string, unknown>>(query, bindings).then((res) => {
          if (res.results.length === 0) return null
          const row = res.results[0]
          if (colName !== undefined) {
            if (!(colName in row)) {
              throw new Error(`D1_COLUMN_NOTFOUND: Column '${colName}' not found`)
            }
            return (row[colName] ?? null) as T | null
          }
          return row as T
        })
      } catch (err) {
        return Promise.reject(err)
      }
    },

    all<T = Record<string, unknown>>(): Promise<D1Result<T>> {
      return executeSingle<T>(query, bindings)
    },

    run<T = Record<string, unknown>>(): Promise<D1Result<T>> {
      return executeSingle<T>(query, bindings)
    },

    raw<T = Array<unknown>>(rawOpts?: { readonly columnNames?: boolean }): Promise<Array<T>> {
      return executeSingle<Record<string, unknown>>(query, bindings).then((res) => {
        if (res.results.length === 0) return []
        const cols = Object.keys(res.results[0])
        const rows: Array<Array<unknown>> = []
        if (rawOpts?.columnNames) {
          rows.push(cols)
        }
        for (const r of res.results) {
          rows.push(cols.map((c) => r[c]))
        }
        return rows as unknown as Array<T>
      })
    }
  })

  let cachedBegin: ReturnType<DatabaseSync["prepare"]> | null = null
  let cachedCommit: ReturnType<DatabaseSync["prepare"]> | null = null
  let cachedRollback: ReturnType<DatabaseSync["prepare"]> | null = null

  // Serialize heterogeneous multi-statement `BEGIN ... COMMIT` batches on the single JS turn;
  // homogeneous write batches execute atomically in ONE single C-NIF `runBatch` lock (5x-10x faster!).
  const batchImpl = <T = Record<string, unknown>>(
    statements: ReadonlyArray<D1PreparedStatement>
  ): Promise<Array<D1Result<T>>> => {
    const count = statements.length
    if (count === 0) return Promise.resolve([])

    // Fast path: all statements share the same non-returning write SQL -> 1 atomic C-NIF transaction!
    const firstStmt = statements[0] as unknown as InternalBoundStmt
    const firstSql = firstStmt.__d1Query
    const db0 = getDb()
    const firstCached = getPrepared(db0, firstSql)
    if (
      firstCached.isWrite &&
      !firstCached.returnsRows &&
      typeof (firstCached.ps as any).runBatch === "function"
    ) {
      let allSame = true
      for (let i = 1; i < count; i++) {
        if ((statements[i] as unknown as InternalBoundStmt).__d1Query !== firstSql) {
          allSame = false
          break
        }
      }
      if (allSame) {
        try {
          const t0 = performance.now()
          const paramRows: Array<ReadonlyArray<unknown>> = new Array(count)
          for (let i = 0; i < count; i++) {
            paramRows[i] = normalizeBindingsFast((statements[i] as unknown as InternalBoundStmt).__d1Bindings)
          }
          const info: any = (firstCached.ps as any).runBatch(paramRows)
          const totalChanges = Number(info?.changes ?? count)
          const lastRowId = Number(info?.lastInsertRowid ?? 0)
          const duration = Math.round((performance.now() - t0) * 1000) / 1000
          const perChanges = count > 0 ? Math.max(1, Math.round(totalChanges / count)) : 0
          const results: Array<D1Result<T>> = new Array(count)
          const sharedMeta = {
            duration,
            served_by: servedBy,
            served_by_primary: true,
            changes: perChanges,
            last_row_id: lastRowId,
            changed_db: totalChanges > 0 || firstCached.isDdl,
            size_after: 0,
            rows_read: 0,
            rows_written: perChanges
          }
          for (let i = 0; i < count; i++) {
            results[i] = { results: [], success: true, meta: sharedMeta }
          }
          if (options.quepaxa) {
            if (firstCached.isDdl) options.quepaxa.sm.trackSqlQueryTables(scopeKey, firstSql)
            const writeOps = paramRows.map((bindings) => ({ query: firstSql, bindings }))
            return replicateWriteOps(writeOps).then(() => results)
          }
          return Promise.resolve(results)
        } catch (err) {
          return Promise.reject(err)
        }
      }
    }

    return new Promise((resolve, reject) => {
      queueMicrotask(() => {
        const db = getDb()
        if (!cachedBegin) {
          cachedBegin = db.prepare("BEGIN")
          cachedCommit = db.prepare("COMMIT")
          cachedRollback = db.prepare("ROLLBACK")
        }
        const results: Array<D1Result<T>> = []
        const writeOps: Array<{ readonly query: string; readonly bindings: ReadonlyArray<unknown> }> = []
        let inTx = false
        try {
          cachedBegin.run()
          inTx = true
          for (let i = 0; i < count; i++) {
            const s = statements[i] as unknown as InternalBoundStmt
            const { res, isWrite, isDdl, bindings } = executeSingleSync<T>(db, s.__d1Query, s.__d1Bindings)
            results.push(res)
            if (isWrite) {
              if (isDdl && options.quepaxa) {
                options.quepaxa.sm.trackSqlQueryTables(scopeKey, s.__d1Query)
              }
              writeOps.push({ query: s.__d1Query, bindings })
            }
          }
          cachedCommit!.run()
          inTx = false
        } catch (err) {
          if (inTx) {
            try {
              cachedRollback!.run()
            } catch {}
          }
          reject(err)
          return
        }

        if (writeOps.length > 0 && options.quepaxa) {
          replicateWriteOps(writeOps).then(() => resolve(results), reject)
        } else {
          resolve(results)
        }
      })
    })
  }

  const execImpl = async (sql: string): Promise<D1ExecResult> => {
    const t0 = performance.now()
    const stmts = splitSqlStatements(sql)
    const writeOps: Array<{ readonly query: string; readonly bindings: ReadonlyArray<unknown> }> = []
    const db = getDb()
    for (const st of stmts) {
      db.exec(st)
      if (WRITE_SQL_RE.test(st)) {
        writeOps.push({ query: st, bindings: [] })
      }
    }
    if (writeOps.length > 0 && options.quepaxa) {
      for (const op of writeOps) {
        options.quepaxa.sm.trackSqlQueryTables(scopeKey, op.query)
      }
      await replicateWriteOps(writeOps)
    }
    return {
      count: stmts.length,
      duration: Math.round((performance.now() - t0) * 1000) / 1000
    }
  }

  let sessionBookmarkCounter = 0

  return {
    prepare(query: string): D1PreparedStatement {
      return makeStatement(query, [])
    },
    batch: batchImpl,
    exec: execImpl,
    withSession(constraintOrBookmark?: string): D1DatabaseSession {
      let bookmark = constraintOrBookmark || `bf-d1-${++sessionBookmarkCounter}`
      return {
        prepare: (query: string) => makeStatement(query, []),
        batch: async <T = Record<string, unknown>>(stmts: ReadonlyArray<D1PreparedStatement>) => {
          const out = await batchImpl<T>(stmts)
          bookmark = `bf-d1-${++sessionBookmarkCounter}`
          return out
        },
        getBookmark: () => bookmark
      }
    },
    async dump(): Promise<ArrayBuffer> {
      if (sqliteFilePath && fs.existsSync(sqliteFilePath)) {
        const buf = fs.readFileSync(sqliteFilePath)
        return buf.buffer.slice(buf.byteOffset, buf.byteOffset + buf.byteLength)
      }
      return new ArrayBuffer(0)
    }
  }
}
