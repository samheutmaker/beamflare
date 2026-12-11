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

  // Prepared statement cache per DB instance (huge hot-path speedup!)
  const stmtCache = new Map<string, ReturnType<DatabaseSync["prepare"]>>()
  const getPrepared = (db: DatabaseSync, sql: string) => {
    let ps = stmtCache.get(sql)
    if (!ps) {
      if (stmtCache.size >= 256) {
        const firstKey = stmtCache.keys().next().value
        if (firstKey !== undefined) stmtCache.delete(firstKey)
      }
      ps = db.prepare(sql)
      stmtCache.set(sql, ps)
    }
    return ps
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

  const executeSingle = async <T = Record<string, unknown>>(
    query: string,
    rawBindings: ReadonlyArray<unknown>,
    skipReplicate = false
  ): Promise<D1Result<T>> => {
    const t0 = performance.now()
    const db = getDb()
    const bindings = rawBindings.map(normalizeBinding)
    const isWrite = WRITE_SQL_RE.test(query)
    const returnsRows = SELECT_SQL_RE.test(query) || RETURNING_SQL_RE.test(query)

    let results: Array<T> = []
    let changes = 0
    let lastRowId = 0

    if (returnsRows) {
      const ps = getPrepared(db, query)
      const rows = (ps.all as (...a: Array<unknown>) => Array<T>)(...bindings)
      results = Array.isArray(rows) ? rows : []
      if (isWrite) {
        changes = results.length
      }
    } else if (bindings.length > 0) {
      const ps = getPrepared(db, query)
      const info: any = (ps.run as (...a: Array<unknown>) => any)(...bindings)
      changes = Number(info?.changes ?? 0)
      lastRowId = Number(info?.lastInsertRowid ?? 0)
    } else {
      const ps = getPrepared(db, query)
      const info: any = (ps.run as (...a: Array<unknown>) => any)()
      changes = Number(info?.changes ?? 0)
      lastRowId = Number(info?.lastInsertRowid ?? 0)
    }

    if (isWrite && !skipReplicate) {
      if (options.quepaxa) {
        options.quepaxa.sm.trackSqlQueryTables(scopeKey, query)
        await replicateWriteOps([{ query, bindings }])
      }
    }

    const duration = Math.round((performance.now() - t0) * 1000) / 1000
    return {
      results,
      success: true,
      meta: {
        duration,
        served_by: servedBy,
        served_by_primary: true,
        changes,
        last_row_id: lastRowId,
        changed_db: isWrite && (changes > 0 || /^\s*(?:CREATE|DROP|ALTER)/i.test(query)),
        size_after: 0,
        rows_read: returnsRows ? results.length : 0,
        rows_written: isWrite ? Math.max(changes, results.length) : 0
      }
    }
  }

  const makeStatement = (query: string, bindings: ReadonlyArray<unknown>): D1PreparedStatement & InternalBoundStmt => ({
    __d1Query: query,
    __d1Bindings: bindings,

    bind(...values: Array<unknown>): D1PreparedStatement {
      return makeStatement(query, values)
    },

    async first<T = Record<string, unknown>>(colName?: string): Promise<T | null> {
      const res = await executeSingle<Record<string, unknown>>(query, bindings)
      if (res.results.length === 0) return null
      const row = res.results[0]
      if (colName !== undefined) {
        if (!(colName in row)) {
          throw new Error(`D1_COLUMN_NOTFOUND: Column '${colName}' not found`)
        }
        return (row[colName] ?? null) as T | null
      }
      return row as T
    },

    async all<T = Record<string, unknown>>(): Promise<D1Result<T>> {
      return await executeSingle<T>(query, bindings)
    },

    async run<T = Record<string, unknown>>(): Promise<D1Result<T>> {
      return await executeSingle<T>(query, bindings)
    },

    async raw<T = Array<unknown>>(rawOpts?: { readonly columnNames?: boolean }): Promise<Array<T>> {
      const res = await executeSingle<Record<string, unknown>>(query, bindings)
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
    }
  })

  const batchImpl = async <T = Record<string, unknown>>(
    statements: ReadonlyArray<D1PreparedStatement>
  ): Promise<Array<D1Result<T>>> => {
    if (statements.length === 0) return []
    const db = getDb()
    const results: Array<D1Result<T>> = []
    const writeOps: Array<{ readonly query: string; readonly bindings: ReadonlyArray<unknown> }> = []
    let inTx = false
    try {
      try {
        db.exec("BEGIN")
        inTx = true
      } catch {
        inTx = false
      }
      for (const rawStmt of statements) {
        const s = rawStmt as unknown as InternalBoundStmt
        const r = await executeSingle<T>(s.__d1Query, s.__d1Bindings, true)
        results.push(r)
        if (WRITE_SQL_RE.test(s.__d1Query)) {
          writeOps.push({
            query: s.__d1Query,
            bindings: s.__d1Bindings.map(normalizeBinding)
          })
        }
      }
      if (inTx) db.exec("COMMIT")
    } catch (err) {
      if (inTx) {
        try {
          db.exec("ROLLBACK")
        } catch {}
      }
      throw err
    }

    if (writeOps.length > 0 && options.quepaxa) {
      for (const op of writeOps) {
        options.quepaxa.sm.trackSqlQueryTables(scopeKey, op.query)
      }
      await replicateWriteOps(writeOps)
    }
    return results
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
