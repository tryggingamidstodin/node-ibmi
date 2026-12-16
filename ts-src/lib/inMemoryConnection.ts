import { createRequire } from 'node:module'
import type { DatabaseSync, SQLInputValue, StatementSync } from 'node:sqlite'
import { Readable, Writable } from 'node:stream'
import { odbcDataTypeToName } from './baseConnection.js'
import { createConnection } from './connection.js'
import { handleError } from './handleError.js'
import { Logger } from './logger.js'
import {
  OdbcColumnMeta,
  OdbcConnectionLike,
  OdbcCursorLike,
  OdbcResultLike,
  OdbcStatementLike,
} from './odbcAdapter.js'
import { OdbcParam } from './params.js'
import { Db2ReadStream } from './readStream.js'
import { insertListReturning } from './sqlutil.js'
import {
  Connection,
  GetColumnsParams,
  GetPrimaryKeysParams,
  GetTablesParams,
  Ifs,
  Metadata,
  PgmParamType,
  PrimaryKeyMetadata,
  ProgramDefinitionOptions,
  ProgramRunner,
} from './types.js'

export type PgmMock = (input: any, timeout?: number) => any

export interface InMemoryConnection extends Connection {
  mockPgm: (programName: string, fn: PgmMock) => InMemoryConnection
}

const IDENTITY_VAL_LOCAL_RE =
  /^\s*SELECT\s+IDENTITY_VAL_LOCAL\(\)\s+AS\s+ID\s+FROM\s+SYSIBM\.SYSDUMMY1\s*$/i

const TYPE_PRECISION_RE = /^([A-Z\s]+?)(?:\((\d+)(?:\s*,\s*(\d+))?\))?$/i

function loadNodeSqlite(): typeof import('node:sqlite') {
  const require = createRequire(import.meta.url)
  return require('node:sqlite') as typeof import('node:sqlite')
}

function mapDeclaredType(rawType: string | null): {
  dataType: number
  columnSize: number
  decimalDigits: number
} {
  if (!rawType) {
    return { dataType: 0, columnSize: 0, decimalDigits: 0 }
  }
  const match = TYPE_PRECISION_RE.exec(rawType.trim())
  const base = (match?.[1] ?? rawType).trim().toUpperCase()
  const precision = match?.[2] ? Number(match[2]) : 0
  const scale = match?.[3] ? Number(match[3]) : 0

  if (base.includes('BIGINT')) {
    return { dataType: -5, columnSize: precision || 19, decimalDigits: 0 }
  }
  if (base.includes('SMALLINT')) {
    return { dataType: 5, columnSize: precision || 5, decimalDigits: 0 }
  }
  if (base.includes('INT')) {
    return { dataType: 4, columnSize: precision || 10, decimalDigits: 0 }
  }
  if (base.includes('DEC') || base.includes('NUM')) {
    return { dataType: 3, columnSize: precision, decimalDigits: scale }
  }
  if (
    base.includes('REAL') ||
    base.includes('DOUBLE') ||
    base.includes('FLOAT')
  ) {
    return { dataType: 8, columnSize: precision || 15, decimalDigits: scale }
  }
  if (base === 'CHAR' || base === 'CHARACTER') {
    return { dataType: 1, columnSize: precision, decimalDigits: 0 }
  }
  if (base.includes('CHAR') || base.includes('TEXT') || base.includes('CLOB')) {
    return { dataType: 12, columnSize: precision, decimalDigits: 0 }
  }
  if (base.includes('BLOB') || base.includes('BINARY')) {
    return { dataType: -3, columnSize: precision, decimalDigits: 0 }
  }
  if (base === 'DATE') {
    return { dataType: 91, columnSize: 10, decimalDigits: 0 }
  }
  if (base === 'TIME') {
    return { dataType: 92, columnSize: 8, decimalDigits: 0 }
  }
  if (base.includes('TIMESTAMP') || base.includes('DATETIME')) {
    return { dataType: 93, columnSize: 26, decimalDigits: scale || 6 }
  }
  return { dataType: 0, columnSize: precision, decimalDigits: scale }
}

function mapSqliteColumns(stmt: StatementSync): OdbcColumnMeta[] {
  return stmt.columns().map((col) => {
    const mapped = mapDeclaredType(col.type)
    return {
      name: col.name,
      dataType: mapped.dataType,
      columnSize: mapped.columnSize,
      decimalDigits: mapped.decimalDigits,
      nullable: true,
    }
  })
}

function toPlainRow<T>(raw: Record<string, unknown>): T {
  const row: Record<string, unknown> = {}
  for (const [key, value] of Object.entries(raw)) {
    row[key] =
      value instanceof Uint8Array && !Buffer.isBuffer(value)
        ? Buffer.from(value)
        : value
  }
  return row as T
}

function makeResult<T>(
  rows: T[],
  meta: { count?: number; columns?: OdbcColumnMeta[] } = {},
): OdbcResultLike<T> {
  const result = [...rows] as OdbcResultLike<T>
  if (meta.count !== undefined) {
    result.count = meta.count
  }
  if (meta.columns !== undefined) {
    result.columns = meta.columns
  }
  return result
}

function toSqliteParams(params?: OdbcParam[]): SQLInputValue[] {
  return (params ?? []) as SQLInputValue[]
}

export function createSqliteOdbcConnection(): OdbcConnectionLike {
  const { DatabaseSync } = loadNodeSqlite()
  const db: DatabaseSync = new DatabaseSync(':memory:')
  let lastInsertRowid = 0
  let closed = false

  return {
    async query<T = Record<string, unknown>>(
      sql: string,
      params?: OdbcParam[],
      options?: {
        cursor?: boolean
        fetchSize?: number
        initialBufferSize?: number
      },
    ): Promise<OdbcResultLike<T> | OdbcCursorLike<T>> {
      const bound = toSqliteParams(params)

      if (options?.cursor) {
        const stmt = db.prepare(sql)
        const columns = mapSqliteColumns(stmt)
        const fetchSize = options.fetchSize ?? 100
        const iter = stmt.iterate(...bound)

        const cursor: OdbcCursorLike<T> = {
          noData: false,
          columns,
          async fetch() {
            if (cursor.noData) {
              return makeResult<T>([], { columns })
            }
            const chunk: T[] = []
            while (chunk.length < fetchSize) {
              const next = iter.next()
              if (next.done) {
                cursor.noData = true
                break
              }
              chunk.push(toPlainRow<T>(next.value as Record<string, unknown>))
            }
            return makeResult<T>(chunk, { columns })
          },
          async close() {
            cursor.noData = true
            iter.return?.()
          },
        }
        return cursor
      }

      if (IDENTITY_VAL_LOCAL_RE.test(sql)) {
        return makeResult([{ ID: lastInsertRowid } as T])
      }

      const stmt = db.prepare(sql)
      const columns = mapSqliteColumns(stmt)
      if (columns.length > 0) {
        const rows = stmt
          .all(...bound)
          .map((row) => toPlainRow<T>(row as Record<string, unknown>))
        return makeResult(rows, { columns })
      }

      const res = stmt.run(...bound)
      lastInsertRowid = Number(res.lastInsertRowid)
      return makeResult<T>([], { count: Number(res.changes) })
    },

    async createStatement(): Promise<OdbcStatementLike> {
      let stmt: StatementSync | null = null
      let boundParams: SQLInputValue[] = []

      return {
        async prepare(sql: string) {
          stmt = db.prepare(sql)
        },
        async bind(params: OdbcParam[]) {
          boundParams = toSqliteParams(params)
        },
        async execute() {
          if (!stmt) {
            throw new Error('Statement has not been prepared')
          }
          const columns = mapSqliteColumns(stmt)
          if (columns.length > 0) {
            const rows = stmt
              .all(...boundParams)
              .map((row) =>
                toPlainRow<Record<string, unknown>>(
                  row as Record<string, unknown>,
                ),
              )
            return makeResult(rows, { columns })
          }
          const res = stmt.run(...boundParams)
          lastInsertRowid = Number(res.lastInsertRowid)
          return makeResult([], { count: Number(res.changes) })
        },
        async close() {
          stmt = null
          boundParams = []
        },
      }
    },

    async callProcedure() {
      throw new Error(
        'Stored procedures are not supported by the in-memory database',
      )
    },

    async beginTransaction() {
      db.exec('BEGIN')
    },

    async commit() {
      db.exec('COMMIT')
    },

    async rollback() {
      db.exec('ROLLBACK')
    },

    async close() {
      if (!closed) {
        closed = true
        db.close()
      }
    },
  }
}

function createMockIfs(): Ifs {
  return {
    createReadStream() {
      return Readable.from([])
    },
    createWriteStream() {
      return new Writable({
        write(_chunk, _encoding, callback) {
          callback()
        },
      })
    },
    async listFiles() {
      return []
    },
    async moveFile() {
      return false
    },
    async deleteFile() {
      return false
    },
    async fileMetadata() {
      return { exists: false, length: 0 }
    },
  }
}

function quoteSqliteIdentifier(name: string): string {
  return `"${name.replace(/"/g, '""')}"`
}

function matchesSqlLike(value: string, pattern: string): boolean {
  const escaped = pattern.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
  const regexStr = '^' + escaped.replace(/%/g, '.*').replace(/_/g, '.') + '$'
  return new RegExp(regexStr, 'i').test(value)
}

export function createInMemoryConnection(logger: Logger): InMemoryConnection {
  const sqliteConn = createSqliteOdbcConnection()
  const instance = createConnection(sqliteConn, logger, {
    insertList: insertListReturning,
    inMemory: true,
  })
  const pgmMockRegistry: Record<string, PgmMock> = {}

  function getTablesAsStream(params: GetTablesParams = {}): Db2ReadStream {
    const conditions = ["type IN ('table', 'view')", "name NOT LIKE 'sqlite_%'"]
    const sqlParams: string[] = []

    if (params.schema) {
      conditions.push("'main' LIKE ?")
      sqlParams.push(params.schema)
    }
    if (params.table) {
      conditions.push('name LIKE ?')
      sqlParams.push(params.table)
    }

    const sql = `SELECT 'main' AS "schema", name AS "table", '' AS "remarks" FROM sqlite_master WHERE ${conditions.join(' AND ')} ORDER BY name`
    const cursorPromise = (
      sqliteConn.query(sql, sqlParams, {
        cursor: true,
        fetchSize: 100,
      }) as Promise<OdbcCursorLike>
    ).catch(handleError({ sql, params: sqlParams }))

    return new Db2ReadStream({
      cursorPromise,
      trim: true,
      objectMode: true,
      logger,
    })
  }

  async function getColumns(
    params: GetColumnsParams = {},
  ): Promise<Metadata[]> {
    const conditions = ["type IN ('table', 'view')", "name NOT LIKE 'sqlite_%'"]
    const sqlParams: string[] = []

    if (params.schema) {
      conditions.push("'main' LIKE ?")
      sqlParams.push(params.schema)
    }
    if (params.table) {
      conditions.push('name LIKE ?')
      sqlParams.push(params.table)
    }

    const tablesSql = `SELECT name FROM sqlite_master WHERE ${conditions.join(' AND ')} ORDER BY name`
    const tables = await instance.query<{ name: string }>(tablesSql, sqlParams)

    const columns: Metadata[] = []
    for (const { name: tableName } of tables) {
      const pragmaRows = await instance.query<{
        name: string
        type: string
      }>(`PRAGMA table_info(${quoteSqliteIdentifier(tableName)})`)
      for (const col of pragmaRows) {
        if (params.columns && !matchesSqlLike(col.name, params.columns)) {
          continue
        }
        const mapped = mapDeclaredType(col.type || null)
        columns.push({
          name: col.name,
          typeName: odbcDataTypeToName(mapped.dataType),
          precision: mapped.columnSize,
          scale: mapped.decimalDigits,
        })
      }
    }
    return columns
  }

  async function getPrimaryKeys(
    params: GetPrimaryKeysParams = {},
  ): Promise<PrimaryKeyMetadata[]> {
    const conditions = ["type IN ('table', 'view')", "name NOT LIKE 'sqlite_%'"]
    const sqlParams: string[] = []

    if (params.schema) {
      conditions.push("LOWER('main') = LOWER(?)")
      sqlParams.push(params.schema)
    }
    if (params.table) {
      conditions.push('LOWER(name) = LOWER(?)')
      sqlParams.push(params.table)
    }

    const tablesSql = `SELECT name FROM sqlite_master WHERE ${conditions.join(' AND ')} ORDER BY name`
    const tables = await instance.query<{ name: string }>(tablesSql, sqlParams)

    const keys: PrimaryKeyMetadata[] = []
    for (const { name: tableName } of tables) {
      const pragmaRows = await instance.query<{
        name: string
        pk: number
      }>(`PRAGMA table_info(${quoteSqliteIdentifier(tableName)})`)
      const pkRows = pragmaRows
        .filter((col) => Number(col.pk) > 0)
        .sort((a, b) => Number(a.pk) - Number(b.pk))
      for (const col of pkRows) {
        keys.push({ name: col.name })
      }
    }
    return keys
  }

  function defineProgram<
    TParams = Record<string, unknown>,
    TResult = Record<string, unknown>,
  >(options: ProgramDefinitionOptions): ProgramRunner<TParams, TResult> {
    return (params: TParams, timeout = 3): Promise<TResult> => {
      const mockFunc = pgmMockRegistry[options.programName]
      if (mockFunc) {
        const res = mockFunc(params, timeout)
        return Promise.resolve(res) as Promise<TResult>
      }
      return Promise.resolve(params as unknown as TResult)
    }
  }

  function pgm<
    TParams = Record<string, unknown>,
    TResult = Record<string, unknown>,
  >(
    programName: string,
    paramsSchema: PgmParamType[],
    libraryName?: string,
  ): ProgramRunner<TParams, TResult> {
    return defineProgram<TParams, TResult>({
      programName,
      paramsSchema,
      libraryName,
    })
  }

  const inMemoryConnection: InMemoryConnection = {
    ...instance,
    getTablesAsStream,
    getColumns,
    getPrimaryKeys,
    defineProgram,
    pgm,
    createDataQ() {
      throw new Error('Data queues are not supported by the in-memory database')
    },
    createKeyedDataQ() {
      throw new Error('Data queues are not supported by the in-memory database')
    },
    async openMessageFile() {
      throw new Error(
        'Message files are not supported by the in-memory database',
      )
    },
    async openMessageQ() {
      throw new Error(
        'Message queues are not supported by the in-memory database',
      )
    },
    ifs() {
      return createMockIfs()
    },
    mockPgm(programName, func) {
      pgmMockRegistry[programName] = func
      return inMemoryConnection
    },
  }

  return inMemoryConnection
}
