import { Readable } from 'node:stream'
import { handleError } from './handleError.js'
import { Logger } from './logger.js'
import {
  OdbcColumnMeta,
  OdbcConnectionLike,
  OdbcCursorLike,
  OdbcResultLike,
} from './odbcAdapter.js'
import { normalizeParams, trimRowStrings } from './params.js'
import { Db2ReadStream } from './readStream.js'
import { insertListInOneStatement } from './sqlutil.js'
import {
  BaseConnection,
  Metadata,
  Param,
  ReadStreamOptions,
  Statement,
  StatementStreamOptions,
} from './types.js'
import { createDb2WriteStream } from './writeStream.js'

export interface OdbcExecutor {
  /** Execute a callback with a dedicated ODBC connection (released automatically when done). */
  withConnection: <T>(
    fn: (conn: OdbcConnectionLike) => Promise<T>,
  ) => Promise<T>
  /** Acquire a connection for long-lived operations (cursors/streams) with a release callback. */
  acquireConnection: () => Promise<{
    conn: OdbcConnectionLike
    release: () => Promise<void>
  }>
}

export type InsertListFn = <T extends { [K in keyof T]: Param }>(
  connection: Pick<BaseConnection, 'query'>,
  tableName: string,
  idColumn: string,
  rows: T[],
) => Promise<number[]>

export interface BaseConnectionOptions {
  insertList?: InsertListFn
  inMemory?: boolean
}

const ODBC_TYPE_NAMES: Record<number, string> = {
  [-10]: 'WLONGVARCHAR',
  [-9]: 'WVARCHAR',
  [-8]: 'WCHAR',
  [-7]: 'BIT',
  [-6]: 'TINYINT',
  [-5]: 'BIGINT',
  [-4]: 'LONGVARBINARY',
  [-3]: 'VARBINARY',
  [-2]: 'BINARY',
  [-1]: 'LONGVARCHAR',
  1: 'CHAR',
  2: 'NUMERIC',
  3: 'DECIMAL',
  4: 'INTEGER',
  5: 'SMALLINT',
  6: 'FLOAT',
  7: 'REAL',
  8: 'DOUBLE',
  9: 'DATETIME',
  12: 'VARCHAR',
  16: 'BOOLEAN',
  91: 'DATE',
  92: 'TIME',
  93: 'TIMESTAMP',
}

export function odbcDataTypeToName(
  dataType: number,
  dataTypeName?: string,
): string {
  const mapped = ODBC_TYPE_NAMES[dataType]
  if (mapped) {
    return mapped
  }
  if (dataTypeName) {
    return dataTypeName
      .trim()
      .toUpperCase()
      .replace(/^SQL_TYPE_/, '')
      .replace(/^SQL_/, '')
  }
  return 'UNKNOWN'
}

function mapColumns(columns?: OdbcColumnMeta[]): Metadata[] {
  if (!columns) {
    return []
  }
  return columns.map((c) => ({
    name: c.name,
    typeName: odbcDataTypeToName(c.dataType, c.dataTypeName),
    precision: c.columnSize,
    scale: c.decimalDigits,
  }))
}

const QUERY_START_RE =
  /^(?:SELECT|VALUES|WITH|TABLE|SHOW|EXPLAIN|DESCRIBE|PRAGMA)\b/i
const RETURNING_RE = /\bRETURNING\b/i

function stripLeadingSqlComments(sql: string): string {
  let s = sql.trimStart()
  while (true) {
    if (s.startsWith('--')) {
      const nl = s.indexOf('\n')
      if (nl === -1) {
        return ''
      }
      s = s.slice(nl + 1).trimStart()
    } else if (s.startsWith('/*')) {
      const end = s.indexOf('*/')
      if (end === -1) {
        return ''
      }
      s = s.slice(end + 2).trimStart()
    } else {
      break
    }
  }
  return s
}

function isQuerySql(sql: string): boolean {
  const cleaned = stripLeadingSqlComments(sql)
  if (QUERY_START_RE.test(cleaned)) {
    return true
  }
  const withoutStrings = cleaned.replace(/'(?:''|[^'])*'/g, "''")
  return RETURNING_RE.test(withoutStrings)
}

function rowToTuple(
  row: Record<string, unknown>,
  columnNames: string[] | undefined,
  trim: boolean,
): unknown[] {
  const trimmed = trimRowStrings(row, trim)
  if (columnNames && columnNames.length > 0) {
    return columnNames.map((name) => trimmed[name])
  }
  return Object.values(trimmed)
}

export function createBaseConnection(
  executor: OdbcExecutor,
  logger: Logger,
  options: BaseConnectionOptions = {},
): BaseConnection {
  const insertListFn = options.insertList ?? insertListInOneStatement
  const inMemory = options.inMemory ?? false
  const baseConnection: BaseConnection = {
    async query<T = Record<string, unknown>>(
      sql: string,
      params: Param[] = [],
      options?: { trim?: boolean },
    ): Promise<T[]> {
      const normalized = normalizeParams(params)
      const trim = options?.trim !== undefined ? options.trim : true
      logger.debug(
        { sql, state: 'starting', parameterCount: normalized.length },
        'Executing DB2 ODBC query',
      )
      const startTime = process.hrtime.bigint()
      try {
        const result = await executor.withConnection(
          (conn) =>
            conn.query<T>(sql, normalized) as Promise<OdbcResultLike<T>>,
        )
        const rows = Array.from(result, (row) => trimRowStrings(row, trim))
        logger.info(
          {
            sql,
            state: 'finished',
            duration: Number(process.hrtime.bigint() - startTime),
            parameterCount: normalized.length,
            resultSize: rows.length,
          },
          'DB2 ODBC query executed',
        )
        return rows
      } catch (err) {
        return handleError({ sql, params })(err)
      }
    },

    async update(sql: string, params: Param[] = []): Promise<number> {
      const normalized = normalizeParams(params)
      logger.info(
        { sql, state: 'starting', parameterCount: normalized.length },
        'Executing DB2 ODBC update',
      )
      const startTime = process.hrtime.bigint()
      try {
        const result = await executor.withConnection(
          (conn) => conn.query(sql, normalized) as Promise<OdbcResultLike>,
        )
        const count = typeof result.count === 'number' ? result.count : 0
        logger.info(
          {
            sql,
            state: 'finished',
            duration: Number(process.hrtime.bigint() - startTime),
            parameterCount: normalized.length,
            result: count,
          },
          'DB2 ODBC update executed',
        )
        return count
      } catch (err) {
        return handleError({ sql, params })(err)
      }
    },

    async batchUpdate(
      sql: string,
      paramsList: Param[][] = [],
    ): Promise<number[]> {
      if (paramsList.length === 0) {
        return []
      }
      logger.info(
        { sql, state: 'starting', parameterCount: paramsList.length },
        'Executing DB2 ODBC batch update',
      )
      const startTime = process.hrtime.bigint()
      try {
        const counts = await executor.withConnection(async (conn) => {
          const results: number[] = []
          if (conn.createStatement) {
            const stmt = await conn.createStatement()
            try {
              await stmt.prepare(sql)
              for (const rowParams of paramsList) {
                await stmt.bind(normalizeParams(rowParams))
                const res = await stmt.execute()
                results.push(typeof res.count === 'number' ? res.count : 0)
              }
            } finally {
              await stmt.close()
            }
          } else {
            for (const rowParams of paramsList) {
              const res = (await conn.query(
                sql,
                normalizeParams(rowParams),
              )) as OdbcResultLike
              results.push(typeof res.count === 'number' ? res.count : 0)
            }
          }
          return results
        })
        logger.info(
          {
            sql,
            state: 'finished',
            duration: Number(process.hrtime.bigint() - startTime),
            parameterCount: paramsList.length,
            result: counts,
          },
          'DB2 ODBC batch update executed',
        )
        return counts
      } catch (err) {
        return handleError({ sql, params: paramsList })(err)
      }
    },

    async insertAndGetId(sql: string, params: Param[] = []): Promise<number> {
      const normalized = normalizeParams(params)
      logger.info(
        { sql, state: 'starting', parameterCount: normalized.length },
        'Executing DB2 ODBC insert and get id',
      )
      const startTime = process.hrtime.bigint()
      try {
        const id = await executor.withConnection(async (conn) => {
          await conn.query(sql, normalized)
          const idResult = (await conn.query<Record<string, unknown>>(
            'SELECT IDENTITY_VAL_LOCAL() AS ID FROM SYSIBM.SYSDUMMY1',
          )) as OdbcResultLike<Record<string, unknown>>
          const first = idResult[0]
          const rawId = first?.ID ?? first?.id
          return Number(rawId)
        })
        logger.info(
          {
            sql,
            state: 'finished',
            duration: Number(process.hrtime.bigint() - startTime),
            parameterCount: normalized.length,
          },
          'DB2 ODBC insert and get id executed',
        )
        return id
      } catch (err) {
        return handleError({ sql, params })(err)
      }
    },

    insertList<T extends { [K in keyof T]: Param }>(
      tableName: string,
      idColumn: string,
      rows: T[],
    ): Promise<number[]> {
      return insertListFn(baseConnection, tableName, idColumn, rows)
    },

    async execute(
      sql: string,
      params: Param[] = [],
      options: StatementStreamOptions = {},
    ): Promise<Statement> {
      const normalized = normalizeParams(params)
      const fetchSize = options.fetchSize ?? options.bufferSize ?? 100
      const trim = options.trim ?? true
      logger.debug(
        { sql, state: 'starting', parameterCount: normalized.length },
        'Executing DB2 ODBC statement',
      )

      let acquired: {
        conn: OdbcConnectionLike
        release: () => Promise<void>
      } | null = null

      try {
        acquired = await executor.acquireConnection()

        if (!isQuerySql(sql)) {
          const result = (await acquired.conn.query(
            sql,
            normalized,
          )) as OdbcResultLike
          const affectedCount =
            typeof result.count === 'number' ? result.count : 0
          let closed = false

          const close = async () => {
            if (closed) {
              return
            }
            closed = true
            await acquired?.release()
          }

          const statement: Statement = {
            isQuery: () => false,
            async metadata() {
              return []
            },
            async asArray() {
              await close()
              return []
            },
            asIterable() {
              return {
                [Symbol.asyncIterator]() {
                  return {
                    async next() {
                      await close()
                      return { done: true as const, value: undefined }
                    },
                  }
                },
              }
            },
            asStream() {
              const stream = Readable.from(['[]'])
              stream.on('end', () => {
                void close()
              })
              return stream
            },
            async asObjectStream() {
              await close()
              return Readable.from([], { objectMode: true })
            },
            async updated() {
              await close()
              return affectedCount
            },
            close,
          }
          return statement
        }

        const cursor = (await acquired.conn.query(sql, normalized, {
          cursor: true,
          fetchSize,
        })) as OdbcCursorLike

        let closed = false
        let cachedMetadata: Metadata[] | null = cursor.columns
          ? mapColumns(cursor.columns)
          : null
        const prefetchedChunks: OdbcResultLike[] = []
        let activeStream: Db2ReadStream | undefined

        const close = async () => {
          if (activeStream) {
            activeStream.close()
            return
          }
          if (closed) {
            return
          }
          closed = true
          try {
            await cursor.close()
          } finally {
            await acquired?.release()
          }
        }

        const fetchNextChunk = async (): Promise<OdbcResultLike> => {
          if (prefetchedChunks.length > 0) {
            return prefetchedChunks.shift()!
          }
          const chunk = await cursor.fetch()
          if (cachedMetadata === null && chunk?.columns) {
            cachedMetadata = mapColumns(chunk.columns)
          }
          return chunk
        }

        const hasNoData = (): boolean =>
          prefetchedChunks.length === 0 && Boolean(cursor.noData)

        const wrappedCursor: OdbcCursorLike = {
          get noData() {
            return hasNoData()
          },
          fetch: fetchNextChunk,
          close: () => cursor.close(),
        }

        const getMetadata = async (): Promise<Metadata[]> => {
          if (cachedMetadata !== null) {
            return cachedMetadata
          }
          if (closed || cursor.noData) {
            cachedMetadata = []
            return cachedMetadata
          }
          try {
            const chunk = await cursor.fetch()
            cachedMetadata = mapColumns(chunk?.columns)
            if (chunk && chunk.length > 0) {
              prefetchedChunks.push(chunk)
            }
            return cachedMetadata
          } catch (err) {
            return handleError({ sql, params })(err)
          }
        }

        const getColumnNames = (): string[] | undefined =>
          cachedMetadata && cachedMetadata.length > 0
            ? cachedMetadata.map((m) => m.name)
            : undefined

        const statement: Statement = {
          isQuery: () => true,
          metadata: getMetadata,
          async asArray(): Promise<unknown[][]> {
            const startTime = process.hrtime.bigint()
            const rows: unknown[][] = []
            try {
              while (!hasNoData()) {
                const chunk = await fetchNextChunk()
                if (!chunk || chunk.length === 0) {
                  break
                }
                const columnNames = getColumnNames()
                for (const row of chunk) {
                  rows.push(rowToTuple(row, columnNames, trim))
                }
              }
              logger.info(
                {
                  sql,
                  state: 'finished',
                  duration: Number(process.hrtime.bigint() - startTime),
                  parameterCount: normalized.length,
                  resultSize: rows.length,
                },
                'DB2 ODBC query executed',
              )
              return rows
            } catch (err) {
              return handleError({ sql, params })(err)
            } finally {
              await close()
            }
          },
          asIterable(): AsyncIterable<unknown[]> {
            const startTime = process.hrtime.bigint()
            return {
              async *[Symbol.asyncIterator]() {
                try {
                  while (!hasNoData()) {
                    const chunk = await fetchNextChunk()
                    if (!chunk || chunk.length === 0) {
                      break
                    }
                    const columnNames = getColumnNames()
                    for (const row of chunk) {
                      yield rowToTuple(row, columnNames, trim)
                    }
                  }
                  logger.info(
                    {
                      sql,
                      state: 'finished',
                      duration: Number(process.hrtime.bigint() - startTime),
                      parameterCount: normalized.length,
                    },
                    'DB2 ODBC query as iterable executed',
                  )
                } catch (err) {
                  handleError({ sql, params })(err)
                } finally {
                  await close()
                }
              },
            }
          },
          asStream(streamOptions?: StatementStreamOptions) {
            const startTime = process.hrtime.bigint()
            const chunkSize =
              streamOptions?.fetchSize ?? streamOptions?.bufferSize
            activeStream = new Db2ReadStream({
              cursorPromise: Promise.resolve(wrappedCursor),
              trim: streamOptions?.trim ?? trim,
              rowMode: 'array',
              columnNames: getColumnNames(),
              chunkSize,
              logger,
              onClose: async () => {
                if (!closed) {
                  closed = true
                  await acquired?.release()
                }
              },
            })
            activeStream.on('end', () => {
              logger.info(
                {
                  sql,
                  state: 'finished',
                  duration: Number(process.hrtime.bigint() - startTime),
                  parameterCount: normalized.length,
                },
                'DB2 ODBC query as stream ended',
              )
            })
            return activeStream
          },
          async asObjectStream(streamOptions?: StatementStreamOptions) {
            const startTime = process.hrtime.bigint()
            activeStream = new Db2ReadStream({
              cursorPromise: Promise.resolve(wrappedCursor),
              trim: streamOptions?.trim ?? trim,
              objectMode: true,
              logger,
              onClose: async () => {
                if (!closed) {
                  closed = true
                  await acquired?.release()
                }
              },
            })
            activeStream.on('end', () => {
              logger.info(
                {
                  sql,
                  state: 'finished',
                  duration: Number(process.hrtime.bigint() - startTime),
                  parameterCount: normalized.length,
                },
                'DB2 ODBC query as object stream ended',
              )
            })
            return activeStream
          },
          async updated() {
            await close()
            return 0
          },
          close,
        }

        return statement
      } catch (err) {
        if (acquired) {
          await acquired.release().catch(() => {})
        }
        return handleError({ sql, params })(err)
      }
    },

    createReadStream(
      sql: string,
      params: Param[] = [],
      options: ReadStreamOptions = {},
    ) {
      const normalized = normalizeParams(params)
      const fetchSize = options.fetchSize ?? 100
      const trim = options.trim ?? true
      logger.debug(
        { sql, state: 'starting', parameterCount: normalized.length },
        'Executing DB2 ODBC query as stream',
      )
      const startTime = process.hrtime.bigint()

      let releaseFn: (() => Promise<void>) | undefined
      const cursorPromise = executor
        .acquireConnection()
        .then(async ({ conn, release }) => {
          releaseFn = release
          try {
            return (await conn.query(sql, normalized, {
              cursor: true,
              fetchSize,
            })) as OdbcCursorLike
          } catch (err) {
            await release().catch(() => {})
            releaseFn = undefined
            throw err
          }
        })
        .catch(handleError({ sql, params }))

      const stream = new Db2ReadStream({
        cursorPromise,
        trim,
        logger,
        onClose: async () => {
          if (releaseFn) {
            const fn = releaseFn
            releaseFn = undefined
            await fn()
          }
        },
      })

      stream.on('end', () => {
        logger.info(
          {
            sql,
            state: 'finished',
            duration: Number(process.hrtime.bigint() - startTime),
            parameterCount: normalized.length,
          },
          'DB2 ODBC query as stream ended',
        )
      })

      return stream
    },

    createWriteStream(sql: string, options) {
      logger.debug(
        { sql, state: 'starting' },
        'Executing DB2 ODBC write stream',
      )
      const startTime = process.hrtime.bigint()
      const stream = createDb2WriteStream(
        baseConnection.batchUpdate,
        sql,
        options?.bufferSize,
      )
      stream.on('finish', () => {
        logger.info(
          {
            sql,
            state: 'finished',
            duration: Number(process.hrtime.bigint() - startTime),
          },
          'DB2 ODBC write stream ended',
        )
      })
      return stream
    },

    async callProcedure<T = Record<string, unknown>>(
      schema: string | null,
      procedure: string,
      params: Param[] = [],
    ): Promise<T[]> {
      const normalized = normalizeParams(params)
      const sql = `CALL ${schema ? `${schema}.` : ''}${procedure}`
      logger.debug(
        { sql, state: 'starting', parameterCount: normalized.length },
        'Calling DB2 ODBC stored procedure',
      )
      const startTime = process.hrtime.bigint()
      try {
        const result = await executor.withConnection((conn) =>
          conn.callProcedure<T>(null, schema, procedure, normalized),
        )
        const rows = Array.from(result, (row) => trimRowStrings(row, true))
        logger.info(
          {
            sql,
            state: 'finished',
            duration: Number(process.hrtime.bigint() - startTime),
            parameterCount: normalized.length,
            resultSize: rows.length,
          },
          'DB2 ODBC stored procedure executed',
        )
        return rows
      } catch (err) {
        return handleError({ sql, params })(err)
      }
    },

    isInMemory() {
      return inMemory
    },
  }

  return baseConnection
}
