import { handleError } from './handleError.js'
import { Logger } from './logger.js'
import {
  OdbcConnectionLike,
  OdbcCursorLike,
  OdbcResultLike,
} from './odbcAdapter.js'
import { normalizeParams, trimRowStrings } from './params.js'
import { Db2ReadStream } from './readStream.js'
import { insertListInOneStatement } from './sqlutil.js'
import {
  BaseConnection,
  ColumnMetadata,
  Param,
  ReadStreamOptions,
  Statement,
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

function mapColumns(result?: OdbcResultLike): ColumnMetadata[] {
  if (!result?.columns) {
    return []
  }
  return result.columns.map((c) => ({
    name: c.name,
    dataType: c.dataType,
    columnSize: c.columnSize,
    decimalDigits: c.decimalDigits,
    nullable: Boolean(c.nullable),
  }))
}

export function createBaseConnection(
  executor: OdbcExecutor,
  logger: Logger,
): BaseConnection {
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
      return insertListInOneStatement(baseConnection, tableName, idColumn, rows)
    },

    async execute(
      sql: string,
      params: Param[] = [],
      options: ReadStreamOptions = {},
    ): Promise<Statement> {
      const normalized = normalizeParams(params)
      const fetchSize = options.fetchSize ?? 100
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
        const cursor = (await acquired.conn.query(sql, normalized, {
          cursor: true,
          fetchSize,
        })) as OdbcCursorLike

        let closed = false
        let cachedMetadata: ColumnMetadata[] = []

        const close = async () => {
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

        const statement: Statement = {
          metadata() {
            return cachedMetadata
          },
          async asArray<T = Record<string, unknown>>(): Promise<T[]> {
            const rows: T[] = []
            try {
              while (!cursor.noData) {
                const chunk = await cursor.fetch()
                if (cachedMetadata.length === 0) {
                  cachedMetadata = mapColumns(chunk)
                }
                if (!chunk || chunk.length === 0) {
                  break
                }
                for (const row of chunk) {
                  rows.push(trimRowStrings(row as T, trim))
                }
              }
              return rows
            } catch (err) {
              return handleError({ sql, params })(err)
            } finally {
              await close()
            }
          },
          asIterable<T = Record<string, unknown>>(): AsyncIterable<T> {
            return {
              async *[Symbol.asyncIterator]() {
                try {
                  while (!cursor.noData) {
                    const chunk = await cursor.fetch()
                    if (cachedMetadata.length === 0) {
                      cachedMetadata = mapColumns(chunk)
                    }
                    if (!chunk || chunk.length === 0) {
                      break
                    }
                    for (const row of chunk) {
                      yield trimRowStrings(row as T, trim)
                    }
                  }
                } catch (err) {
                  handleError({ sql, params })(err)
                } finally {
                  await close()
                }
              },
            }
          },
          asStream(streamOptions?: ReadStreamOptions) {
            return new Db2ReadStream({
              cursorPromise: Promise.resolve(cursor),
              trim: streamOptions?.trim ?? trim,
              logger,
              onClose: async () => {
                if (!closed) {
                  closed = true
                  await acquired?.release()
                }
              },
            })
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
  }

  return baseConnection
}
