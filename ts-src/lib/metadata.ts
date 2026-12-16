import { OdbcExecutor } from './baseConnection.js'
import { handleError } from './handleError.js'
import { Logger } from './logger.js'
import { OdbcCursorLike, OdbcResultLike } from './odbcAdapter.js'
import { Db2ReadStream } from './readStream.js'
import {
  GetColumnsParams,
  GetPrimaryKeysParams,
  GetTablesParams,
  Metadata,
  PrimaryKeyMetadata,
  TableMetadata,
} from './types.js'

function mapTableRow(row: Record<string, unknown>): TableMetadata {
  return {
    schema: String(row.schema ?? row.SCHEMA ?? row.TABLE_SCHEMA ?? '').trim(),
    table: String(row.table ?? row.TABLE ?? row.TABLE_NAME ?? '').trim(),
    remarks: String(row.remarks ?? row.REMARKS ?? row.TABLE_TEXT ?? '').trim(),
  }
}

function mapColumnRow(row: Record<string, unknown>): Metadata {
  const name = String(row.COLUMN_NAME ?? row.name ?? '').trim()
  const typeName = String(row.DATA_TYPE ?? row.typeName ?? '').trim()
  const precision = Number(row.LENGTH ?? row.PRECISION ?? row.precision ?? 0)
  const scale = Number(row.NUMERIC_SCALE ?? row.SCALE ?? row.scale ?? 0)
  const rawRemarks = row.COLUMN_TEXT ?? row.remarks
  const remarks =
    rawRemarks !== null && rawRemarks !== undefined
      ? String(rawRemarks).trim()
      : ''
  return remarks
    ? { name, typeName, precision, scale, remarks }
    : { name, typeName, precision, scale }
}

export function createMetadataMethods(executor: OdbcExecutor, logger: Logger) {
  return {
    getTablesAsStream(params: GetTablesParams = {}): Db2ReadStream {
      const conditions: string[] = []
      const sqlParams: string[] = []

      if (params.schema) {
        conditions.push('TABLE_SCHEMA LIKE ?')
        sqlParams.push(params.schema)
      }
      if (params.table) {
        conditions.push('TABLE_NAME LIKE ?')
        sqlParams.push(params.table)
      }

      const whereClause =
        conditions.length > 0 ? ` WHERE ${conditions.join(' AND ')}` : ''
      const sql = `SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TEXT FROM QSYS2.SYSTABLES${whereClause} ORDER BY TABLE_SCHEMA, TABLE_NAME`

      logger.debug(
        { sql, state: 'starting', parameterCount: sqlParams.length },
        'Executing DB2 ODBC getTablesAsStream',
      )
      const startTime = process.hrtime.bigint()

      let releaseFn: (() => Promise<void>) | undefined
      const cursorPromise = executor
        .acquireConnection()
        .then(async ({ conn, release }) => {
          releaseFn = release
          try {
            const rawCursor = (await conn.query(sql, sqlParams, {
              cursor: true,
              fetchSize: 100,
            })) as OdbcCursorLike
            const wrappedCursor: OdbcCursorLike<TableMetadata> = {
              get noData() {
                return rawCursor.noData
              },
              async fetch() {
                const chunk = await rawCursor.fetch()
                return Array.from(chunk, (row) =>
                  mapTableRow(row as Record<string, unknown>),
                ) as OdbcResultLike<TableMetadata>
              },
              close: () => rawCursor.close(),
            }
            return wrappedCursor as unknown as OdbcCursorLike
          } catch (err) {
            await release().catch(() => {})
            releaseFn = undefined
            throw err
          }
        })
        .catch(handleError({ sql, params: sqlParams }))

      const stream = new Db2ReadStream({
        cursorPromise,
        trim: true,
        objectMode: true,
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
            parameterCount: sqlParams.length,
          },
          'DB2 ODBC getTablesAsStream ended',
        )
      })

      return stream
    },

    async getColumns(params: GetColumnsParams = {}): Promise<Metadata[]> {
      const conditions: string[] = []
      const sqlParams: string[] = []

      if (params.schema) {
        conditions.push('TABLE_SCHEMA LIKE ?')
        sqlParams.push(params.schema)
      }
      if (params.table) {
        conditions.push('TABLE_NAME LIKE ?')
        sqlParams.push(params.table)
      }
      if (params.columns) {
        conditions.push('COLUMN_NAME LIKE ?')
        sqlParams.push(params.columns)
      }

      const whereClause =
        conditions.length > 0 ? ` WHERE ${conditions.join(' AND ')}` : ''
      const sql = `SELECT COLUMN_NAME, DATA_TYPE, LENGTH, NUMERIC_SCALE, COLUMN_TEXT FROM QSYS2.SYSCOLUMNS${whereClause} ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION`

      logger.debug(
        { sql, state: 'starting', parameterCount: sqlParams.length },
        'Executing DB2 ODBC getColumns',
      )
      const startTime = process.hrtime.bigint()
      try {
        const result = await executor.withConnection(
          (conn) =>
            conn.query<Record<string, unknown>>(sql, sqlParams) as Promise<
              OdbcResultLike<Record<string, unknown>>
            >,
        )
        const columns = Array.from(result, (row) => mapColumnRow(row))
        logger.info(
          {
            sql,
            state: 'finished',
            duration: Number(process.hrtime.bigint() - startTime),
            parameterCount: sqlParams.length,
            resultSize: columns.length,
          },
          'DB2 ODBC getColumns executed',
        )
        return columns
      } catch (err) {
        return handleError({ sql, params: sqlParams })(err)
      }
    },

    async getPrimaryKeys(
      params: GetPrimaryKeysParams = {},
    ): Promise<PrimaryKeyMetadata[]> {
      const conditions: string[] = ["c.CONSTRAINT_TYPE = 'PRIMARY KEY'"]
      const sqlParams: string[] = []

      if (params.schema) {
        conditions.push('k.TABLE_SCHEMA = ?')
        sqlParams.push(params.schema)
      }
      if (params.table) {
        conditions.push('k.TABLE_NAME = ?')
        sqlParams.push(params.table)
      }

      const sql = `SELECT k.COLUMN_NAME FROM QSYS2.SYSKEYCST k JOIN QSYS2.SYSCST c ON k.CONSTRAINT_SCHEMA = c.CONSTRAINT_SCHEMA AND k.CONSTRAINT_NAME = c.CONSTRAINT_NAME WHERE ${conditions.join(' AND ')} ORDER BY k.ORDINAL_POSITION`

      logger.debug(
        { sql, state: 'starting', parameterCount: sqlParams.length },
        'Executing DB2 ODBC getPrimaryKeys',
      )
      const startTime = process.hrtime.bigint()
      try {
        const result = await executor.withConnection(
          (conn) =>
            conn.query<Record<string, unknown>>(sql, sqlParams) as Promise<
              OdbcResultLike<Record<string, unknown>>
            >,
        )
        const keys = Array.from(result, (row) => ({
          name: String(row.COLUMN_NAME ?? row.name ?? '').trim(),
        }))
        logger.info(
          {
            sql,
            state: 'finished',
            duration: Number(process.hrtime.bigint() - startTime),
            parameterCount: sqlParams.length,
            resultSize: keys.length,
          },
          'DB2 ODBC getPrimaryKeys executed',
        )
        return keys
      } catch (err) {
        return handleError({ sql, params: sqlParams })(err)
      }
    },
  }
}
