import assert from 'node:assert/strict'
import { once } from 'node:events'
import { describe, it } from 'node:test'
import { isOops } from 'oops-error'
import { createConnection, createPoolConnection } from '../lib/connection.js'
import { Logger } from '../lib/logger.js'
import {
  OdbcConnectionLike,
  OdbcCursorLike,
  OdbcPoolLike,
  OdbcResultLike,
} from '../lib/odbcAdapter.js'
import { Db2ReadStream } from '../lib/readStream.js'

function silentLogger(): Logger {
  return {
    debug: () => {},
    info: () => {},
    warn: () => {},
    error: () => {},
  }
}

function makeResult<T>(rows: T[]): OdbcResultLike<T> {
  return [...rows] as OdbcResultLike<T>
}

interface RecordedQuery {
  sql: string
  params?: unknown[]
  options?: { cursor?: boolean; fetchSize?: number }
}

function createMockCursor(chunks: Record<string, unknown>[][]) {
  let index = 0
  let closeCalls = 0
  const cursor: OdbcCursorLike = {
    noData: false,
    fetch: async () => {
      if (index >= chunks.length) {
        cursor.noData = true
        return makeResult([])
      }
      const chunk = chunks[index++]
      if (index >= chunks.length) {
        cursor.noData = true
      }
      return makeResult(chunk)
    },
    close: async () => {
      closeCalls++
    },
  }
  return {
    cursor,
    closeCalls: () => closeCalls,
  }
}

function createMockOdbc(opts: {
  queryResult?: Record<string, unknown>[]
  cursorChunks?: Record<string, unknown>[][]
  queryError?: Error
}) {
  const queries: RecordedQuery[] = []
  let connCloseCalls = 0
  let lastCursor: ReturnType<typeof createMockCursor> | undefined

  const conn: OdbcConnectionLike = {
    query: async <T = Record<string, unknown>>(
      sql: string,
      params?: unknown[],
      options?: { cursor?: boolean; fetchSize?: number },
    ) => {
      queries.push({ sql, params, options })
      if (opts.queryError) {
        throw opts.queryError
      }
      if (options?.cursor) {
        lastCursor = createMockCursor(opts.cursorChunks ?? [])
        return lastCursor.cursor as unknown as OdbcCursorLike<T>
      }
      return makeResult((opts.queryResult ?? []) as T[])
    },
    callProcedure: async <T = Record<string, unknown>>() => makeResult<T>([]),
    beginTransaction: async () => {},
    commit: async () => {},
    rollback: async () => {},
    close: async () => {
      connCloseCalls++
    },
  }

  const pool: OdbcPoolLike = {
    connect: async () => conn,
    query: async <T = Record<string, unknown>>(
      sql: string,
      params?: unknown[],
    ) => (await conn.query<T>(sql, params as any)) as OdbcResultLike<T>,
    close: async () => {},
  }

  return {
    conn,
    pool,
    queries,
    connCloseCalls: () => connCloseCalls,
    cursorCloseCalls: () => lastCursor?.closeCalls() ?? 0,
  }
}

describe('metadata methods (ODBC)', () => {
  describe('getTablesAsStream', () => {
    it('queries QSYS2.SYSTABLES with schema and table LIKE filters and trims fields', async () => {
      const mock = createMockOdbc({
        cursorChunks: [
          [
            {
              TABLE_SCHEMA: 'QSYS2   ',
              TABLE_NAME: 'SYSTABLES   ',
              TABLE_TEXT: 'System tables   ',
            },
            {
              TABLE_SCHEMA: 'QSYS2',
              TABLE_NAME: 'SYSCOLUMNS',
              TABLE_TEXT: null,
            },
          ],
        ],
      })
      const db = createPoolConnection(mock.pool, silentLogger())
      const stream = db.getTablesAsStream({
        schema: 'QSYS2',
        table: 'SYS%',
      })

      const rows: unknown[] = []
      for await (const row of stream) {
        rows.push(row)
      }

      assert.deepStrictEqual(rows, [
        { schema: 'QSYS2', table: 'SYSTABLES', remarks: 'System tables' },
        { schema: 'QSYS2', table: 'SYSCOLUMNS', remarks: '' },
      ])
      assert.equal(mock.queries.length, 1)
      assert.match(mock.queries[0].sql, /FROM QSYS2\.SYSTABLES/)
      assert.match(mock.queries[0].sql, /TABLE_SCHEMA LIKE \?/)
      assert.match(mock.queries[0].sql, /TABLE_NAME LIKE \?/)
      assert.deepStrictEqual(mock.queries[0].params, ['QSYS2', 'SYS%'])
      assert.equal(mock.queries[0].options?.cursor, true)
      assert.equal(mock.cursorCloseCalls(), 1)
      assert.equal(mock.connCloseCalls(), 1)
    })

    it('omits WHERE clause when no schema or table filter is given', async () => {
      const mock = createMockOdbc({ cursorChunks: [[]] })
      const db = createPoolConnection(mock.pool, silentLogger())
      const rows: unknown[] = []
      for await (const row of db.getTablesAsStream()) {
        rows.push(row)
      }

      assert.deepStrictEqual(rows, [])
      assert.doesNotMatch(mock.queries[0].sql, /WHERE/)
      assert.deepStrictEqual(mock.queries[0].params, [])
    })

    it('releases cursor and pooled connection on early destroy()', async () => {
      const mock = createMockOdbc({
        cursorChunks: [
          [{ TABLE_SCHEMA: 'S', TABLE_NAME: 'T1', TABLE_TEXT: '' }],
          [{ TABLE_SCHEMA: 'S', TABLE_NAME: 'T2', TABLE_TEXT: '' }],
        ],
      })
      const db = createPoolConnection(mock.pool, silentLogger())
      const stream = db.getTablesAsStream({ schema: 'S' })
      await once(stream, 'data')
      stream.destroy()
      await once(stream, 'close')

      assert.equal(mock.cursorCloseCalls(), 1)
      assert.equal(mock.connCloseCalls(), 1)
    })

    it('releases cursor and pooled connection on early close()', async () => {
      const mock = createMockOdbc({
        cursorChunks: [
          [{ TABLE_SCHEMA: 'S', TABLE_NAME: 'T1', TABLE_TEXT: '' }],
          [{ TABLE_SCHEMA: 'S', TABLE_NAME: 'T2', TABLE_TEXT: '' }],
        ],
      })
      const db = createPoolConnection(mock.pool, silentLogger())
      const stream = db.getTablesAsStream({ schema: 'S' }) as Db2ReadStream
      stream.on('error', () => assert.fail('must not emit error'))
      stream.close()
      stream.resume()
      await once(stream, 'end')

      assert.equal(mock.cursorCloseCalls(), 1)
      assert.equal(mock.connCloseCalls(), 1)
    })

    it('closes cursor but does NOT close underlying direct connection on end, destroy(), or close()', async () => {
      const mock = createMockOdbc({
        cursorChunks: [
          [{ TABLE_SCHEMA: 'QSYS2', TABLE_NAME: 'SYSTABLES', TABLE_TEXT: '' }],
        ],
      })
      const db = createConnection(mock.conn, silentLogger())

      // Normal end
      const rows: unknown[] = []
      for await (const row of db.getTablesAsStream({ schema: 'QSYS2' })) {
        rows.push(row)
      }
      assert.equal(rows.length, 1)
      assert.equal(mock.cursorCloseCalls(), 1)
      assert.equal(mock.connCloseCalls(), 0)

      // Early destroy
      const s2 = db.getTablesAsStream({ schema: 'QSYS2' })
      s2.destroy()
      await once(s2, 'close')
      assert.equal(mock.cursorCloseCalls(), 1)
      assert.equal(mock.connCloseCalls(), 0)

      // Early close
      const s3 = db.getTablesAsStream({ schema: 'QSYS2' }) as Db2ReadStream
      s3.close()
      s3.resume()
      await once(s3, 'end')
      assert.equal(mock.cursorCloseCalls(), 1)
      assert.equal(mock.connCloseCalls(), 0)
    })

    it('releases pooled connection and emits oops-error when query fails', async () => {
      const mock = createMockOdbc({
        queryError: new Error('SQL0204 SYSTABLES not found'),
      })
      const db = createPoolConnection(mock.pool, silentLogger())
      const stream = db.getTablesAsStream({ schema: 'BAD' })
      stream.resume()

      const [err] = await once(stream, 'error')
      assert.ok(isOops(err))
      assert.equal(mock.connCloseCalls(), 1)
    })
  })

  describe('getColumns', () => {
    it('queries QSYS2.SYSCOLUMNS and returns Metadata[]', async () => {
      const mock = createMockOdbc({
        queryResult: [
          {
            COLUMN_NAME: 'ID   ',
            DATA_TYPE: 'DECIMAL   ',
            LENGTH: 15,
            NUMERIC_SCALE: 0,
            COLUMN_TEXT: null,
          },
          {
            COLUMN_NAME: 'NAME',
            DATA_TYPE: 'VARCHAR',
            LENGTH: 300,
            NUMERIC_SCALE: null,
            COLUMN_TEXT: 'Full name   ',
          },
        ],
      })
      const db = createPoolConnection(mock.pool, silentLogger())
      const cols = await db.getColumns({
        schema: 'MYLIB',
        table: 'MYTBL',
        columns: '%',
      })

      assert.deepStrictEqual(cols, [
        { name: 'ID', typeName: 'DECIMAL', precision: 15, scale: 0 },
        {
          name: 'NAME',
          typeName: 'VARCHAR',
          precision: 300,
          scale: 0,
          remarks: 'Full name',
        },
      ])
      assert.equal(mock.queries.length, 1)
      assert.match(mock.queries[0].sql, /FROM QSYS2\.SYSCOLUMNS/)
      assert.match(mock.queries[0].sql, /TABLE_SCHEMA LIKE \?/)
      assert.match(mock.queries[0].sql, /TABLE_NAME LIKE \?/)
      assert.match(mock.queries[0].sql, /COLUMN_NAME LIKE \?/)
      assert.deepStrictEqual(mock.queries[0].params, ['MYLIB', 'MYTBL', '%'])
      assert.equal(mock.connCloseCalls(), 1)
    })

    it('wraps query errors with oops-error', async () => {
      const mock = createMockOdbc({ queryError: new Error('columns failed') })
      const db = createConnection(mock.conn, silentLogger())
      await assert.rejects(
        () => db.getColumns({ table: 'MYTBL' }),
        (err: unknown) => {
          assert.ok(isOops(err))
          return true
        },
      )
    })
  })

  describe('getPrimaryKeys', () => {
    it('queries QSYS2.SYSKEYCST joined with QSYS2.SYSCST ordered by ORDINAL_POSITION', async () => {
      const mock = createMockOdbc({
        queryResult: [{ COLUMN_NAME: 'ORG_ID   ' }, { COLUMN_NAME: 'USER_ID' }],
      })
      const db = createPoolConnection(mock.pool, silentLogger())
      const keys = await db.getPrimaryKeys({
        schema: 'MYLIB',
        table: 'USERS',
      })

      assert.deepStrictEqual(keys, [{ name: 'ORG_ID' }, { name: 'USER_ID' }])
      assert.equal(mock.queries.length, 1)
      assert.match(mock.queries[0].sql, /FROM QSYS2\.SYSKEYCST/)
      assert.match(mock.queries[0].sql, /JOIN QSYS2\.SYSCST/)
      assert.match(mock.queries[0].sql, /CONSTRAINT_TYPE = 'PRIMARY KEY'/)
      assert.match(mock.queries[0].sql, /ORDER BY k\.ORDINAL_POSITION/)
      assert.deepStrictEqual(mock.queries[0].params, ['MYLIB', 'USERS'])
      assert.equal(mock.connCloseCalls(), 1)
    })

    it('wraps query errors with oops-error', async () => {
      const mock = createMockOdbc({ queryError: new Error('pk failed') })
      const db = createConnection(mock.conn, silentLogger())
      await assert.rejects(
        () => db.getPrimaryKeys({ table: 'USERS' }),
        (err: unknown) => {
          assert.ok(isOops(err))
          return true
        },
      )
    })
  })
})
