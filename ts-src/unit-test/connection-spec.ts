import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { once } from 'node:events'
import { Readable } from 'node:stream'
import { pipeline } from 'node:stream/promises'
import { isOops } from 'oops-error'
import {
  createConnection,
  createPoolConnection,
  OdbcConnectionLike,
  OdbcCursorLike,
  OdbcPoolLike,
  OdbcResultLike,
  OdbcStatementLike,
  parseJsonArray,
  pool,
} from '../index.js'
import { createDefaultLogger } from '../lib/logger.js'

function makeResult<T>(
  rows: T[],
  meta: { count?: number; columns?: OdbcResultLike['columns'] } = {},
): OdbcResultLike<T> {
  const arr = [...rows] as OdbcResultLike<T>
  if (meta.count !== undefined) arr.count = meta.count
  if (meta.columns !== undefined) arr.columns = meta.columns
  return arr
}

function createMockCursor<T>(
  chunks: OdbcResultLike<T>[],
  onClose?: () => void,
): OdbcCursorLike<T> {
  let index = 0
  const cursor: OdbcCursorLike<T> = {
    noData: false,
    async fetch() {
      if (index >= chunks.length) {
        cursor.noData = true
        return makeResult<T>([])
      }
      const chunk = chunks[index++]
      if (index >= chunks.length) {
        cursor.noData = true
      }
      return chunk
    },
    async close() {
      onClose?.()
    },
  }
  return cursor
}

interface MockConnectionState {
  queries: Array<{ sql: string; params?: unknown[]; options?: unknown }>
  preparedSql: string[]
  boundParams: unknown[][]
  began: number
  committed: number
  rolledBack: number
  closed: number
  cursorClosed: number
}

function createMockOdbcConnection(
  overrides: Partial<OdbcConnectionLike> = {},
): { conn: OdbcConnectionLike; state: MockConnectionState } {
  const state: MockConnectionState = {
    queries: [],
    preparedSql: [],
    boundParams: [],
    began: 0,
    committed: 0,
    rolledBack: 0,
    closed: 0,
    cursorClosed: 0,
  }

  const conn: OdbcConnectionLike = {
    async query(sql, params, options) {
      state.queries.push({ sql, params, options })
      if (options?.cursor) {
        return createMockCursor(
          [
            makeResult([{ ID: 1, NAME: 'Alice   ' }], {
              columns: [
                {
                  name: 'ID',
                  dataType: 4,
                  columnSize: 10,
                  decimalDigits: 0,
                  nullable: false,
                },
                {
                  name: 'NAME',
                  dataType: 1,
                  columnSize: 20,
                  decimalDigits: 0,
                  nullable: true,
                },
              ],
            }),
            makeResult([{ ID: 2, NAME: 'Bob     ' }]),
          ],
          () => {
            state.cursorClosed++
          },
        ) as any
      }
      if (sql.includes('IDENTITY_VAL_LOCAL()')) {
        return makeResult([{ ID: 99 }]) as any
      }
      return makeResult([{ ID: 1, NAME: 'Alice   ' }], { count: 1 }) as any
    },
    async createStatement() {
      const stmt: OdbcStatementLike = {
        async prepare(sql) {
          state.preparedSql.push(sql)
        },
        async bind(params) {
          state.boundParams.push(params)
        },
        async execute() {
          return makeResult([], { count: 1 })
        },
        async close() {},
      }
      return stmt
    },
    async callProcedure(_catalog, _schema, _name, _params) {
      return makeResult([{ OUT_VAL: 'OK   ' }]) as any
    },
    async beginTransaction() {
      state.began++
    },
    async commit() {
      state.committed++
    },
    async rollback() {
      state.rolledBack++
    },
    async close() {
      state.closed++
    },
    ...overrides,
  }

  return { conn, state }
}

describe('Connection & Pool', () => {
  const logger = createDefaultLogger()

  it('executes query with trailing whitespace trimming by default', async () => {
    const { conn, state } = createMockOdbcConnection()
    const db = createConnection(conn, logger)

    const rows = await db.query<{ ID: number; NAME: string }>(
      'SELECT ID, NAME FROM USERS WHERE ID = ?',
      [1],
    )
    assert.deepEqual(rows, [{ ID: 1, NAME: 'Alice' }])
    assert.deepEqual(state.queries[0].params, [1])

    const untrimmed = await db.query<{ ID: number; NAME: string }>(
      'SELECT ID, NAME FROM USERS WHERE ID = ?',
      [1],
      { trim: false },
    )
    assert.deepEqual(untrimmed, [{ ID: 1, NAME: 'Alice   ' }])
  })

  it('wraps ODBC errors in oops-error with sql, params, and sqlError', async () => {
    const odbcErr = Object.assign(new Error('ODBC failure'), {
      odbcErrors: [
        {
          state: '42S02',
          code: -204,
          message: 'USERS in MYLIB type *FILE not found.',
        },
      ],
    })
    const { conn } = createMockOdbcConnection({
      async query() {
        throw odbcErr
      },
    })
    const db = createConnection(conn, logger)

    await assert.rejects(
      () => db.query('SELECT * FROM USERS WHERE ID = ?', [42]),
      (err: unknown) => {
        assert.ok(isOops(err))
        assert.equal(err.category, 'ProgrammerError')
        assert.equal(err.context?.sql, 'SELECT * FROM USERS WHERE ID = ?')
        assert.deepEqual(err.context?.params, [42])
        assert.deepEqual(err.context?.sqlError, {
          sqlState: '42S02',
          errorCode: -204,
        })
        assert.match(err.message, /42S02/)
        return true
      },
    )
  })

  it('executes update and returns affected row count', async () => {
    const { conn } = createMockOdbcConnection({
      async query() {
        return makeResult([], { count: 3 }) as any
      },
    })
    const db = createConnection(conn, logger)
    const updated = await db.update('UPDATE USERS SET ACTIVE = ?', [true])
    assert.equal(updated, 3)
  })

  it('executes batchUpdate using prepared statements when available', async () => {
    const { conn, state } = createMockOdbcConnection()
    const db = createConnection(conn, logger)

    const counts = await db.batchUpdate('INSERT INTO USERS (NAME) VALUES (?)', [
      ['Alice'],
      ['Bob'],
    ])
    assert.deepEqual(counts, [1, 1])
    assert.deepEqual(state.preparedSql, ['INSERT INTO USERS (NAME) VALUES (?)'])
    assert.deepEqual(state.boundParams, [['Alice'], ['Bob']])
  })

  it('executes batchUpdate using query fallback when createStatement is absent', async () => {
    const { conn, state } = createMockOdbcConnection({
      createStatement: undefined,
    })
    const db = createConnection(conn, logger)

    const counts = await db.batchUpdate('INSERT INTO USERS (NAME) VALUES (?)', [
      ['Alice'],
      ['Bob'],
    ])
    assert.deepEqual(counts, [1, 1])
    assert.equal(state.queries.length, 2)
  })

  it('runs insertAndGetId on a single pooled connection and releases it', async () => {
    const { conn, state } = createMockOdbcConnection()
    let connectCount = 0
    const mockPool: OdbcPoolLike = {
      async connect() {
        connectCount++
        return conn
      },
      async query() {
        return makeResult([]) as any
      },
      async close() {},
    }

    const db = createPoolConnection(mockPool, logger)
    const id = await db.insertAndGetId('INSERT INTO USERS (NAME) VALUES (?)', [
      'Alice',
    ])

    assert.equal(id, 99)
    assert.equal(connectCount, 1)
    assert.equal(state.queries.length, 2)
    assert.equal(state.closed, 1)
  })

  it('inserts multiple rows via insertList using NEW TABLE', async () => {
    const { conn, state } = createMockOdbcConnection({
      async query(sql, params) {
        state.queries.push({ sql, params })
        return makeResult([{ ID: 10 }, { ID: 11 }]) as any
      },
    })
    const db = createConnection(conn, logger)

    const ids = await db.insertList('USERS', 'ID', [
      { NAME: 'Alice' },
      { NAME: 'Bob' },
    ])
    assert.deepEqual(ids, [10, 11])
    assert.equal(
      state.queries[0].sql,
      'SELECT ID FROM NEW TABLE(INSERT INTO USERS (NAME) VALUES (?), (?))',
    )
    assert.deepEqual(state.queries[0].params, ['Alice', 'Bob'])
  })

  it('streams rows via createReadStream and closes cursor & pooled connection', async () => {
    const { conn, state } = createMockOdbcConnection()
    const mockPool: OdbcPoolLike = {
      async connect() {
        return conn
      },
      async query() {
        return makeResult([]) as any
      },
      async close() {},
    }

    const db = createPoolConnection(mockPool, logger)
    const stream = db.createReadStream('SELECT ID, NAME FROM USERS')
    const rows: unknown[] = []
    await pipeline(stream, parseJsonArray(), async (parsed) => {
      for await (const row of parsed) {
        rows.push(row)
      }
    })

    assert.deepEqual(rows, [
      { ID: 1, NAME: 'Alice' },
      { ID: 2, NAME: 'Bob' },
    ])
    assert.equal(state.cursorClosed, 1)
    assert.equal(state.closed, 1)
  })

  it('supports execute() with asIterable and metadata immediately after execute()', async () => {
    const { conn, state } = createMockOdbcConnection()
    const db = createConnection(conn, logger)

    const stmt = await db.execute('SELECT ID, NAME FROM USERS')
    assert.equal(stmt.isQuery(), true)

    const metadata = await stmt.metadata()
    assert.deepEqual(metadata, [
      { name: 'ID', typeName: 'INTEGER', precision: 10, scale: 0 },
      { name: 'NAME', typeName: 'CHAR', precision: 20, scale: 0 },
    ])

    const rows: unknown[][] = []
    for await (const row of stmt.asIterable()) {
      rows.push(row)
    }

    assert.deepEqual(rows, [
      [1, 'Alice'],
      [2, 'Bob'],
    ])
    assert.equal(state.cursorClosed, 1)
  })

  it('buffers and flushes rows in createWriteStream', async () => {
    const { conn, state } = createMockOdbcConnection()
    const db = createConnection(conn, logger)

    const ws = db.createWriteStream('INSERT INTO USERS (NAME) VALUES (?)', {
      bufferSize: 2,
    })

    await new Promise<void>((resolve, reject) => {
      ws.on('finish', resolve)
      ws.on('error', reject)
      ws.write(['Alice'])
      ws.write(['Bob'])
      ws.write(['Charlie'])
      ws.end()
    })

    assert.equal(state.boundParams.length, 3)
    assert.equal(state.preparedSql.length, 2)
  })

  it('calls stored procedures via callProcedure', async () => {
    const { conn } = createMockOdbcConnection()
    const db = createConnection(conn, logger)

    const res = await db.callProcedure<{ OUT_VAL: string }>('MYLIB', 'MYPROC', [
      'arg1',
    ])
    assert.deepEqual(res, [{ OUT_VAL: 'OK' }])
  })

  it('commits transactions on success and rolls back on error (releasing pooled connection)', async () => {
    const { conn, state } = createMockOdbcConnection()
    const mockPool: OdbcPoolLike = {
      async connect() {
        return conn
      },
      async query() {
        return makeResult([]) as any
      },
      async close() {},
    }

    const db = createPoolConnection(mockPool, logger)

    const result = await db.transaction(async (tx) => {
      await tx.update('UPDATE USERS SET NAME = ?', ['Alice'])
      return 'done'
    })
    assert.equal(result, 'done')
    assert.equal(state.began, 1)
    assert.equal(state.committed, 1)
    assert.equal(state.rolledBack, 0)
    assert.equal(state.closed, 1)

    await assert.rejects(
      () =>
        db.transaction(async () => {
          throw new Error('boom')
        }),
      /boom/,
    )
    assert.equal(state.began, 2)
    assert.equal(state.committed, 1)
    assert.equal(state.rolledBack, 1)
    assert.equal(state.closed, 2)
  })

  it('accepts interface-typed rows in insertList and rejects invalid property types', async () => {
    interface Row {
      NAME: string
      STAMP: Date
    }
    const { conn, state } = createMockOdbcConnection({
      async query(sql, params) {
        state.queries.push({ sql, params })
        return makeResult([{ ID: 123 }]) as any
      },
    })
    const db = createConnection(conn, logger)
    const rows: Row[] = [{ NAME: 'iface', STAMP: new Date(2024, 0, 15, 10, 0) }]
    const ids = await db.insertList('USERS', 'ID', rows)
    assert.deepEqual(ids, [123])

    interface BadRow {
      NAME: { nested: true }
    }
    const badRows: BadRow[] = []
    // @ts-expect-error property type is not a valid Param
    await db.insertList('USERS', 'ID', badRows)
  })

  it('returns empty array for empty batchUpdate', async () => {
    const { conn, state } = createMockOdbcConnection()
    const db = createConnection(conn, logger)
    const res = await db.batchUpdate('INSERT INTO USERS (NAME) VALUES (?)', [])
    assert.deepEqual(res, [])
    assert.equal(state.preparedSql.length, 0)
    assert.equal(state.queries.length, 0)
  })

  it('wraps batchUpdate errors in oops-error and closes statement', async () => {
    let stmtClosed = 0
    const { conn } = createMockOdbcConnection({
      async createStatement() {
        return {
          async prepare() {},
          async bind() {},
          async execute() {
            throw new Error('data exception: invalid datetime format')
          },
          async close() {
            stmtClosed++
          },
        }
      },
    })
    const db = createConnection(conn, logger)
    const sql = 'INSERT INTO USERS (NAME, START) VALUES (?, ?)'
    const params = [['foo', 'bad-date']]

    await assert.rejects(
      () => db.batchUpdate(sql, params),
      (err: unknown) => {
        assert.ok(isOops(err))
        assert.equal(err.message, 'data exception: invalid datetime format')
        assert.equal(err.context?.sql, sql)
        assert.deepEqual(err.context?.params, params)
        return true
      },
    )
    assert.equal(stmtClosed, 1)
  })

  it('supports execute() with asArray, asStream, asObjectStream, and early close()', async () => {
    const { conn, state } = createMockOdbcConnection()
    const db = createConnection(conn, logger)

    const stmt1 = await db.execute('SELECT ID, NAME FROM USERS')
    assert.equal(stmt1.isQuery(), true)
    const arr = await stmt1.asArray()
    assert.deepEqual(arr, [
      [1, 'Alice'],
      [2, 'Bob'],
    ])
    assert.equal(state.cursorClosed, 1)

    const stmt2 = await db.execute('SELECT ID, NAME FROM USERS')
    const rows: unknown[] = []
    await pipeline(
      stmt2.asStream({ bufferSize: 1 }),
      parseJsonArray(),
      async (parsed) => {
        for await (const row of parsed) {
          rows.push(row)
        }
      },
    )
    assert.deepEqual(rows, [
      [1, 'Alice'],
      [2, 'Bob'],
    ])
    assert.equal(state.cursorClosed, 2)

    const stmt3 = await db.execute('SELECT ID, NAME FROM USERS')
    const objStream = await stmt3.asObjectStream({ trim: false })
    const objects: unknown[] = []
    for await (const row of objStream) {
      objects.push(row)
    }
    assert.deepEqual(objects, [
      { ID: 1, NAME: 'Alice   ' },
      { ID: 2, NAME: 'Bob     ' },
    ])
    assert.equal(state.cursorClosed, 3)

    const stmt4 = await db.execute('SELECT ID, NAME FROM USERS')
    await stmt4.close()
    await stmt4.close()
    assert.equal(state.cursorClosed, 4)
  })

  it('supports execute() for non-query DML with isQuery() and updated() releasing pooled connection', async () => {
    const { conn, state } = createMockOdbcConnection({
      async query(sql, params, options) {
        state.queries.push({ sql, params, options })
        return makeResult([], { count: 3 }) as any
      },
    })
    const mockPool: OdbcPoolLike = {
      async connect() {
        return conn
      },
      async query() {
        return makeResult([]) as any
      },
      async close() {},
    }
    const db = createPoolConnection(mockPool, logger)

    const stmt = await db.execute('UPDATE USERS SET NAME = ? WHERE ID = ?', [
      'Alice',
      1,
    ])
    assert.equal(stmt.isQuery(), false)
    assert.deepEqual(await stmt.metadata(), [])
    const count = await stmt.updated()
    assert.equal(count, 3)
    assert.equal(state.closed, 1)
    assert.equal(state.queries[0].options, undefined)
  })

  it('releases pooled connection when execute() or createReadStream() fails', async () => {
    const { conn, state } = createMockOdbcConnection({
      async query() {
        throw new Error('syntax error')
      },
    })
    const mockPool: OdbcPoolLike = {
      async connect() {
        return conn
      },
      async query() {
        return makeResult([]) as any
      },
      async close() {},
    }
    const db = createPoolConnection(mockPool, logger)

    await assert.rejects(
      () => db.execute('SELECT * FROM BAD-SQL'),
      (err: unknown) => {
        assert.ok(isOops(err))
        assert.equal(err.context?.sql, 'SELECT * FROM BAD-SQL')
        return true
      },
    )
    assert.equal(state.closed, 1)

    const stream = db.createReadStream('SELECT * FROM BAD-SQL', ['a'])
    stream.resume()
    const [err] = await once(stream, 'error')
    assert.ok(isOops(err))
    assert.equal(err.context?.sql, 'SELECT * FROM BAD-SQL')
    assert.deepEqual(err.context?.params, ['a'])
    assert.equal(state.closed, 2)
  })

  it('pipes Readable into createWriteStream via stream pipeline', async () => {
    const { conn, state } = createMockOdbcConnection()
    const db = createConnection(conn, logger)

    let c = 97
    const dataStream = new Readable({
      objectMode: true,
      read() {
        if (c > 122) {
          this.push(null)
          return
        }
        this.push([String.fromCharCode(c++)])
      },
    })

    const ws = db.createWriteStream('INSERT INTO USERS (NAME) VALUES (?)', {
      bufferSize: 10,
    })
    await pipeline(dataStream, ws)
    assert.equal(state.boundParams.length, 26)
    assert.equal(state.preparedSql.length, 3)
  })

  it('supports batchUpdate inside a transaction and closes connection/pool', async () => {
    const { conn, state } = createMockOdbcConnection()
    let poolClosed = 0
    const mockPool: OdbcPoolLike = {
      async connect() {
        return conn
      },
      async query() {
        return makeResult([]) as any
      },
      async close() {
        poolClosed++
      },
    }
    const db = createPoolConnection(mockPool, logger)

    const counts = await db.transaction((tx) =>
      tx.batchUpdate('INSERT INTO USERS (NAME) VALUES (?)', [['Foo'], ['Bar']]),
    )
    assert.deepEqual(counts, [1, 1])
    assert.equal(state.began, 1)
    assert.equal(state.committed, 1)
    assert.equal(state.closed, 1)

    await db.close()
    assert.equal(poolClosed, 1)
  })

  it('reports isInMemory() as false on connections and inside transactions', async () => {
    const { conn } = createMockOdbcConnection()
    const directDb = createConnection(conn, logger)
    assert.equal(directDb.isInMemory(), false)
    const directTxInMemory = await directDb.transaction(async (tx) =>
      tx.isInMemory(),
    )
    assert.equal(directTxInMemory, false)

    const mockPool: OdbcPoolLike = {
      async connect() {
        return conn
      },
      async query() {
        return makeResult([]) as any
      },
      async close() {},
    }
    const poolDb = createPoolConnection(mockPool, logger)
    assert.equal(poolDb.isInMemory(), false)
    const poolTxInMemory = await poolDb.transaction(async (tx) =>
      tx.isInMemory(),
    )
    assert.equal(poolTxInMemory, false)
  })

  describe('lazy pool initialization', () => {
    it('defers factory call until first operation and caches the pool', async () => {
      const { conn } = createMockOdbcConnection()
      let factoryCalls = 0
      let poolClosed = 0
      const mockPool: OdbcPoolLike = {
        async connect() {
          return conn
        },
        async query() {
          return makeResult([]) as any
        },
        async close() {
          poolClosed++
        },
      }

      const db = createPoolConnection(async () => {
        factoryCalls++
        return mockPool
      }, logger)

      assert.equal(factoryCalls, 0)

      await Promise.all([db.query('SELECT 1'), db.query('SELECT 2')])
      assert.equal(factoryCalls, 1)

      await db.query('SELECT 3')
      assert.equal(factoryCalls, 1)

      await db.close()
      assert.equal(poolClosed, 1)
    })

    it('close() before first operation does not initialize the pool', async () => {
      let factoryCalls = 0
      const db = createPoolConnection(async () => {
        factoryCalls++
        throw new Error('should not be called')
      }, logger)

      await db.close()
      assert.equal(factoryCalls, 0)

      await assert.rejects(() => db.query('SELECT 1'), /Pool has been closed/)
      assert.equal(factoryCalls, 0)
    })

    it('close() during in-flight initialization closes the pool and rejects waiter', async () => {
      const { conn } = createMockOdbcConnection()
      let poolClosed = 0
      let resolveFactory!: (p: OdbcPoolLike) => void
      const mockPool: OdbcPoolLike = {
        async connect() {
          return conn
        },
        async query() {
          return makeResult([]) as any
        },
        async close() {
          poolClosed++
        },
      }

      const db = createPoolConnection(
        () =>
          new Promise<OdbcPoolLike>((resolve) => {
            resolveFactory = resolve
          }),
        logger,
      )

      const queryPromise = db.query('SELECT 1')
      const closePromise = db.close()

      resolveFactory(mockPool)

      await closePromise
      assert.equal(poolClosed, 1)
      await assert.rejects(() => queryPromise, /Pool has been closed/)
    })

    it('surfaces OperationalError on connection failure and allows retry', async () => {
      const { conn } = createMockOdbcConnection()
      let attempts = 0
      const mockPool: OdbcPoolLike = {
        async connect() {
          return conn
        },
        async query() {
          return makeResult([]) as any
        },
        async close() {},
      }

      const db = createPoolConnection(async () => {
        attempts++
        if (attempts === 1) {
          throw Object.assign(new Error('Error connecting to database'), {
            odbcErrors: [
              {
                state: '08001',
                code: 11001,
                message: 'Communication link failure',
              },
            ],
          })
        }
        return mockPool
      }, logger)

      await assert.rejects(
        () => db.query('SELECT 1'),
        (err: unknown) => {
          assert.ok(isOops(err))
          assert.equal(err.category, 'OperationalError')
          return true
        },
      )
      assert.equal(attempts, 1)

      const rows = await db.query('SELECT 1')
      assert.equal(attempts, 2)
      assert.ok(Array.isArray(rows))

      await db.close()
    })

    it('pool() returns Connection synchronously and close() is safe before use', async () => {
      const db = pool({ host: 'nohost' })
      assert.equal(db.isInMemory(), false)
      await db.close()
    })
  })
})
