import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import { createDefaultLogger } from '../lib/logger.js'
import {
  OdbcConnectionLike,
  OdbcDriver,
  OdbcResultLike,
} from '../lib/odbcAdapter.js'
import { createOdbcPool, isConnectionError } from '../lib/pool.js'

interface FakeConn extends OdbcConnectionLike {
  id: number
  dead: boolean
  closeThrows: boolean
  closeCount: number
  cancelCount: number
}

function makeResult<T>(rows: T[]): OdbcResultLike<T> {
  return [...rows] as OdbcResultLike<T>
}

function createFakeDriver() {
  let nextId = 1
  const created: FakeConn[] = []
  let failNextConnect: Error | null = null

  const driver: OdbcDriver = {
    async connect() {
      if (failNextConnect) {
        const err = failNextConnect
        failNextConnect = null
        throw err
      }
      const id = nextId++
      const conn: FakeConn = {
        id,
        dead: false,
        closeThrows: false,
        closeCount: 0,
        cancelCount: 0,
        async query(sql) {
          if (conn.dead) {
            throw Object.assign(new Error('Communication link failure'), {
              odbcErrors: [
                {
                  state: '08S01',
                  code: 10054,
                  message: 'Communication link failure',
                },
              ],
            })
          }
          if (sql.includes('SYSDUMMY1')) {
            return makeResult([{ JOB: `10000${id}/QUSER/QZDASOINIT` }]) as any
          }
          return makeResult([{ CONN_ID: id }]) as any
        },
        async callProcedure() {
          return makeResult([]) as any
        },
        async cancel() {
          conn.cancelCount++
        },
        async beginTransaction() {},
        async commit() {},
        async rollback() {},
        async close() {
          conn.closeCount++
          if (conn.closeThrows || conn.dead) {
            throw new Error(
              '[odbc] Error ending potential transactions when closing the connection',
            )
          }
        },
      }
      created.push(conn)
      return conn
    },
    async pool() {
      throw new Error('driver.pool should not be called by createOdbcPool')
    },
  }

  return {
    driver,
    created,
    setFailNextConnect(err: Error | null) {
      failNextConnect = err
    },
  }
}

describe('createOdbcPool', () => {
  const logger = createDefaultLogger()

  it('skips a dead idle connection and opens a fresh one', async () => {
    const { driver, created } = createFakeDriver()
    const odbcPool = await createOdbcPool(
      driver,
      { connectionString: 'DSN=TEST' },
      logger,
    )
    assert.equal(created.length, 1)

    // Kill the idle connection on the server
    created[0].dead = true

    const res = await odbcPool.query<{ CONN_ID: number }>('SELECT 1')
    assert.equal(res[0].CONN_ID, 2)
    assert.equal(created.length, 2)
    assert.equal(created[0].closeCount, 1)

    await odbcPool.close()
    assert.equal(created[1].closeCount, 1)
  })

  it('skips several dead connections in the pool', async () => {
    const { driver, created } = createFakeDriver()
    const odbcPool = await createOdbcPool(
      driver,
      { connectionString: 'DSN=TEST' },
      logger,
    )

    // Check out 4 connections concurrently and return them all
    const leases = await Promise.all([
      odbcPool.connect(),
      odbcPool.connect(),
      odbcPool.connect(),
      odbcPool.connect(),
    ])
    assert.equal(created.length, 4)
    await Promise.all(leases.map((c) => c.close()))

    // Kill all 4 connections
    for (const c of created) {
      c.dead = true
    }

    const res = await odbcPool.query<{ CONN_ID: number }>('SELECT 1')
    assert.equal(res[0].CONN_ID, 5)
    assert.equal(created.length, 5)

    await odbcPool.close()
  })

  it('closes cleanly even when idle connections fail to close', async () => {
    const { driver, created } = createFakeDriver()
    const odbcPool = await createOdbcPool(
      driver,
      { connectionString: 'DSN=TEST', initialSize: 2 },
      logger,
    )
    created[0].closeThrows = true
    created[1].closeThrows = true

    await assert.doesNotReject(() => odbcPool.close())
    assert.equal(created[0].closeCount, 1)
    assert.equal(created[1].closeCount, 1)
  })

  it('discards a connection that hits an 08xxx error instead of returning it', async () => {
    const { driver, created } = createFakeDriver()
    const odbcPool = await createOdbcPool(
      driver,
      { connectionString: 'DSN=TEST' },
      logger,
    )

    const conn = await odbcPool.connect()
    created[0].dead = true
    await assert.rejects(() => conn.query('SELECT 1'), /Communication link/)
    await conn.close()

    // Connection 1 was discarded, so next connect opens connection 2 directly
    const conn2 = await odbcPool.connect()
    const res = (await conn2.query('SELECT 1')) as OdbcResultLike<{
      CONN_ID: number
    }>
    assert.equal(res[0].CONN_ID, 2)
    await conn2.close()
    await odbcPool.close()
  })

  it('respects maxSize and wakes queued waiters on release or discard', async () => {
    const { driver, created } = createFakeDriver()
    const odbcPool = await createOdbcPool(
      driver,
      { connectionString: 'DSN=TEST', initialSize: 1, maxSize: 1 },
      logger,
    )

    const first = await odbcPool.connect()
    let secondResolved = false
    const secondPromise = odbcPool.connect().then((c) => {
      secondResolved = true
      return c
    })

    await new Promise((r) => setTimeout(r, 10))
    assert.equal(secondResolved, false)

    // Kill first connection so release discards it and opens a new one for waiter
    created[0].dead = true
    await assert.rejects(() => first.query('SELECT 1'))
    await first.close()

    const second = await secondPromise
    assert.equal(secondResolved, true)
    assert.equal(created.length, 2)
    await second.close()
    await odbcPool.close()
  })

  it('rejects pool creation when initial connect fails', async () => {
    const { driver, setFailNextConnect } = createFakeDriver()
    setFailNextConnect(new Error('host not found'))
    await assert.rejects(
      () => createOdbcPool(driver, { connectionString: 'DSN=BAD' }, logger),
      /host not found/,
    )
  })

  it('supports reuseConnections: false', async () => {
    const { driver, created } = createFakeDriver()
    const odbcPool = await createOdbcPool(
      driver,
      { connectionString: 'DSN=TEST', reuseConnections: false },
      logger,
    )
    const c1 = await odbcPool.connect()
    await c1.close()
    assert.equal(created[0].closeCount, 1)

    const c2 = await odbcPool.connect()
    assert.equal(created.length, 2)
    await c2.close()
    await odbcPool.close()
  })

  it('forwards cancel() to the underlying connection until released', async () => {
    const { driver, created } = createFakeDriver()
    const odbcPool = await createOdbcPool(
      driver,
      { connectionString: 'DSN=TEST' },
      logger,
    )

    const conn = await odbcPool.connect()
    assert.equal(typeof conn.cancel, 'function')
    assert.equal(conn.getJobName?.(), '100001/QUSER/QZDASOINIT')
    await conn.cancel!()
    assert.equal(created[0].cancelCount, 1)

    await conn.close()
    assert.equal(conn.getJobName?.(), undefined)
    await conn.cancel!()
    assert.equal(created[0].cancelCount, 1)

    await odbcPool.close()
  })

  it('detects connection errors via SQLSTATE 08xxx or message', () => {
    assert.equal(
      isConnectionError({ odbcErrors: [{ state: '08S01', code: 0 }] }),
      true,
    )
    assert.equal(
      isConnectionError({ odbcErrors: [{ state: '08003', code: 0 }] }),
      true,
    )
    assert.equal(
      isConnectionError({ odbcErrors: [{ state: '42S02', code: -204 }] }),
      false,
    )
    assert.equal(
      isConnectionError(new Error('Connection has already been closed!')),
      true,
    )
    assert.equal(isConnectionError(new Error('table not found')), false)
  })
})
