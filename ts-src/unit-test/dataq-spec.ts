import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import { isOops } from 'oops-error'
import {
  createConnection,
  OdbcConnectionLike,
  OdbcResultLike,
} from '../index.js'
import { resolveDataQueueLocation } from '../lib/dataq.js'
import { createDefaultLogger } from '../lib/logger.js'

function makeResult<T>(rows: T[]): OdbcResultLike<T> {
  return [...rows] as OdbcResultLike<T>
}

function createMockConn(
  query: OdbcConnectionLike['query'],
): OdbcConnectionLike {
  return {
    query,
    async callProcedure() {
      return makeResult([]) as any
    },
    async beginTransaction() {},
    async commit() {},
    async rollback() {},
    async close() {},
  }
}

describe('resolveDataQueueLocation', () => {
  it('resolves name with default *LIBL or explicit library', () => {
    assert.deepEqual(resolveDataQueueLocation({ name: 'sdqs1' }), {
      name: 'SDQS1',
      library: '*LIBL',
    })
    assert.deepEqual(
      resolveDataQueueLocation({ name: ' mydq ', library: ' mylib ' }),
      {
        name: 'MYDQ',
        library: 'MYLIB',
      },
    )
  })

  it('resolves /QSYS.LIB paths', () => {
    assert.deepEqual(
      resolveDataQueueLocation({
        path: '/QSYS.LIB/MYLIB.LIB/MYDTAQ.DTAQ',
      }),
      {
        name: 'MYDTAQ',
        library: 'MYLIB',
      },
    )
    assert.deepEqual(
      resolveDataQueueLocation({
        path: '/qsys.lib/qsysdtaq.dtaq',
      }),
      {
        name: 'QSYSDTAQ',
        library: 'QSYS',
      },
    )
  })

  it('throws on invalid path or empty name', () => {
    assert.throws(
      () => resolveDataQueueLocation({ path: '/tmp/not-a-dtaq' }),
      /Invalid data queue path/,
    )
    assert.throws(
      () => resolveDataQueueLocation({ name: '   ' }),
      /must not be empty/,
    )
  })
})

describe('DataQ over QSYS2 SQL services', () => {
  const logger = createDefaultLogger()

  it('writes, peeks, and reads entries with expected SQL and parameters', async () => {
    const calls: Array<{ sql: string; params?: unknown[] }> = []
    const queue: string[] = []

    const conn = createMockConn(async (sql, params) => {
      calls.push({ sql, params })
      if (sql.includes('SEND_DATA_QUEUE')) {
        queue.push(String(params?.[0]))
        return makeResult([]) as any
      }
      if (sql.includes("REMOVE_MESSAGE => 'NO'")) {
        return makeResult(
          queue.length > 0 ? [{ MESSAGE_DATA: queue[0] }] : [],
        ) as any
      }
      if (sql.includes("REMOVE_MESSAGE => 'YES'")) {
        const next = queue.shift()
        return makeResult(
          next !== undefined ? [{ MESSAGE_DATA: next }] : [],
        ) as any
      }
      return makeResult([]) as any
    })

    const dq = createConnection(conn, logger).createDataQ({
      path: '/QSYS.LIB/MYLIB.LIB/MYDTAQ.DTAQ',
    })

    assert.equal(await dq.peek(), null)
    assert.equal(await dq.read(), null)

    await dq.write('ping  ')
    assert.equal(await dq.peek({ wait: 2 }), 'ping  ')
    assert.equal(await dq.read({ wait: 5 }), 'ping  ')
    assert.equal(await dq.read(), null)

    assert.deepEqual(calls[0].params, ['MYDTAQ', 'MYLIB', 0])
    assert.deepEqual(calls[2].params, ['ping  ', 'MYDTAQ', 'MYLIB'])
    assert.deepEqual(calls[3].params, ['MYDTAQ', 'MYLIB', 2])
    assert.deepEqual(calls[4].params, ['MYDTAQ', 'MYLIB', 5])
  })

  it('propagates ODBC errors as oops-error', async () => {
    const conn = createMockConn(async () => {
      throw Object.assign(new Error('ODBC error'), {
        odbcErrors: [
          {
            state: '42704',
            code: -204,
            message: 'Data queue NOSUCHDTAQ in QTEMP not found',
          },
        ],
      })
    })

    const dq = createConnection(conn, logger).createDataQ({
      path: '/QSYS.LIB/QTEMP.LIB/NOSUCHDTAQ.DTAQ',
    })

    await assert.rejects(
      dq.peek(),
      (err: unknown) => isOops(err) && err.message.includes('NOSUCHDTAQ'),
    )
  })
})

describe('KeyedDataQ over QSYS2 SQL services', () => {
  const logger = createDefaultLogger()

  it('writes and reads keyed entries and supports writeKeyLength responses', async () => {
    const calls: Array<{ sql: string; params?: unknown[] }> = []
    const entries = new Map<string, string[]>()

    const conn = createMockConn(async (sql, params) => {
      calls.push({ sql, params })
      if (sql.includes('SEND_DATA_QUEUE')) {
        const data = String(params?.[0])
        const key = String(params?.[3])
        const list = entries.get(key) ?? []
        list.push(data)
        entries.set(key, list)
        return makeResult([]) as any
      }
      if (sql.includes('RECEIVE_DATA_QUEUE')) {
        const key = String(params?.[3])
        const list = entries.get(key)
        const next = list?.shift()
        return makeResult(
          next !== undefined ? [{ MESSAGE_DATA: next }] : [],
        ) as any
      }
      return makeResult([]) as any
    })

    const dq = createConnection(conn, logger).createKeyedDataQ({
      name: 'SDQS1',
    })

    await dq.write('mytestkey', 'ping')
    assert.equal(await dq.read('mytestkey'), 'ping')
    // Default wait for keyed read is -1
    assert.deepEqual(calls[1].params, ['SDQS1', '*LIBL', -1, 'mytestkey'])

    // Response pattern with writeKeyLength
    await dq.write('reqkey', 'returnkey  ping')
    const res = await dq.read({ key: 'reqkey', wait: 1, writeKeyLength: 11 })
    assert.equal(res.data, 'ping')
    await res.write('pong')

    assert.equal(await dq.read({ key: 'returnkey  ', wait: 0 }), 'pong')
    // Verify wait: 0 is preserved (not turned into -1)
    assert.deepEqual(calls[5].params, ['SDQS1', '*LIBL', 0, 'returnkey  '])
  })

  it('rejects with timeout error containing key when no entry is returned', async () => {
    const conn = createMockConn(async () => makeResult([]) as any)
    const dq = createConnection(conn, logger).createKeyedDataQ({
      name: 'SDQS1',
    })

    await assert.rejects(
      dq.read({ key: 'mytestkey', wait: 1 }),
      (err: unknown) =>
        isOops(err) &&
        err.category === 'OperationalError' &&
        err.message.includes('timeout, key: mytestkey'),
    )
  })
})
