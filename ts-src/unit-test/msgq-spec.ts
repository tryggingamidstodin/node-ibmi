import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import { isOops } from 'oops-error'
import {
  createConnection,
  createPoolConnection,
  OdbcConnectionLike,
  OdbcPoolLike,
  OdbcResultLike,
} from '../index.js'
import { createDefaultLogger } from '../lib/logger.js'
import { openMessageQ, resolveMessageQLocation } from '../lib/msgq.js'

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

describe('resolveMessageQLocation', () => {
  it('resolves name with default *LIBL or explicit library', () => {
    assert.deepEqual(resolveMessageQLocation({ name: 'mymsgq' }), {
      name: 'MYMSGQ',
      library: '*LIBL',
    })
    assert.deepEqual(
      resolveMessageQLocation({ name: ' mymsgq ', library: ' mylib ' }),
      {
        name: 'MYMSGQ',
        library: 'MYLIB',
      },
    )
  })

  it('resolves /QSYS.LIB paths', () => {
    assert.deepEqual(
      resolveMessageQLocation({
        path: '/QSYS.LIB/MYLIB.LIB/MYMSGQ.MSGQ',
      }),
      { library: 'MYLIB', name: 'MYMSGQ' },
    )
    assert.deepEqual(
      resolveMessageQLocation({
        path: '/qsys.lib/qsysopr.msgq',
      }),
      { library: 'QSYS', name: 'QSYSOPR' },
    )
    assert.deepEqual(
      resolveMessageQLocation({
        path: '/QSYS.LIB/%LIBL%.LIB/MYMSGQ.MSGQ',
      }),
      { library: '*LIBL', name: 'MYMSGQ' },
    )
  })

  it('throws on invalid path or empty name', () => {
    assert.throws(
      () => resolveMessageQLocation({ path: '/tmp/not-a-msgq' }),
      /Invalid message queue path/,
    )
    assert.throws(
      () => resolveMessageQLocation({ name: '   ' }),
      /must not be empty/,
    )
  })
})

describe('openMessageQ over QSYS2 SQL services', () => {
  const logger = createDefaultLogger()

  it('sends informational messages and reads/removes them in FIFO order', async () => {
    const calls: Array<{ sql: string; params?: unknown[] }> = []
    const queue: Array<{ keyHex: string; text: string }> = []
    let nextKey = 1

    const conn = createMockConn(async (sql, params) => {
      calls.push({ sql, params })
      if (sql.includes('QCMDEXC')) {
        const cmd = String(params?.[0])
        if (cmd.startsWith('SNDMSG')) {
          const match =
            /^SNDMSG MSG\('(.*)'\) TOMSGQ\((.+)\) MSGTYPE\(\*INFO\)$/.exec(cmd)
          assert.ok(match, `unexpected SNDMSG command: ${cmd}`)
          const unescaped = match[1].replace(/''/g, "'")
          queue.push({
            keyHex: (nextKey++).toString(16).padStart(8, '0').toUpperCase(),
            text: unescaped,
          })
          return makeResult([]) as any
        }
      }
      if (sql.includes('QXMLSERV.IPLUGR512K')) {
        const xml = String(params?.[2])
        assert.ok(xml.includes('<pgm name="QMHRMVM" lib="QSYS"'))
        assert.ok(xml.includes('<![CDATA[MYMSGQ    MYLIB     ]]>'))
        assert.ok(xml.includes('<data type="10A">*BYKEY</data>'))
        const match = /<data type="4b">([0-9A-F]{8})<\/data>/.exec(xml)
        assert.ok(match, `unexpected QMHRMVM XML: ${xml}`)
        const idx = queue.findIndex((item) => item.keyHex === match[1])
        if (idx !== -1) {
          queue.splice(idx, 1)
        }
        return makeResult([
          {
            OUT151:
              '<xmlservice><pgm name="QMHRMVM"><parm io="both"><ds var="errCode"><data var="bytesProvided" type="10i0">16</data><data var="bytesAvailable" type="10i0">0</data><data var="exceptionId" type="7A"></data></ds></parm></pgm></xmlservice>',
          },
        ]) as any
      }
      if (sql.includes('MESSAGE_QUEUE_INFO')) {
        if (queue.length === 0) {
          return makeResult([]) as any
        }
        return makeResult([
          {
            MESSAGE_KEY_HEX: queue[0].keyHex,
            MESSAGE_TEXT: queue[0].text,
          },
        ]) as any
      }
      return makeResult([]) as any
    })

    const msgq = await createConnection(conn, logger).openMessageQ({
      path: '/QSYS.LIB/MYLIB.LIB/MYMSGQ.MSGQ',
    })

    assert.equal(await msgq.read(), null)

    await msgq.sendInformational('First message')
    await msgq.sendInformational("It's the 'second' message")

    assert.equal(await msgq.read(), 'First message')
    assert.equal(await msgq.read(), "It's the 'second' message")
    assert.equal(await msgq.read(), null)

    assert.equal(
      calls[1].params?.[0],
      "SNDMSG MSG('First message') TOMSGQ(MYLIB/MYMSGQ) MSGTYPE(*INFO)",
    )
    assert.equal(
      calls[2].params?.[0],
      "SNDMSG MSG('It''s the ''second'' message') TOMSGQ(MYLIB/MYMSGQ) MSGTYPE(*INFO)",
    )
    assert.equal(calls[4].sql, 'CALL QXMLSERV.IPLUGR512K(?, ?, ?)')
    assert.ok(
      String(calls[4].params?.[2]).includes('<data type="4b">00000001</data>'),
    )
  })

  it('supports wait polling until a message arrives or times out', async () => {
    let attempts = 0
    const conn = createMockConn(async (sql) => {
      if (sql.includes('MESSAGE_QUEUE_INFO')) {
        attempts++
        if (attempts >= 3) {
          return makeResult([
            {
              MESSAGE_KEY_HEX: '0000000A',
              MESSAGE_TEXT: 'Arrived!',
            },
          ]) as any
        }
        return makeResult([]) as any
      }
      return makeResult([]) as any
    })

    const msgq = await openMessageQ(
      {
        withConnection: (fn) => fn(conn),
        acquireConnection: async () => ({ conn, release: async () => {} }),
      },
      logger,
      { name: 'MYMSGQ' },
      10,
    )

    const result = await msgq.read({ wait: 1 })
    assert.equal(result, 'Arrived!')
    assert.equal(attempts, 3)
  })

  it('returns null when wait times out without a message', async () => {
    const conn = createMockConn(async () => makeResult([]) as any)
    const msgq = await openMessageQ(
      {
        withConnection: (fn) => fn(conn),
        acquireConnection: async () => ({ conn, release: async () => {} }),
      },
      logger,
      { name: 'MYMSGQ' },
      10,
    )

    const result = await msgq.read({ wait: 0.05 })
    assert.equal(result, null)
  })

  it('supports wait: -1 polling indefinitely until a message arrives', async () => {
    let attempts = 0
    const conn = createMockConn(async (sql) => {
      if (sql.includes('MESSAGE_QUEUE_INFO')) {
        attempts++
        if (attempts === 2) {
          return makeResult([
            {
              MESSAGE_KEY: Buffer.from([0x00, 0x00, 0x00, 0x05]),
              MESSAGE_TEXT: 'Eventual',
            },
          ]) as any
        }
        return makeResult([]) as any
      }
      return makeResult([]) as any
    })

    const msgq = await openMessageQ(
      {
        withConnection: (fn) => fn(conn),
        acquireConnection: async () => ({ conn, release: async () => {} }),
      },
      logger,
      { name: 'MYMSGQ' },
      10,
    )

    assert.equal(await msgq.read({ wait: -1 }), 'Eventual')
    assert.equal(attempts, 2)
  })

  it('works through createPoolConnection', async () => {
    let closedCount = 0
    const pool: OdbcPoolLike = {
      async connect() {
        return {
          ...createMockConn(async () => makeResult([]) as any),
          async close() {
            closedCount++
          },
        }
      },
      async query() {
        return makeResult([]) as any
      },
      async close() {},
    }

    const db = createPoolConnection(pool, logger)
    const msgq = await db.openMessageQ({ name: 'MYMSGQ' })
    await msgq.sendInformational('hello')
    assert.equal(closedCount, 1)
  })

  it('wraps ODBC errors with oops-error', async () => {
    const conn = createMockConn(async () => {
      throw Object.assign(new Error('ODBC error'), {
        odbcErrors: [
          {
            state: '42704',
            code: -204,
            message: 'Message queue NOSUCH in QTEMP not found',
          },
        ],
      })
    })

    const msgq = await createConnection(conn, logger).openMessageQ({
      path: '/QSYS.LIB/QTEMP.LIB/NOSUCH.MSGQ',
    })

    await assert.rejects(
      () => msgq.read(),
      (err: unknown) => isOops(err) && err.message.includes('NOSUCH'),
    )
    await assert.rejects(
      () => msgq.sendInformational('test'),
      (err: unknown) => isOops(err) && err.message.includes('NOSUCH'),
    )
  })
})
