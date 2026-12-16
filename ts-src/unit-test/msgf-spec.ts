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
import { resolveMessageFileLocation } from '../lib/msgf.js'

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

describe('resolveMessageFileLocation', () => {
  it('resolves /QSYS.LIB/<LIB>.LIB/<NAME>.MSGF paths', () => {
    assert.deepEqual(
      resolveMessageFileLocation({
        path: '/QSYS.LIB/MYLIB.LIB/MYMSGF.MSGF',
      }),
      { library: 'MYLIB', name: 'MYMSGF' },
    )
    assert.deepEqual(
      resolveMessageFileLocation({
        path: '  /qsys.lib/mylib.lib/mymsgf.msgf  ',
      }),
      { library: 'MYLIB', name: 'MYMSGF' },
    )
    assert.deepEqual(
      resolveMessageFileLocation({
        path: '/QSYS.LIB/%LIBL%.LIB/QCPFMSG.MSGF',
      }),
      { library: '*LIBL', name: 'QCPFMSG' },
    )
  })

  it('resolves /QSYS.LIB/<NAME>.MSGF paths to QSYS library', () => {
    assert.deepEqual(
      resolveMessageFileLocation({
        path: '/QSYS.LIB/QCPFMSG.MSGF',
      }),
      { library: 'QSYS', name: 'QCPFMSG' },
    )
  })

  it('throws on invalid paths', () => {
    assert.throws(
      () => resolveMessageFileLocation({ path: '/tmp/not-a-msgf' }),
      /Invalid message file path/,
    )
    assert.throws(
      () =>
        resolveMessageFileLocation({ path: '/QSYS.LIB/MYLIB.LIB/MYDTAQ.DTAQ' }),
      /Invalid message file path/,
    )
  })
})

describe('openMessageFile over QSYS2.MESSAGE_FILE_DATA', () => {
  const logger = createDefaultLogger()

  it('reads message text for a message ID and trims trailing spaces', async () => {
    const calls: Array<{ sql: string; params?: unknown[] }> = []
    const conn = createMockConn(async (sql, params) => {
      calls.push({ sql, params })
      return makeResult([
        { MESSAGE_TEXT: 'Object &1 in &2 type *&3 not found.   ' },
      ]) as any
    })

    const file = await createConnection(conn, logger).openMessageFile({
      path: '/QSYS.LIB/QCPFMSG.MSGF',
    })
    const msg = await file.read({ messageId: 'cpf2105' })
    const text = await msg.getText()

    assert.equal(text, 'Object &1 in &2 type *&3 not found.')
    assert.equal(calls.length, 1)
    assert.match(calls[0].sql, /QSYS2\.MESSAGE_FILE_DATA/)
    assert.deepEqual(calls[0].params, ['QSYS', 'QCPFMSG', 'CPF2105'])
  })

  it('supports %LIBL% library resolution via QSYS2.LIBRARY_LIST_INFO', async () => {
    const calls: Array<{ sql: string; params?: unknown[] }> = []
    const conn = createMockConn(async (sql, params) => {
      calls.push({ sql, params })
      return makeResult([{ message_text: 'Found via libl' }]) as any
    })

    const file = await createConnection(conn, logger).openMessageFile({
      path: '/QSYS.LIB/%LIBL%.LIB/QCPFMSG.MSGF',
    })
    const msg = await file.read({ messageId: 'CPF0001' })

    assert.equal(await msg.getText(), 'Found via libl')
    assert.match(calls[0].sql, /QSYS2\.LIBRARY_LIST_INFO/)
    assert.deepEqual(calls[0].params, ['QCPFMSG', 'CPF0001'])
  })

  it('works through createPoolConnection', async () => {
    let closedCount = 0
    const pool: OdbcPoolLike = {
      async connect() {
        return {
          ...createMockConn(
            async () => makeResult([{ MESSAGE_TEXT: 'Pooled text' }]) as any,
          ),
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
    const file = await db.openMessageFile({
      path: '/QSYS.LIB/MYLIB.LIB/MYMSGF.MSGF',
    })
    const msg = await file.read({ messageId: 'MSG0001' })
    assert.equal(await msg.getText(), 'Pooled text')
    assert.equal(closedCount, 1)
  })

  it('rejects when openMessageFile is given an invalid path', async () => {
    const conn = createMockConn(async () => makeResult([]) as any)
    await assert.rejects(
      () =>
        createConnection(conn, logger).openMessageFile({
          path: '/invalid/path.txt',
        }),
      /Invalid message file path/,
    )
  })

  it('rejects when messageId is empty', async () => {
    const conn = createMockConn(async () => makeResult([]) as any)
    const file = await createConnection(conn, logger).openMessageFile({
      path: '/QSYS.LIB/QCPFMSG.MSGF',
    })
    await assert.rejects(
      () => file.read({ messageId: '   ' }),
      /Message ID must not be empty/,
    )
  })

  it('rejects with operationalOops when message ID is not found', async () => {
    const conn = createMockConn(async () => makeResult([]) as any)
    const file = await createConnection(conn, logger).openMessageFile({
      path: '/QSYS.LIB/QCPFMSG.MSGF',
    })

    await assert.rejects(
      () => file.read({ messageId: 'ZZZ9999' }),
      (err: unknown) =>
        isOops(err) &&
        err.category === 'OperationalError' &&
        err.message.includes('ZZZ9999') &&
        err.message.includes('QSYS/QCPFMSG'),
    )
  })

  it('wraps ODBC errors with oops-error', async () => {
    const conn = createMockConn(async () => {
      throw Object.assign(new Error('ODBC error'), {
        odbcErrors: [
          {
            state: '42704',
            code: -204,
            message: 'Message file NOSUCH in QTEMP not found',
          },
        ],
      })
    })

    const file = await createConnection(conn, logger).openMessageFile({
      path: '/QSYS.LIB/QTEMP.LIB/NOSUCH.MSGF',
    })

    await assert.rejects(
      () => file.read({ messageId: 'CPF2105' }),
      (err: unknown) => isOops(err) && err.message.includes('NOSUCH'),
    )
  })
})
