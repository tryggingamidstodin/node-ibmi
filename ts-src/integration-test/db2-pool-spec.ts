import assert from 'node:assert/strict'
import { once } from 'node:events'
import { readFileSync } from 'node:fs'
import { after, before, beforeEach, describe, it } from 'node:test'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { isOops } from 'oops-error'
import { Connection, pool, QueryOptions } from '../index.js'
import { createTestPool, hasCredentials } from './db.js'

const currentDir = dirname(fileURLToPath(import.meta.url))

describe('db2 pool', { skip: !hasCredentials }, () => {
  let connection: Connection
  let idList: number[]

  before(() => {
    connection = createTestPool()
  })

  after(async () => {
    await connection?.close()
  })

  beforeEach(async () => {
    await connection.update('delete from tsttbl')
    const records = [
      { foo: 'bar', bar: 123, baz: '123.23' },
      { foo: 'bar2     ', bar: 124, baz: '321.32' },
    ]
    idList = await connection.insertList('tsttbl', 'testtblid', records)
  })

  it('should not be in memory', () => {
    assert.equal(connection.isInMemory(), false)
  })

  it('should not return same instance in pool', async () => {
    const other = createTestPool()
    try {
      assert.notEqual(connection, other)
    } finally {
      await other.close()
    }
  })

  it(
    'should fail when configured with invalid host',
    { timeout: 20000 },
    async () => {
      const badPool = pool({
        host: 'nohost',
        user: process.env.AS400_USERNAME,
        password: process.env.AS400_PASSWORD,
      })
      try {
        await assert.rejects(
          () => badPool.query('select 1 from sysibm.sysdummy1'),
          (err: unknown) => {
            assert.ok(isOops(err))
            assert.equal(err.category, 'OperationalError')
            return true
          },
        )
      } finally {
        await badPool.close()
      }
    },
  )

  it('should insert records', () => {
    assert.equal(idList.length, 2)
    assert.ok(Number(idList[0]) > 1)
  })

  it('should execute query', async () => {
    const data = await connection.query('select * from tsttbl')
    assert.equal(data.length, 2)
  })

  it('should trim values as default', async () => {
    const data = await connection.query<any>(
      'select * from tsttbl order by bar',
    )
    assert.equal(data.length, 2)
    assert.equal(data[1].FOO, 'bar2')
  })

  it('should trim values when options is empty', async () => {
    const data = await connection.query<any>(
      'select * from tsttbl order by bar',
      [],
      {} as QueryOptions,
    )
    assert.equal(data.length, 2)
    assert.equal(data[1].FOO, 'bar2')
  })

  it('should trim values when trim is undefined', async () => {
    const data = await connection.query<any>(
      'select * from tsttbl order by bar',
      [],
      { trim: undefined },
    )
    assert.equal(data.length, 2)
    assert.equal(data[1].FOO, 'bar2')
  })

  it('should not trim values when trim option is false', async () => {
    const data = await connection.query<any>(
      'select * from tsttbl order by bar',
      [],
      { trim: false },
    )
    assert.equal(data.length, 2)
    assert.equal(data[1].FOO, 'bar2     ')
  })

  it('should execute query with params', async () => {
    const data = await connection.query(
      'select * from tsttbl where baz=?',
      [123.23],
    )
    assert.equal(data.length, 1)
  })

  it('should execute update', async () => {
    const nUpdated = await connection.update(
      "update tsttbl set foo='bar3' where foo='bar'",
    )
    assert.equal(nUpdated, 1)
  })

  it('should execute update with parameters', async () => {
    const nUpdated = await connection.update(
      'update tsttbl set foo=? where testtblid=?',
      ['ble', 0],
    )
    assert.equal(nUpdated, 0)
  })

  it('should insert dates and timestamps', async () => {
    const params = [
      '2014-01-15',
      new Date(Date.UTC(2014, 0, 16, 15, 32, 5)),
      'bar',
    ]
    await connection.update(
      'update tsttbl set fra=?, timi=? where foo=?',
      params,
    )
    const res = await connection.query<any>(
      'select fra, timi from tsttbl where foo=?',
      ['bar'],
    )
    assert.equal(res[0].FRA, '2014-01-15')
    assert.ok(String(res[0].TIMI).startsWith('2014-01-16 15:32:05'))
  })

  it('should insert clob', { timeout: 20000 }, async () => {
    const largeText = readFileSync(
      join(currentDir, '../../test-data/clob.txt'),
    ).toString()
    await connection.update('update tsttbl set clob=?', [
      { type: 'CLOB', value: largeText },
    ])
    const res = await connection.query<any>('SELECT clob from tsttbl')
    assert.equal(res[0].CLOB.length, largeText.length)
  })

  it('should insert blob', async () => {
    const image = readFileSync(join(currentDir, '../../test-data/blob.png'), {
      encoding: 'base64',
    })

    await connection.update('update tsttbl set blob=?', [
      { type: 'BLOB', value: image },
    ])
    const res = await connection.query<any>('SELECT blob from tsttbl')
    assert.ok(res[0].BLOB)
  })

  it('should fail query with oops-error', async () => {
    const sql = 'select * from tsttbl where baz=?'
    const params = [123.23, 'a']

    await assert.rejects(
      () => connection.query(sql, params),
      (error: unknown) => {
        assert.ok(isOops(error))
        assert.equal(error.context?.sql, sql)
        assert.deepEqual(error.context?.params, params)
        assert.equal(error.category, 'ProgrammerError')
        return true
      },
    )
  })

  it('should fail insertAndGetId with oops-error', async () => {
    const sql = 'insert into table testtable (foo) values (?)'
    const params = [123.23, 'a']

    await assert.rejects(
      () => connection.insertAndGetId(sql, params),
      (error: unknown) => {
        assert.ok(isOops(error))
        assert.equal(error.context?.sql, sql)
        assert.deepEqual(error.context?.params, params)
        assert.equal(error.category, 'ProgrammerError')
        return true
      },
    )
  })

  it('should fail execute with oops-error', async () => {
    const sql = 'select * from tsttbl-invalidtoken'

    await assert.rejects(
      () => connection.execute(sql),
      (error: unknown) => {
        assert.ok(isOops(error))
        assert.equal(error.context?.sql, sql)
        assert.deepEqual(error.context?.params, [])
        assert.equal(error.category, 'ProgrammerError')
        return true
      },
    )
  })

  it('should fail update with oops-error', async () => {
    const sql = 'update tsttbl set foo=? where testtblid=?'
    const params = ['bar', 0, 'toomanyparams']

    await assert.rejects(
      () => connection.update(sql, params),
      (error: unknown) => {
        assert.ok(isOops(error))
        assert.equal(error.context?.sql, sql)
        assert.deepEqual(error.context?.params, params)
        assert.equal(error.category, 'ProgrammerError')
        return true
      },
    )
  })

  describe('createWriteStream', () => {
    const sql = 'insert into tsttbl (foo, bar) values(?, ?)'

    async function writeRows(count: number, bufferSize: number) {
      const ws = connection.createWriteStream(sql, { bufferSize })
      for (let i = 0; i < count; i++) {
        ws.write(['ws-test', i])
      }
      ws.end()
      await once(ws, 'finish')
    }

    it('should flush a final partial batch', async () => {
      await writeRows(25, 10)
      const rows = await connection.query(
        "select * from tsttbl where foo = 'ws-test'",
      )
      assert.equal(rows.length, 25)
    })

    it('should finish without writing when stream is empty', async () => {
      await writeRows(0, 10)
      const rows = await connection.query(
        "select * from tsttbl where foo = 'ws-test'",
      )
      assert.equal(rows.length, 0)
    })

    it('should emit error when a batch fails', async () => {
      const ws = connection.createWriteStream(sql, { bufferSize: 10 })
      // foo is VARCHAR(20), this value is too long
      ws.write(['x'.repeat(100), 1])
      ws.end()
      const [err] = await once(ws, 'error')
      assert.ok(err)
    })
  })

  describe('transaction', () => {
    it('should commit', async () => {
      let rowId = 0
      await connection.transaction(async (tx) => {
        rowId = await tx.insertAndGetId(
          "insert into tsttbl (foo) values('Tx 1')",
        )
        await tx.update("update tsttbl set foo='Tx 2' where testtblid=?", [
          rowId,
        ])
      })
      const res = await connection.query<any>(
        'select foo from tsttbl where testtblid=?',
        [rowId],
      )
      assert.equal(res[0].FOO, 'Tx 2')
    })

    it('should rollback', async () => {
      const fakeError = new Error('fake error')
      let rowId = 0
      await assert.rejects(
        () =>
          connection.transaction(async (tx) => {
            rowId = await tx.insertAndGetId(
              "insert into tsttbl (foo) values('Tx 1')",
            )
            throw fakeError
          }),
        (err: unknown) => err === fakeError,
      )
      const res = await connection.query(
        'select foo from tsttbl where testtblid=?',
        [rowId],
      )
      assert.equal(res.length, 0)
    })

    it('should batch update inside transaction', async () => {
      const res = await connection.transaction((tx) =>
        tx.batchUpdate('insert into tsttbl (foo) values(?)', [
          ['TxFoo'],
          ['TxBar'],
        ]),
      )
      assert.deepEqual(res, [1, 1])
    })
  })
})
