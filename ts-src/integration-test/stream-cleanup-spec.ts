import assert from 'node:assert/strict'
import { once } from 'node:events'
import { buffer } from 'node:stream/consumers'
import { after, before, describe, it } from 'node:test'
import { Connection } from '../index.js'
import { createTestConnection, createTestPool, hasCredentials } from './db.js'

// Each iteration opens a connection/cursor to the IBM i, and
// `npm run integration-test` applies --test-timeout=20000 to the whole file,
// so keep the default small.
const ITERATIONS = Number(process.env.CLEANUP_ITERATIONS || 5)

function closed(stream: NodeJS.EventEmitter) {
  return new Promise<void>((resolve) => stream.once('close', () => resolve()))
}

describe('stream cleanup', { skip: !hasCredentials }, () => {
  let db: Connection

  before(() => {
    db = createTestPool()
  })

  after(async () => {
    await db?.close()
  })

  describe('sql streams', () => {
    it(
      'releases the connection when a read stream is destroyed early',
      { timeout: 60000 },
      async () => {
        for (let i = 0; i < ITERATIONS; i++) {
          const stream = db.createReadStream('select * from qsys2.systables')
          const done = closed(stream)
          await once(stream, 'data')
          stream.destroy()
          await done
        }
        const res = await db.query('select * from sysibm.sysdummy1')
        assert.equal(res.length, 1)
      },
    )
  })

  describe('getTablesAsStream', () => {
    it(
      'does not kill a direct connect() connection when the stream is consumed',
      { timeout: 30000 },
      async () => {
        const directDb = await createTestConnection()
        try {
          const tables: unknown[] = []
          for await (const table of directDb.getTablesAsStream({
            schema: 'QSYS2',
            table: 'SYSTABLE%',
          })) {
            tables.push(table)
          }
          assert.ok(tables.length > 0)
          const res = await directDb.query('select * from sysibm.sysdummy1')
          assert.strictEqual(res.length, 1)
        } finally {
          await directDb.close()
        }
      },
    )

    it(
      'releases the pooled connection when destroyed early',
      { timeout: 60000 },
      async () => {
        for (let i = 0; i < ITERATIONS; i++) {
          const stream = db.getTablesAsStream({
            schema: 'QSYS2',
            table: 'SYS%',
          })
          const done = closed(stream)
          await once(stream, 'data')
          stream.destroy()
          await done
        }
        const res = await db.query('select * from sysibm.sysdummy1')
        assert.strictEqual(res.length, 1)
      },
    )
  })

  describe('ifs streams', () => {
    const bigFile = '/atm/test2/stream_cleanup_big.txt'

    it('prepares a file larger than the read buffer', async () => {
      const ws = db.ifs().createWriteStream(bigFile, { append: false })
      ws.end(Buffer.alloc(200000, 'a'))
      await once(ws, 'finish')
      const meta = await db.ifs().fileMetadata(bigFile)
      assert.deepStrictEqual(meta, { exists: true, length: 200000 })
    })

    it(
      'releases the connection when a read stream is destroyed early',
      { timeout: 60000 },
      async () => {
        for (let i = 0; i < ITERATIONS; i++) {
          const rs = db.ifs().createReadStream(bigFile)
          const done = closed(rs)
          await once(rs, 'data')
          rs.destroy()
          await done
        }
        const data = await buffer(db.ifs().createReadStream(bigFile))
        assert.strictEqual(data.length, 200000)
      },
    )

    it(
      'releases the connection when a write stream is destroyed early',
      { timeout: 60000 },
      async () => {
        const path = '/atm/test2/stream_cleanup_write.txt'
        for (let i = 0; i < ITERATIONS; i++) {
          const ws = db.ifs().createWriteStream(path, { append: false })
          const done = closed(ws)
          ws.write(Buffer.from('partial'))
          ws.destroy()
          await done
        }
        const ws = db.ifs().createWriteStream(path, { append: false })
        ws.end(Buffer.from('complete'))
        await once(ws, 'finish')
        const data = await buffer(db.ifs().createReadStream(path))
        assert.strictEqual(data.toString(), 'complete')
      },
    )

    it(
      'emits an error (instead of stalling) when reading a missing file',
      { timeout: 10000 },
      async () => {
        const rs = db
          .ifs()
          .createReadStream('/atm/test/___does_not_exist___.txt')
        rs.resume()
        const [err] = await once(rs, 'error')
        assert.ok(err)
      },
    )

    it('should still read the original test file', async () => {
      const data = await buffer(
        db.ifs().createReadStream('/atm/test/hello_world.txt'),
      )
      assert.strictEqual(data.toString(), 'Halló heimur!\n')
    })
  })
})
