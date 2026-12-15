import assert from 'node:assert/strict'
import { once } from 'node:events'
import { after, before, describe, it } from 'node:test'
import { Connection } from '../index.js'
import { createTestPool, hasCredentials } from './db.js'

// Each iteration opens a connection/cursor to the IBM i, and
// `npm run integration-test` applies --test-timeout=20000 to the whole file,
// so keep the default small.
const ITERATIONS = Number(process.env.CLEANUP_ITERATIONS || 5)

function closed(stream: NodeJS.EventEmitter) {
  return new Promise<void>((resolve) => stream.once('close', () => resolve()))
}

describe('stream cleanup', { skip: !hasCredentials }, () => {
  let db: Connection

  before(async () => {
    db = await createTestPool()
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
})
