import assert from 'node:assert/strict'
import { Readable } from 'node:stream'
import { pipeline } from 'node:stream/promises'
import { after, before, describe, it } from 'node:test'
import { Connection } from '../index.js'
import { createTestPool, hasCredentials } from './db.js'

const EXPECTED_CHUNK_SIZE = 65536
const FILE_SIZE = 8 * 1024 * 1024
const PATH = '/atm/test2/read_throughput.bin'

function makeFile(size: number): Buffer {
  // Deterministic, non-repeating-per-block content so a dropped or
  // duplicated chunk is detected by the integrity check.
  const data = Buffer.alloc(size)
  for (let i = 0; i < size; i += 4) {
    data.writeUInt32BE((i / 4) >>> 0, i)
  }
  return data
}

describe('ifs read throughput', { skip: !hasCredentials }, () => {
  let db: Connection

  before(async () => {
    db = await createTestPool()
  })

  after(async () => {
    if (db) {
      await db.ifs().deleteFile(PATH)
      await db.close()
    }
  })

  it(
    'should read a large file in full-size blocks',
    { timeout: 120000 },
    async () => {
      const expected = makeFile(FILE_SIZE)
      await pipeline(
        Readable.from([expected], { objectMode: false }),
        db.ifs().createWriteStream(PATH, { append: false }),
      )
      const metadata = await db.ifs().fileMetadata(PATH)
      assert.strictEqual(metadata.length, FILE_SIZE)

      const chunks: Buffer[] = []
      const start = process.hrtime.bigint()
      for await (const chunk of db.ifs().createReadStream(PATH)) {
        chunks.push(chunk as Buffer)
      }
      const seconds = Number(process.hrtime.bigint() - start) / 1e9

      const actual = Buffer.concat(chunks)
      assert.ok(actual.equals(expected), 'content read back must match')

      const maxChunk = Math.max(...chunks.map((c) => c.length))
      const mbPerSecond = FILE_SIZE / 1024 / 1024 / seconds
      console.log(
        `ifs read: ${FILE_SIZE} bytes in ${seconds.toFixed(2)}s ` +
          `(${mbPerSecond.toFixed(2)} MB/s), ${chunks.length} chunks, ` +
          `max chunk ${maxChunk}, expected chunk ${EXPECTED_CHUNK_SIZE}`,
      )

      assert.strictEqual(maxChunk, EXPECTED_CHUNK_SIZE)
      assert.ok(
        chunks.length <= Math.ceil(FILE_SIZE / EXPECTED_CHUNK_SIZE) + 1,
        `expected about ${Math.ceil(FILE_SIZE / EXPECTED_CHUNK_SIZE)} chunks, got ${chunks.length}`,
      )
    },
  )
})
