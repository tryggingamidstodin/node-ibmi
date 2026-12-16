import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { once } from 'node:events'
import { pipeline, Transform } from 'node:stream'
import { Db2ReadStream } from '../lib/readStream.js'
import { createDefaultLogger } from '../lib/logger.js'
import { OdbcCursorLike, OdbcResultLike } from '../lib/odbcAdapter.js'
import { parseJsonArray } from '../lib/streamTransformers.js'

function closeEvent(s: NodeJS.EventEmitter) {
  return new Promise<void>((resolve) => s.once('close', () => resolve()))
}

function makeChunk<T>(rows: T[]): OdbcResultLike<T> {
  return [...rows] as OdbcResultLike<T>
}

function fakeCursor(
  chunks: Record<string, unknown>[][],
  opts: { fetchError?: Error } = {},
) {
  let closed = 0
  let index = 0
  const cursor: OdbcCursorLike = {
    noData: false,
    fetch: async () => {
      if (opts.fetchError) throw opts.fetchError
      if (index >= chunks.length) {
        cursor.noData = true
        return makeChunk([])
      }
      const chunk = chunks[index++]
      if (index >= chunks.length) {
        cursor.noData = true
      }
      return makeChunk(chunk)
    },
    close: async () => {
      closed++
    },
  }
  return {
    cursor,
    closedCount: () => closed,
  }
}

function rowPipeline(
  fake: ReturnType<typeof fakeCursor>,
  transformFn: (row: any) => any = (row) => row,
) {
  let released = 0
  const source = new Db2ReadStream({
    cursorPromise: Promise.resolve(fake.cursor),
    trim: true,
    logger: createDefaultLogger(),
    onClose: async () => {
      released++
    },
  })
  const transformer = new Transform({
    objectMode: true,
    transform(chunk, _encoding, callback) {
      try {
        callback(null, transformFn(chunk))
      } catch (err) {
        callback(err instanceof Error ? err : new Error(String(err)))
      }
    },
  })
  const out = pipeline(source, parseJsonArray(), transformer, () => undefined)
  return { source, out, releasedCount: () => released }
}

describe('stream pipeline', () => {
  it('delivers every row when fully consumed', async () => {
    const fake = fakeCursor([
      [
        { ID: 1, NAME: 'a   ' },
        { ID: 2, NAME: 'b   ' },
      ],
      [{ ID: 3, NAME: 'c   ' }],
    ])
    const { out, releasedCount } = rowPipeline(fake)
    const rows: unknown[] = []
    for await (const row of out) rows.push(row)
    assert.deepEqual(rows, [
      { ID: 1, NAME: 'a' },
      { ID: 2, NAME: 'b' },
      { ID: 3, NAME: 'c' },
    ])
    assert.equal(fake.closedCount(), 1)
    assert.equal(releasedCount(), 1)
  })

  it('releases the cursor and connection when the consumer destroys early', async () => {
    const fake = fakeCursor([
      [
        { ID: 1, NAME: 'a' },
        { ID: 2, NAME: 'b' },
      ],
      [{ ID: 3, NAME: 'c' }],
      [{ ID: 4, NAME: 'd' }],
    ])
    const { source, out, releasedCount } = rowPipeline(fake)
    const sourceClosed = closeEvent(source)
    out.once('data', () => out.destroy())
    await sourceClosed
    assert.ok(source.destroyed)
    assert.equal(fake.closedCount(), 1)
    assert.equal(releasedCount(), 1)
  })

  it('surfaces a transform error and releases the cursor and connection', async () => {
    const fake = fakeCursor([
      [
        { ID: 1, NAME: 'a' },
        { ID: 2, NAME: 'bad' },
      ],
      [{ ID: 3, NAME: 'c' }],
    ])
    const { source, out, releasedCount } = rowPipeline(fake, (row) => {
      if (row.NAME === 'bad') {
        throw new Error('invalid row')
      }
      return row
    })
    const sourceClosed = closeEvent(source)
    const rows: unknown[] = []
    out.on('data', (r) => rows.push(r))
    const [err] = await once(out, 'error')
    assert.equal(err.message, 'invalid row')
    await sourceClosed
    assert.deepEqual(rows, [{ ID: 1, NAME: 'a' }])
    assert.equal(fake.closedCount(), 1)
    assert.equal(releasedCount(), 1)
  })

  it('surfaces a source fetch error and releases the cursor and connection', async () => {
    const fake = fakeCursor([], { fetchError: new Error('cursor read failed') })
    const { source, out, releasedCount } = rowPipeline(fake)
    const sourceClosed = closeEvent(source)
    const [err] = await once(out, 'error')
    assert.equal(err.message, 'cursor read failed')
    await sourceClosed
    assert.equal(fake.closedCount(), 1)
    assert.equal(releasedCount(), 1)
  })

  it('supports objectMode: true directly on Db2ReadStream', async () => {
    const fake = fakeCursor([
      [
        { ID: 1, NAME: 'a   ' },
        { ID: 2, NAME: 'b   ' },
      ],
      [{ ID: 3, NAME: 'c   ' }],
    ])
    let released = 0
    const source = new Db2ReadStream({
      cursorPromise: Promise.resolve(fake.cursor),
      trim: true,
      logger: createDefaultLogger(),
      objectMode: true,
      onClose: async () => {
        released++
      },
    })
    const rows: unknown[] = []
    for await (const row of source) rows.push(row)
    assert.deepEqual(rows, [
      { ID: 1, NAME: 'a' },
      { ID: 2, NAME: 'b' },
      { ID: 3, NAME: 'c' },
    ])
    assert.equal(fake.closedCount(), 1)
    assert.equal(released, 1)
  })
})
