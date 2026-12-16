import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { once } from 'node:events'
import { OdbcExecutor } from '../lib/baseConnection.js'
import { createIfs } from '../lib/ifs.js'
import { createDefaultLogger } from '../lib/logger.js'
import { OdbcConnectionLike, OdbcResultLike } from '../lib/odbcAdapter.js'
import { createDb2WriteStream } from '../lib/writeStream.js'
import { Param } from '../lib/types.js'

function fakeBatchUpdate(opts: { failOn?: number } = {}) {
  const calls: Param[][][] = []
  const fn = async (_sql: string, batch: Param[][]) => {
    calls.push(batch)
    if (opts.failOn !== undefined && calls.length === opts.failOn) {
      throw new Error('batch failed')
    }
    return batch.map(() => 1)
  }
  return { fn, calls }
}

describe('createDb2WriteStream', () => {
  it('finishes without calling batchUpdate when nothing was written', async () => {
    const { fn, calls } = fakeBatchUpdate()
    const ws = createDb2WriteStream(fn, 'sql', 10)
    ws.end()
    await once(ws, 'finish')
    assert.equal(calls.length, 0)
  })

  it('flushes a final partial batch on end', async () => {
    const { fn, calls } = fakeBatchUpdate()
    const ws = createDb2WriteStream(fn, 'sql', 10)
    for (let i = 0; i < 25; i++) ws.write([i])
    ws.end()
    await once(ws, 'finish')
    assert.deepEqual(
      calls.map((c) => c.length),
      [10, 10, 5],
    )
  })

  it('does not send an empty trailing batch when count is a multiple of bufferSize', async () => {
    const { fn, calls } = fakeBatchUpdate()
    const ws = createDb2WriteStream(fn, 'sql', 5)
    for (let i = 0; i < 10; i++) ws.write([i])
    ws.end()
    await once(ws, 'finish')
    assert.deepEqual(
      calls.map((c) => c.length),
      [5, 5],
    )
  })

  it('defaults bufferSize to 100', async () => {
    const { fn, calls } = fakeBatchUpdate()
    const ws = createDb2WriteStream(fn, 'sql', undefined)
    for (let i = 0; i < 101; i++) ws.write([i])
    ws.end()
    await once(ws, 'finish')
    assert.deepEqual(
      calls.map((c) => c.length),
      [100, 1],
    )
  })

  it('emits an error when the final flush fails and does not finish', async () => {
    const { fn } = fakeBatchUpdate({ failOn: 1 })
    const ws = createDb2WriteStream(fn, 'sql', 10)
    let finished = false
    ws.on('finish', () => (finished = true))
    ws.write([1])
    ws.end()
    const [err] = await once(ws, 'error')
    assert.equal(err.message, 'batch failed')
    assert.equal(finished, false)
  })

  it('emits an error when a mid-stream batch fails', async () => {
    const { fn } = fakeBatchUpdate({ failOn: 1 })
    const ws = createDb2WriteStream(fn, 'sql', 2)
    ws.write([1])
    ws.write([2])
    const [err] = await once(ws, 'error')
    assert.equal(err.message, 'batch failed')
  })
})

function fakeIfsWriter(opts: { failOn?: number; errorMessage?: string } = {}) {
  const calls: { path: string; chunk: Buffer; overwrite: string }[] = []
  const conn: OdbcConnectionLike = {
    query: async <T = Record<string, unknown>>(
      _sql: string,
      params?: unknown[],
    ) => {
      const callIndex = calls.length + 1
      calls.push({
        path: String(params?.[0] ?? ''),
        chunk: params?.[1] as Buffer,
        overwrite: String(params?.[2] ?? ''),
      })
      if (opts.failOn !== undefined && callIndex === opts.failOn) {
        throw new Error(opts.errorMessage ?? 'write failed')
      }
      return [] as unknown as OdbcResultLike<T>
    },
    callProcedure: async <T = Record<string, unknown>>() =>
      [] as unknown as OdbcResultLike<T>,
    beginTransaction: async () => {},
    commit: async () => {},
    rollback: async () => {},
    close: async () => {},
  }
  const executor: OdbcExecutor = {
    withConnection: async (fn) => fn(conn),
    acquireConnection: async () => ({
      conn,
      release: async () => {},
    }),
  }
  return { ifs: createIfs(executor, createDefaultLogger()), calls }
}

describe('IfsWriteStream', () => {
  it('writes chunks and flushes once on end', async () => {
    const { ifs, calls } = fakeIfsWriter()
    const ws = ifs.createWriteStream('/tmp/out.txt', { append: false })
    ws.write(Buffer.from('foo'))
    ws.write(Buffer.from('bar'))
    ws.end()
    await once(ws, 'finish')
    assert.equal(calls.length, 1)
    assert.equal(calls[0].chunk.toString(), 'foobar')
    assert.equal(calls[0].overwrite, 'REPLACE')
  })

  it('flushes on end even when nothing was written', async () => {
    const { ifs, calls } = fakeIfsWriter()
    const ws = ifs.createWriteStream('/tmp/empty.txt', { append: false })
    ws.end()
    await once(ws, 'finish')
    assert.equal(calls.length, 1)
    assert.equal(calls[0].chunk.length, 0)
    assert.equal(calls[0].overwrite, 'REPLACE')
  })

  it('emits an error when flush fails', async () => {
    const { ifs } = fakeIfsWriter({ failOn: 1, errorMessage: 'flush failed' })
    const ws = ifs.createWriteStream('/tmp/fail.txt', { append: false })
    ws.end()
    const [err] = await once(ws, 'error')
    assert.match(err.message, /flush failed/)
  })

  it('emits an error when write fails', async () => {
    const { ifs } = fakeIfsWriter({ failOn: 1, errorMessage: 'write failed' })
    const ws = ifs.createWriteStream('/tmp/fail.txt', { append: false })
    ws.write(Buffer.alloc(512 * 1024, 'x'))
    const [err] = await once(ws, 'error')
    assert.match(err.message, /write failed/)
  })
})
