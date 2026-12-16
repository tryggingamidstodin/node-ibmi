import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { once } from 'node:events'
import { OdbcExecutor } from '../lib/baseConnection.js'
import { createIfs } from '../lib/ifs.js'
import { Db2ReadStream } from '../lib/readStream.js'
import { Logger } from '../lib/logger.js'
import {
  OdbcConnectionLike,
  OdbcCursorLike,
  OdbcResultLike,
} from '../lib/odbcAdapter.js'

function closeEvent(s: NodeJS.EventEmitter) {
  return new Promise<void>((resolve) => s.once('close', () => resolve()))
}

function makeChunk<T>(rows: T[]): OdbcResultLike<T> {
  return [...rows] as OdbcResultLike<T>
}

function recordingLogger() {
  const warnings: any[][] = []
  const errors: any[][] = []
  const logger: Logger = {
    debug: () => {},
    info: () => {},
    warn: (...args: any[]) => {
      warnings.push(args)
    },
    error: (...args: any[]) => {
      errors.push(args)
    },
  }
  return { warnings, errors, logger }
}

function fakeCursor(
  chunks: Record<string, unknown>[][] = [],
  opts: { fetchError?: Error; closeError?: Error } = {},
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
      if (opts.closeError) throw opts.closeError
    },
  }
  return {
    cursor,
    closedCount: () => closed,
  }
}

describe('Db2ReadStream cleanup', () => {
  it('close() releases the cursor immediately when nobody reads', async () => {
    const fake = fakeCursor([[{ ID: 1 }]])
    const { logger } = recordingLogger()
    let released = 0
    const s = new Db2ReadStream({
      cursorPromise: Promise.resolve(fake.cursor),
      trim: true,
      logger,
      onClose: async () => {
        released++
      },
    })
    s.close()
    await new Promise((resolve) => setImmediate(resolve))
    assert.equal(fake.closedCount(), 1)
    assert.equal(released, 1)
  })

  it('close() ends the stream normally once consumed', async () => {
    const fake = fakeCursor([[{ ID: 1 }]])
    const { logger } = recordingLogger()
    let released = 0
    const s = new Db2ReadStream({
      cursorPromise: Promise.resolve(fake.cursor),
      trim: true,
      logger,
      onClose: async () => {
        released++
      },
    })
    s.on('error', () => assert.fail('must not emit error'))
    s.close()
    s.resume()
    await once(s, 'end')
    assert.equal(fake.closedCount(), 1)
    assert.equal(released, 1)
  })

  it('close() during an in-flight fetch releases the cursor once', async () => {
    let finishFetch!: (v: OdbcResultLike) => void
    let closed = 0
    let released = 0
    const cursor: OdbcCursorLike = {
      noData: false,
      fetch: () =>
        new Promise<OdbcResultLike>((resolve) => (finishFetch = resolve)),
      close: async () => {
        closed++
      },
    }
    const { logger } = recordingLogger()
    const s = new Db2ReadStream({
      cursorPromise: Promise.resolve(cursor),
      trim: true,
      logger,
      onClose: async () => {
        released++
      },
    })
    s.resume()
    await new Promise((resolve) => setImmediate(resolve))
    s.close()
    // the fetch is still pending, so the cursor must not be closed yet
    assert.equal(closed, 0)
    finishFetch(makeChunk([{ ID: 1 }]))
    await once(s, 'end')
    assert.equal(closed, 1)
    assert.equal(released, 1)
  })

  it('close() during an in-flight fetch still releases when nobody reads again', async () => {
    let finishFetch!: (v: OdbcResultLike) => void
    let closed = 0
    let released = 0
    const cursor: OdbcCursorLike = {
      noData: false,
      fetch: () =>
        new Promise<OdbcResultLike>((resolve) => (finishFetch = resolve)),
      close: async () => {
        closed++
      },
    }
    const { logger } = recordingLogger()
    // a one byte buffer fills on the first chunk, so no further _read is asked
    const s = new Db2ReadStream({
      cursorPromise: Promise.resolve(cursor),
      trim: true,
      logger,
      onClose: async () => {
        released++
      },
    })
    ;(s as any)._readableState.highWaterMark = 1
    s.read(0)
    await new Promise((resolve) => setImmediate(resolve))
    s.close()
    finishFetch(makeChunk([{ ID: 1 }, { ID: 2 }, { ID: 3 }]))
    await new Promise((resolve) => setTimeout(resolve, 10))
    assert.equal(closed, 1)
    assert.equal(released, 1)
  })

  it('waits for cursor cleanup before ending and closing when close() is called', async () => {
    let finishClose!: () => void
    let closeCalls = 0
    const cursor: OdbcCursorLike = {
      noData: false,
      fetch: async () => makeChunk([{ ID: 1 }]),
      close: () => {
        closeCalls++
        return new Promise<void>((resolve) => (finishClose = resolve))
      },
    }
    const { logger } = recordingLogger()
    const stream = new Db2ReadStream({
      cursorPromise: Promise.resolve(cursor),
      trim: true,
      logger,
    })
    let ended = false
    let closed = false
    stream.on('end', () => (ended = true))
    stream.on('close', () => (closed = true))
    const end = once(stream, 'end')
    const close = once(stream, 'close')
    stream.close()
    stream.resume()
    await new Promise((resolve) => setImmediate(resolve))
    assert.equal(closeCalls, 1)
    assert.equal(ended, false)
    assert.equal(closed, false)
    finishClose()
    await end
    await close
    assert.equal(closeCalls, 1)
  })

  it('closes after an in-flight fetch returns empty even without a consumer', async () => {
    let finishFetch!: (v: OdbcResultLike) => void
    let closeCalls = 0
    const cursor: OdbcCursorLike = {
      noData: false,
      fetch: () =>
        new Promise<OdbcResultLike>((resolve) => (finishFetch = resolve)),
      close: async () => {
        closeCalls++
      },
    }
    const { logger } = recordingLogger()
    const stream = new Db2ReadStream({
      cursorPromise: Promise.resolve(cursor),
      trim: true,
      logger,
    })
    stream.read(0)
    await new Promise((resolve) => setImmediate(resolve))
    stream.close()
    finishFetch(makeChunk([]))
    await new Promise((resolve) => setImmediate(resolve))
    assert.equal(closeCalls, 1)
  })

  it('waits for an already pending close() when destroyed', async () => {
    let finishClose!: () => void
    let closeCalls = 0
    const cursor: OdbcCursorLike = {
      noData: true,
      fetch: async () => makeChunk([]),
      close: () => {
        closeCalls++
        return new Promise<void>((resolve) => (finishClose = resolve))
      },
    }
    const { logger } = recordingLogger()
    const stream = new Db2ReadStream({
      cursorPromise: Promise.resolve(cursor),
      trim: true,
      logger,
    })
    let closed = false
    stream.on('close', () => (closed = true))
    const done = once(stream, 'close')
    stream.close()
    await new Promise((resolve) => setImmediate(resolve))
    stream.destroy()
    await new Promise((resolve) => setImmediate(resolve))
    assert.equal(closed, false)
    finishClose()
    await done
    assert.equal(closeCalls, 1)
  })

  it('logs instead of emitting an error when close() fails', async () => {
    const fake = fakeCursor([[{ ID: 1 }]], {
      closeError: new Error('close failed'),
    })
    const { warnings, logger } = recordingLogger()
    const s = new Db2ReadStream({
      cursorPromise: Promise.resolve(fake.cursor),
      trim: true,
      logger,
    })
    s.on('error', () => assert.fail('must not emit error'))
    s.close()
    s.resume()
    await once(s, 'end')
    assert.equal(warnings.length, 1)
    assert.equal(warnings[0][0].err.message, 'close failed')
  })

  it('closes the cursor and calls onClose when destroyed before reading', async () => {
    const fake = fakeCursor([[{ ID: 1 }]])
    const { logger } = recordingLogger()
    let released = 0
    const s = new Db2ReadStream({
      cursorPromise: Promise.resolve(fake.cursor),
      trim: true,
      logger,
      onClose: async () => {
        released++
      },
    })
    s.destroy()
    await once(s, 'close')
    assert.equal(fake.closedCount(), 1)
    assert.equal(released, 1)
  })

  it('closes the cursor and calls onClose when destroyed mid-stream', async () => {
    const fake = fakeCursor([[{ ID: 1 }], [{ ID: 2 }], [{ ID: 3 }]])
    const { logger } = recordingLogger()
    let released = 0
    const s = new Db2ReadStream({
      cursorPromise: Promise.resolve(fake.cursor),
      trim: true,
      logger,
      onClose: async () => {
        released++
      },
    })
    s.once('data', () => s.destroy())
    await once(s, 'close')
    assert.equal(fake.closedCount(), 1)
    assert.equal(released, 1)
  })

  it('closes the cursor, calls onClose, and emits error when fetch fails', async () => {
    const fake = fakeCursor([], { fetchError: new Error('fetch failed') })
    const { logger } = recordingLogger()
    let released = 0
    const s = new Db2ReadStream({
      cursorPromise: Promise.resolve(fake.cursor),
      trim: true,
      logger,
      onClose: async () => {
        released++
      },
    })
    const closed = closeEvent(s)
    s.resume()
    const [err] = await once(s, 'error')
    assert.equal(err.message, 'fetch failed')
    await closed
    assert.equal(fake.closedCount(), 1)
    assert.equal(released, 1)
  })

  it('closes the cursor when cursorPromise resolves after destroy', async () => {
    const fake = fakeCursor([[{ ID: 1 }]])
    const { logger } = recordingLogger()
    let released = 0
    let resolve!: (c: OdbcCursorLike) => void
    const cursorPromise = new Promise<OdbcCursorLike>((r) => (resolve = r))
    const s = new Db2ReadStream({
      cursorPromise,
      trim: true,
      logger,
      onClose: async () => {
        released++
      },
    })
    s.destroy()
    resolve(fake.cursor)
    await once(s, 'close')
    assert.equal(fake.closedCount(), 1)
    assert.equal(released, 1)
  })

  it('does not throw when closing fails during destroy and logs warning', async () => {
    const fake = fakeCursor([], { closeError: new Error('close failed') })
    const { warnings, logger } = recordingLogger()
    const s = new Db2ReadStream({
      cursorPromise: Promise.resolve(fake.cursor),
      trim: true,
      logger,
    })
    s.destroy()
    await once(s, 'close')
    assert.equal(warnings.length, 1)
    assert.equal(warnings[0][0].err.message, 'close failed')
  })

  it('logs warning when onClose fails during destroy', async () => {
    const fake = fakeCursor()
    const { warnings, logger } = recordingLogger()
    const s = new Db2ReadStream({
      cursorPromise: Promise.resolve(fake.cursor),
      trim: true,
      logger,
      onClose: async () => {
        throw new Error('release failed')
      },
    })
    s.destroy()
    await once(s, 'close')
    assert.equal(warnings.length, 1)
    assert.equal(warnings[0][0].err.message, 'release failed')
  })

  it('does not leave an unhandled rejection when a failed stream is never read', async () => {
    let unhandled: unknown
    const onUnhandled = (reason: unknown) => {
      unhandled = reason
    }
    process.on('unhandledRejection', onUnhandled)
    try {
      const { logger } = recordingLogger()
      new Db2ReadStream({
        cursorPromise: Promise.reject(new Error('query failed')),
        trim: true,
        logger,
      })
      await new Promise((resolve) => setTimeout(resolve, 20))
      assert.equal(unhandled, undefined)
    } finally {
      process.off('unhandledRejection', onUnhandled)
    }
  })

  it('does not log a failed query as a close failure', async () => {
    const { warnings, errors, logger } = recordingLogger()
    const s = new Db2ReadStream({
      cursorPromise: Promise.reject(new Error('query failed')),
      trim: true,
      logger,
    })
    s.resume()
    const [err] = await once(s, 'error')
    assert.equal(err.message, 'query failed')
    await new Promise((resolve) => setTimeout(resolve, 10))
    assert.deepEqual(warnings, [])
    assert.deepEqual(errors, [])
  })

  it('waits for an already pending close when destroyed', async () => {
    let finishClose!: () => void
    let closeCalls = 0
    const cursor: OdbcCursorLike = {
      noData: true,
      fetch: async () => makeChunk([]),
      close: () => {
        closeCalls++
        return new Promise<void>((resolve) => (finishClose = resolve))
      },
    }
    const { logger } = recordingLogger()
    const s = new Db2ReadStream({
      cursorPromise: Promise.resolve(cursor),
      trim: true,
      logger,
    })
    let closed = false
    s.on('close', () => (closed = true))
    const done = once(s, 'close')
    s.resume()
    await new Promise((resolve) => setImmediate(resolve))
    s.destroy()
    await new Promise((resolve) => setImmediate(resolve))
    assert.equal(closed, false)
    finishClose()
    await done
    assert.equal(closeCalls, 1)
  })

  it('waits for an in-flight fetch to settle before closing the cursor on destroy', async () => {
    const events: string[] = []
    let finishFetch!: () => void
    let fetchCount = 0
    const cursor: OdbcCursorLike = {
      noData: false,
      fetch: () => {
        fetchCount++
        if (fetchCount === 1) {
          return Promise.resolve(makeChunk([{ ID: 1 }]))
        }
        events.push('fetch2:start')
        return new Promise((resolve) => {
          finishFetch = () => {
            events.push('fetch2:end')
            resolve(makeChunk([{ ID: 2 }]))
          }
        })
      },
      close: async () => {
        events.push('cursor:close')
      },
    }
    const { logger } = recordingLogger()
    const s = new Db2ReadStream({
      cursorPromise: Promise.resolve(cursor),
      trim: true,
      logger,
    })
    const done = once(s, 'close')
    await once(s, 'data')
    await new Promise((resolve) => setImmediate(resolve))
    assert.deepEqual(events, ['fetch2:start'])
    s.destroy()
    await new Promise((resolve) => setImmediate(resolve))
    assert.deepEqual(events, ['fetch2:start'])
    finishFetch()
    await done
    assert.deepEqual(events, ['fetch2:start', 'fetch2:end', 'cursor:close'])
  })

  it('waits for cursor cleanup before ending and closing', async () => {
    let finishClose!: () => void
    let closeCalls = 0
    const cursor: OdbcCursorLike = {
      noData: true,
      fetch: async () => makeChunk([]),
      close: () => {
        closeCalls++
        return new Promise<void>((resolve) => (finishClose = resolve))
      },
    }
    const { logger } = recordingLogger()
    const s = new Db2ReadStream({
      cursorPromise: Promise.resolve(cursor),
      trim: true,
      logger,
    })
    let ended = false
    let closed = false
    s.on('end', () => (ended = true))
    s.on('close', () => (closed = true))
    const end = once(s, 'end')
    const close = once(s, 'close')
    s.resume()
    await new Promise((resolve) => setImmediate(resolve))
    assert.equal(closeCalls, 1)
    assert.equal(ended, false)
    assert.equal(closed, false)
    finishClose()
    await end
    await close
    assert.equal(closeCalls, 1)
  })

  it('closes the cursor once when destroyed during an in-flight fetch', async () => {
    let finishFetch!: (v: OdbcResultLike) => void
    let closeCalls = 0
    let released = 0
    const cursor: OdbcCursorLike = {
      noData: false,
      fetch: () =>
        new Promise<OdbcResultLike>((resolve) => (finishFetch = resolve)),
      close: async () => {
        closeCalls++
      },
    }
    const { logger } = recordingLogger()
    const s = new Db2ReadStream({
      cursorPromise: Promise.resolve(cursor),
      trim: true,
      logger,
      onClose: async () => {
        released++
      },
    })
    s.resume()
    await new Promise((resolve) => setImmediate(resolve))
    s.destroy()
    finishFetch(makeChunk([{ ID: 1 }]))
    await once(s, 'close')
    assert.equal(closeCalls, 1)
    assert.equal(released, 1)
  })

  it('logs instead of emitting an error when cursor.close() fails on end', async () => {
    const fake = fakeCursor([[{ ID: 1 }]], {
      closeError: new Error('close failed'),
    })
    const { warnings, logger } = recordingLogger()
    const s = new Db2ReadStream({
      cursorPromise: Promise.resolve(fake.cursor),
      trim: true,
      logger,
    })
    s.on('error', () => assert.fail('must not emit error'))
    s.resume()
    await once(s, 'end')
    assert.equal(warnings.length, 1)
    assert.equal(warnings[0][0].err.message, 'close failed')
  })
})

function fakeIfsExecutor(
  handler: (sql: string, params?: unknown[]) => Promise<unknown[]>,
) {
  let active = 0
  let released = 0
  const conn: OdbcConnectionLike = {
    query: async <T = Record<string, unknown>>(
      sql: string,
      params?: unknown[],
    ) => (await handler(sql, params)) as OdbcResultLike<T>,
    callProcedure: async <T = Record<string, unknown>>() =>
      [] as unknown as OdbcResultLike<T>,
    beginTransaction: async () => {},
    commit: async () => {},
    rollback: async () => {},
    close: async () => {},
  }
  const executor: OdbcExecutor = {
    withConnection: async (fn) => {
      active++
      try {
        return await fn(conn)
      } finally {
        active--
        released++
      }
    },
    acquireConnection: async () => ({
      conn,
      release: async () => {
        released++
      },
    }),
  }
  return {
    executor,
    activeCount: () => active,
    releasedCount: () => released,
  }
}

describe('IfsReadStream cleanup', () => {
  it('closes and releases the connection when destroyed early', async () => {
    const fake = fakeIfsExecutor(async () => [
      { LINE: Buffer.alloc(200000, 'a') },
    ])
    const { logger } = recordingLogger()
    const ifs = createIfs(fake.executor, logger)
    const s = ifs.createReadStream('/tmp/big.bin')
    s.once('data', () => s.destroy())
    await once(s, 'close')
    assert.equal(fake.activeCount(), 0)
    assert.equal(fake.releasedCount(), 1)
  })

  it('releases the connection and emits error when read fails', async () => {
    const fake = fakeIfsExecutor(async () => {
      throw new Error('read failed')
    })
    const { logger } = recordingLogger()
    const ifs = createIfs(fake.executor, logger)
    const s = ifs.createReadStream('/tmp/missing.bin')
    const closed = closeEvent(s)
    s.resume()
    const [err] = await once(s, 'error')
    assert.match(err.message, /read failed/)
    await closed
    assert.equal(fake.activeCount(), 0)
    assert.equal(fake.releasedCount(), 1)
  })
})

describe('IfsWriteStream cleanup', () => {
  it('closes cleanly without leaking connections when destroyed early', async () => {
    const fake = fakeIfsExecutor(async () => [])
    const { logger } = recordingLogger()
    const ifs = createIfs(fake.executor, logger)
    const ws = ifs.createWriteStream('/tmp/out.bin')
    ws.destroy()
    await once(ws, 'close')
    assert.equal(fake.activeCount(), 0)
    assert.equal(fake.releasedCount(), 0)
  })

  it('releases the connection and errors the stream when write fails', async () => {
    const fake = fakeIfsExecutor(async () => {
      throw new Error('write failed')
    })
    const { logger } = recordingLogger()
    const ifs = createIfs(fake.executor, logger)
    const ws = ifs.createWriteStream('/tmp/out.bin')
    const closed = closeEvent(ws)
    ws.write(Buffer.alloc(512 * 1024, 'x'))
    const [err] = await once(ws, 'error')
    assert.match(err.message, /write failed/)
    await closed
    assert.equal(fake.activeCount(), 0)
    assert.equal(fake.releasedCount(), 1)
  })
})
