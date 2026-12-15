import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { once } from 'node:events'
import { Db2ReadStream } from '../lib/readStream.js'
import { Logger } from '../lib/logger.js'
import { OdbcCursorLike, OdbcResultLike } from '../lib/odbcAdapter.js'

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
