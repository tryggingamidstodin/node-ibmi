import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { once } from 'node:events'
import { createConnection } from '../lib/connection.js'
import { Logger } from '../lib/logger.js'
import {
  OdbcConnectionLike,
  OdbcCursorLike,
  OdbcResultLike,
} from '../lib/odbcAdapter.js'

/**
 * Checks that the connection code hands its logger to the streams it creates.
 * A fake ODBC cursor whose close() fails stands in for the driver. The failure
 * is reported through the logger, so a logged warning proves the logger arrived.
 */
function recordingLogger() {
  const warnings: any[][] = []
  const logger: Logger = {
    debug: () => {},
    info: () => {},
    warn: (...args: any[]) => {
      warnings.push(args)
    },
    error: () => {},
  }
  return { warnings, logger }
}

function failingCloseCursor(): OdbcCursorLike {
  let fetched = false
  const cursor: OdbcCursorLike = {
    noData: false,
    fetch: async () => {
      if (fetched) {
        cursor.noData = true
        return [] as unknown as OdbcResultLike
      }
      fetched = true
      cursor.noData = true
      return [{ ID: 1 }] as unknown as OdbcResultLike
    },
    close: async () => {
      throw new Error('close failed')
    },
  }
  return cursor
}

function fakeOdbcConnection(): OdbcConnectionLike {
  return {
    query: async () => failingCloseCursor() as any,
    callProcedure: async () => [] as unknown as OdbcResultLike<any>,
    beginTransaction: async () => {},
    commit: async () => {},
    rollback: async () => {},
    close: async () => {},
  }
}

const tick = () => new Promise((resolve) => setTimeout(resolve, 10))

function assertLogged(warnings: any[][]) {
  assert.equal(warnings.length, 1)
  assert.equal(warnings[0][0].err.message, 'close failed')
}

describe('logger is passed to Db2ReadStream', () => {
  it('by createReadStream', async () => {
    const { warnings, logger } = recordingLogger()
    const con = createConnection(fakeOdbcConnection(), logger)
    const stream = con.createReadStream('select 1')
    stream.resume()
    await once(stream, 'end')
    await tick()
    assertLogged(warnings)
  })

  it('by statement asStream', async () => {
    const { warnings, logger } = recordingLogger()
    const con = createConnection(fakeOdbcConnection(), logger)
    const statement = await con.execute('select 1')
    const stream = statement.asStream()
    stream.resume()
    await once(stream, 'end')
    await tick()
    assertLogged(warnings)
  })

  it('by statement asObjectStream', async () => {
    const { warnings, logger } = recordingLogger()
    const con = createConnection(fakeOdbcConnection(), logger)
    const statement = await con.execute('select 1')
    const stream = await statement.asObjectStream()
    stream.resume()
    await once(stream, 'end')
    await tick()
    assertLogged(warnings)
  })

  it('by getTablesAsStream', async () => {
    const { warnings, logger } = recordingLogger()
    const con = createConnection(fakeOdbcConnection(), logger)
    const stream = con.getTablesAsStream({ schema: 'S' })
    stream.resume()
    await once(stream, 'end')
    await tick()
    assertLogged(warnings)
  })
})
