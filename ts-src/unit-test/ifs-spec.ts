import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { once } from 'node:events'
import { buffer } from 'node:stream/consumers'
import { pipeline } from 'node:stream/promises'
import { Readable } from 'node:stream'
import { isOops } from 'oops-error'
import {
  createConnection,
  OdbcConnectionLike,
  OdbcResultLike,
} from '../index.js'
import { createDefaultLogger } from '../lib/logger.js'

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

describe('IFS over QSYS2 SQL services', () => {
  const logger = createDefaultLogger()

  it('returns fileMetadata for existing and non-existent files', async () => {
    const queries: Array<{ sql: string; params?: unknown[] }> = []
    const conn = createMockConn(async (sql, params) => {
      queries.push({ sql, params })
      if (params?.[0] === '/atm/test/hello_world.txt') {
        return makeResult([{ OBJECT_TYPE: '*STMF', DATA_SIZE: 15 }]) as any
      }
      if (params?.[0] === '/atm/test/cpfa0a9.txt') {
        throw Object.assign(new Error('ODBC error'), {
          odbcErrors: [
            { state: '38501', code: -443, message: 'CPFA0A9 Object not found' },
          ],
        })
      }
      return makeResult([]) as any
    })

    const ifs = createConnection(conn, logger).ifs()

    assert.deepEqual(await ifs.fileMetadata('/atm/test/hello_world.txt'), {
      exists: true,
      length: 15,
    })
    assert.deepEqual(await ifs.fileMetadata('/atm/test/missing.txt'), {
      exists: false,
      length: 0,
    })
    assert.deepEqual(await ifs.fileMetadata('/atm/test/cpfa0a9.txt'), {
      exists: false,
      length: 0,
    })
  })

  it('lists direct children of a folder and returns [] for empty, missing, or file paths', async () => {
    const conn = createMockConn(async (_sql, params) => {
      const path = params?.[0]
      if (path === '/atm/test') {
        return makeResult([
          { PATH_NAME: '/atm/test', OBJECT_TYPE: '*DIR' },
          { PATH_NAME: '/atm/test/hello_world.txt', OBJECT_TYPE: '*STMF' },
          { PATH_NAME: '/atm/test/sub', OBJECT_TYPE: '*DIR' },
        ]) as any
      }
      if (path === '/atm/test/emptyFolder') {
        return makeResult([
          { PATH_NAME: '/atm/test/emptyFolder', OBJECT_TYPE: '*DIR' },
        ]) as any
      }
      if (path === '/atm/test/hello_world.txt') {
        return makeResult([
          { PATH_NAME: '/atm/test/hello_world.txt', OBJECT_TYPE: '*STMF' },
        ]) as any
      }
      return makeResult([]) as any
    })

    const ifs = createConnection(conn, logger).ifs()

    assert.deepEqual(await ifs.listFiles('/atm/test/'), [
      'hello_world.txt',
      'sub',
    ])
    assert.deepEqual(await ifs.listFiles('/atm/test/emptyFolder'), [])
    assert.deepEqual(await ifs.listFiles('/atm/test/does-not-exist'), [])
    assert.deepEqual(await ifs.listFiles('/atm/test/hello_world.txt'), [])
  })

  it('deletes files via QSYS2.IFS_UNLINK', async () => {
    const conn = createMockConn(async (_sql, params) => {
      if (params?.[0] === '/atm/test/ok.txt') {
        return makeResult([{ RESULT: 0 }]) as any
      }
      return makeResult([{ RESULT: 3025 }]) as any
    })

    const ifs = createConnection(conn, logger).ifs()
    assert.equal(await ifs.deleteFile('/atm/test/ok.txt'), true)
    assert.equal(await ifs.deleteFile('/atm/test/missing.txt'), false)
  })

  it('moves files via QSYS2.QCMDEXC and returns false when source does not exist', async () => {
    const commands: string[] = []
    const conn = createMockConn(async (sql, params) => {
      if (sql.includes('IFS_OBJECT_STATISTICS')) {
        if (params?.[0] === "/atm/test/a'b.txt") {
          return makeResult([{ OBJECT_TYPE: '*STMF', DATA_SIZE: 4 }]) as any
        }
        return makeResult([]) as any
      }
      if (sql.includes('QCMDEXC')) {
        commands.push(String(params?.[0]))
        return makeResult([]) as any
      }
      return makeResult([]) as any
    })

    const ifs = createConnection(conn, logger).ifs()
    assert.equal(
      await ifs.moveFile("/atm/test/a'b.txt", '/atm/test/moved.txt'),
      true,
    )
    assert.deepEqual(commands, [
      "MOV OBJ('/atm/test/a''b.txt') TOOBJ('/atm/test/moved.txt')",
    ])
    assert.equal(
      await ifs.moveFile('/atm/test/nope.txt', '/atm/test/nope2.txt'),
      false,
    )
  })

  it('reads text and binary streams including Promise<string> paths and multi-chunk data', async () => {
    const largeBinary = Buffer.alloc(150_000, 0xab)
    const helloWorld = Buffer.from('Halló heimur!\n', 'utf8')
    const conn = createMockConn(async (sql, params) => {
      if (sql.includes('IFS_OBJECT_STATISTICS')) {
        if (params?.[0] === '/atm/test/empty.txt') {
          return makeResult([{ OBJECT_TYPE: '*STMF', DATA_SIZE: 0 }]) as any
        }
        if (params?.[0] === '/atm/test/hello_world.txt') {
          return makeResult([
            { OBJECT_TYPE: '*STMF', DATA_SIZE: helloWorld.length },
          ]) as any
        }
        if (params?.[0] === '/atm/test/large.bin') {
          return makeResult([
            { OBJECT_TYPE: '*STMF', DATA_SIZE: largeBinary.length },
          ]) as any
        }
        return makeResult([]) as any
      }
      if (params?.[0] === '/atm/test/hello_world.txt') {
        return makeResult([{ LINE: helloWorld }]) as any
      }
      if (params?.[0] === '/atm/test/large.bin') {
        return makeResult([{ LINE: largeBinary }]) as any
      }
      return makeResult([]) as any
    })

    const ifs = createConnection(conn, logger).ifs()

    const textData = (
      await buffer(
        ifs.createReadStream(Promise.resolve('/atm/test/hello_world.txt')),
      )
    ).toString('utf8')
    assert.equal(textData, 'Halló heimur!\n')

    const binData = await buffer(ifs.createReadStream('/atm/test/large.bin'))
    assert.equal(binData.equals(largeBinary), true)

    const emptyData = await buffer(ifs.createReadStream('/atm/test/empty.txt'))
    assert.equal(emptyData.length, 0)

    const missingRs = ifs.createReadStream('/atm/test/missing.txt')
    missingRs.resume()
    const [missingErr] = await once(missingRs, 'error')
    assert.ok(isOops(missingErr))
    assert.match(missingErr.message, /not found/i)
  })

  it('yields chunks of at most 65536 bytes when iterated with for-await', async () => {
    const payload = Buffer.alloc(256 * 1024, 0x42)
    const conn = createMockConn(
      async () => makeResult([{ LINE: payload }]) as any,
    )
    const ifs = createConnection(conn, logger).ifs()

    const chunks: Buffer[] = []
    for await (const chunk of ifs.createReadStream('/atm/test/big.bin')) {
      chunks.push(chunk as Buffer)
    }

    assert.equal(Buffer.concat(chunks).equals(payload), true)
    assert.equal(Math.max(...chunks.map((c) => c.length)), 65536)
    assert.equal(chunks.length, 4)
  })

  it('sizes initialBufferSize so it never equals the file length (1 MiB odbc bug)', async () => {
    const sizes: Record<string, number> = {
      '/atm/test/exact_64k.bin': 65536,
      '/atm/test/exact_1mb.bin': 1024 * 1024,
      '/atm/test/huge.bin': 20 * 1024 * 1024,
    }
    const seenInitialBufferSizes: Record<string, number | undefined> = {}
    const conn = createMockConn(async (sql, params, options) => {
      const path = String(params?.[0])
      if (sql.includes('IFS_OBJECT_STATISTICS')) {
        return makeResult([
          { OBJECT_TYPE: '*STMF', DATA_SIZE: sizes[path] },
        ]) as any
      }
      seenInitialBufferSizes[path] = options?.initialBufferSize
      return makeResult([{ LINE: Buffer.from('ok') }]) as any
    })

    const ifs = createConnection(conn, logger).ifs()

    for (const [path, size] of Object.entries(sizes)) {
      await buffer(ifs.createReadStream(path))
      assert.notEqual(seenInitialBufferSizes[path], size)
    }

    assert.equal(seenInitialBufferSizes['/atm/test/exact_64k.bin'], 65537)
    assert.equal(
      seenInitialBufferSizes['/atm/test/exact_1mb.bin'],
      1024 * 1024 + 1,
    )
    assert.equal(seenInitialBufferSizes['/atm/test/huge.bin'], 1024 * 1024)
  })

  it('writes single chunks, multi-chunk binaries, empty files, append mode, and ccsid', async () => {
    const writes: Array<{
      path: string
      bytes: number
      overwrite: string
      ccsid?: number
    }> = []
    const conn = createMockConn(async (sql, params) => {
      assert.ok(sql.includes('IFS_WRITE_BINARY'))
      writes.push({
        path: String(params?.[0]),
        bytes: (params?.[1] as Buffer).length,
        overwrite: String(params?.[2]),
        ccsid: params?.[3] as number | undefined,
      })
      return makeResult([]) as any
    })

    const ifs = createConnection(conn, logger).ifs()

    // Empty file creation
    const emptyWs = ifs.createWriteStream('/atm/test2/empty.txt', {
      append: false,
    })
    emptyWs.end()
    await once(emptyWs, 'finish')

    // Append mode with CCSID
    const appendWs = ifs.createWriteStream(
      Promise.resolve('/atm/test2/log.txt'),
      { append: true, ccsid: 1208 },
    )
    appendWs.end(Buffer.from('hello'))
    await once(appendWs, 'finish')

    // Large binary > 512KB triggers REPLACE on first flush and APPEND on second
    const chunkA = Buffer.alloc(400 * 1024, 1)
    const chunkB = Buffer.alloc(200 * 1024, 2)
    const chunkC = Buffer.alloc(50 * 1024, 3)
    const src = Readable.from([chunkA, chunkB, chunkC])
    await pipeline(src, ifs.createWriteStream('/atm/test2/big.bin'))

    assert.deepEqual(writes, [
      {
        path: '/atm/test2/empty.txt',
        bytes: 0,
        overwrite: 'REPLACE',
        ccsid: undefined,
      },
      {
        path: '/atm/test2/log.txt',
        bytes: 5,
        overwrite: 'APPEND',
        ccsid: 1208,
      },
      {
        path: '/atm/test2/big.bin',
        bytes: 600 * 1024,
        overwrite: 'REPLACE',
        ccsid: undefined,
      },
      {
        path: '/atm/test2/big.bin',
        bytes: 50 * 1024,
        overwrite: 'APPEND',
        ccsid: undefined,
      },
    ])
  })

  it('propagates ODBC errors on read and write streams as oops-error', async () => {
    const conn = createMockConn(async () => {
      throw new Error('IFS failure')
    })
    const ifs = createConnection(conn, logger).ifs()

    const rs = ifs.createReadStream('/atm/test/bad.txt')
    rs.resume()
    const [readErr] = await once(rs, 'error')
    assert.ok(isOops(readErr))
    assert.equal(readErr.message, 'IFS failure')

    const ws = ifs.createWriteStream('/atm/test/bad.txt')
    ws.end(Buffer.from('data'))
    const [writeErr] = await once(ws, 'error')
    assert.ok(isOops(writeErr))
    assert.equal(writeErr.message, 'IFS failure')
  })
})
