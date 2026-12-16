import assert from 'node:assert/strict'
import { once } from 'node:events'
import { Readable } from 'node:stream'
import { buffer } from 'node:stream/consumers'
import { pipeline } from 'node:stream/promises'
import { after, before, describe, it } from 'node:test'
import { Connection } from '../index.js'
import { createTestPool, hasCredentials } from './db.js'

describe('IFS integration', { skip: !hasCredentials }, () => {
  let db: Connection

  before(() => {
    db = createTestPool()
  })

  after(async () => {
    await db?.close()
  })

  it('should read file', { timeout: 50000 }, async () => {
    const stream = db.ifs().createReadStream('/atm/test/hello_world.txt')
    const data = (await buffer(stream)).toString()
    assert.strictEqual(data, 'Halló heimur!\n')
  })

  it('should get file metadata', async () => {
    const metadata = await db.ifs().fileMetadata('/atm/test/hello_world.txt')
    assert.deepStrictEqual(metadata, {
      exists: true,
      length: 15,
    })
  })

  describe('list files', () => {
    it('should list files', async () => {
      const files = await db.ifs().listFiles('/atm/test')
      assert.ok(files.length > 0)
    })

    it('should return empty array for empty folder', async () => {
      const files = await db.ifs().listFiles('/atm/test/emptyFolder')
      assert.strictEqual(files.length, 0)
    })

    it('should return empty array for a folder that does not exist', async () => {
      const files = await db.ifs().listFiles('/atm/test/does-not-exist')
      assert.strictEqual(files.length, 0)
    })

    it('should return empty array if the folder is a file', async () => {
      const files = await db.ifs().listFiles('/atm/test/hello_world.txt')
      assert.strictEqual(files.length, 0)
    })
  })

  describe('move file', () => {
    it('should return true if the file exist', async () => {
      const res = await db
        .ifs()
        .moveFile('/atm/test/file-to-move.txt', '/atm/test/file-moved.txt')
      assert.strictEqual(res, true)
      await db
        .ifs()
        .moveFile('/atm/test/file-moved.txt', '/atm/test/file-to-move.txt')
    })

    it('should return false if the file does not exist', async () => {
      const res = await db
        .ifs()
        .moveFile(
          '/atm/test/does-not-exist.txt',
          '/atm/test/does-not-exist2.txt',
        )
      assert.strictEqual(res, false)
    })
  })

  it('should get metadata for file that does not exists', async () => {
    const metadata = await db
      .ifs()
      .fileMetadata('/atm/test/___file_that_does_not_exists____.txt')

    assert.deepStrictEqual(metadata, {
      exists: false,
      length: 0,
    })
  })

  it('should read filename promise', { timeout: 50000 }, async () => {
    const stream = db
      .ifs()
      .createReadStream(Promise.resolve('/atm/test/hello_world.txt'))
    const data = (await buffer(stream)).toString()
    assert.strictEqual(data, 'Halló heimur!\n')
  })

  it('should write file', { timeout: 5000 }, async () => {
    const rs = db.ifs().createReadStream('/atm/test/hello_world.txt')
    const ws = db.ifs().createWriteStream('/atm/test2/new_file.txt', {
      append: false,
    })
    await pipeline(rs, ws)

    const stream = db.ifs().createReadStream('/atm/test2/new_file.txt')
    const data = (await buffer(stream)).toString()
    assert.strictEqual(data, 'Halló heimur!\n')
  })

  it('should pipe image', { timeout: 50000 }, async () => {
    const rs = db.ifs().createReadStream('/atm/test/image.jpg')
    const ws = db.ifs().createWriteStream('/atm/test2/image.jpg', {
      append: false,
    })
    await pipeline(rs, ws)

    const oldImage = db.ifs().createReadStream('/atm/test/image.jpg')
    const newImage = db.ifs().createReadStream('/atm/test2/image.jpg')
    const [a, b] = await Promise.all([buffer(oldImage), buffer(newImage)])
    assert.strictEqual(a.equals(b), true)
  })

  it('should create an empty file when nothing is written', async () => {
    const path = '/atm/test2/empty_file.txt'
    const ws = db.ifs().createWriteStream(path, { append: false })
    ws.end()
    await once(ws, 'finish')
    const metadata = await db.ifs().fileMetadata(path)
    assert.deepStrictEqual(metadata, { exists: true, length: 0 })
  })

  it('should read a file of exactly 1 MiB', { timeout: 50000 }, async () => {
    const path = '/atm/test2/exact_1mb.bin'
    const size = 1024 * 1024
    const expected = Buffer.alloc(size)
    for (let i = 0; i < size; i += 4) {
      expected.writeUInt32BE((i / 4) >>> 0, i)
    }

    try {
      await pipeline(
        Readable.from([expected], { objectMode: false }),
        db.ifs().createWriteStream(path, { append: false }),
      )
      const actual = await buffer(db.ifs().createReadStream(path))
      assert.strictEqual(actual.length, size)
      assert.ok(actual.equals(expected))
    } finally {
      await db.ifs().deleteFile(path)
    }
  })
})
