import assert from 'node:assert/strict'
import { after, before, beforeEach, describe, it } from 'node:test'
import { Connection, DataQ, KeyedDataQ } from '../index.js'
import { createTestConnection, createTestPool, hasCredentials } from './db.js'

describe('DataQ integration', { skip: !hasCredentials }, () => {
  const suffix = Math.floor(Math.random() * 1e7)
    .toString()
    .padStart(7, '0')
  const plainQueueName = `NIB${suffix}`
  const keyedQueueName = `NIK${suffix}`

  let db: Connection
  let library = ''
  let plainCreated = false
  let keyedCreated = false
  let dataQ: DataQ
  let keyedDataQ: KeyedDataQ

  const runCommand = (command: string) =>
    db.query('CALL QSYS2.QCMDEXC(?)', [command])

  before(async () => {
    db = await createTestPool()
    const rows = await db.query<{ LIB: string }>(
      `SELECT SCHEMA_NAME AS LIB FROM QSYS2.LIBRARY_LIST_INFO
       WHERE TYPE = 'CURRENT'`,
    )
    assert.ok(rows.length > 0, 'the library list needs a current library')
    library = rows[0].LIB

    await runCommand(`CRTDTAQ DTAQ(${library}/${plainQueueName}) MAXLEN(100)`)
    plainCreated = true
    dataQ = db.createDataQ({
      path: `/QSYS.LIB/${library}.LIB/${plainQueueName}.DTAQ`,
    })

    await runCommand(
      `CRTDTAQ DTAQ(${library}/${keyedQueueName}) MAXLEN(100) SEQ(*KEYED) KEYLEN(11)`,
    )
    keyedCreated = true
    keyedDataQ = db.createKeyedDataQ({
      path: `/QSYS.LIB/${library}.LIB/${keyedQueueName}.DTAQ`,
    })
  })

  after(async () => {
    try {
      if (plainCreated) {
        await runCommand(`DLTDTAQ DTAQ(${library}/${plainQueueName})`)
      }
      if (keyedCreated) {
        await runCommand(`DLTDTAQ DTAQ(${library}/${keyedQueueName})`)
      }
    } finally {
      await db?.close()
    }
  })

  describe('plain dataQ', () => {
    beforeEach(async () => {
      while ((await dataQ.read({ wait: 0 })) !== null) {
        // empty the queue
      }
    })

    it('should resolve with null when the queue is empty', async () => {
      assert.strictEqual(await dataQ.peek(), null)
      assert.strictEqual(await dataQ.read(), null)
      assert.strictEqual(await dataQ.read({ wait: 1 }), null)
    })

    it('should write, peek and read', async () => {
      await dataQ.write('ping')

      assert.strictEqual(await dataQ.peek(), 'ping')
      assert.strictEqual(await dataQ.read(), 'ping')
      assert.strictEqual(await dataQ.peek(), null)
    })

    it('should find the data queue by name in the library list', async () => {
      const byName = db.createDataQ({ name: plainQueueName })
      await byName.write('ping')

      assert.strictEqual(await dataQ.peek(), 'ping')
      assert.strictEqual(await byName.read(), 'ping')
    })

    it('should read and write using a direct connection', async () => {
      const directDb = await createTestConnection()
      try {
        const directQueue = directDb.createDataQ({
          path: `/QSYS.LIB/${library}.LIB/${plainQueueName}.DTAQ`,
        })
        await directQueue.write('direct')
        assert.strictEqual(await directQueue.peek(), 'direct')
        assert.strictEqual(await directQueue.read(), 'direct')
        assert.strictEqual(await directQueue.read(), null)
        assert.strictEqual(
          (await directDb.query('SELECT * FROM SYSIBM.SYSDUMMY1')).length,
          1,
        )
      } finally {
        await directDb.close()
      }
    })

    it('should wait for an entry', { timeout: 5000 }, async () => {
      const result = dataQ.read({ wait: 4 })
      await new Promise((resolve) => setTimeout(resolve, 500))
      await dataQ.write('ping')

      assert.strictEqual(await result, 'ping')
    })
  })

  describe('keyed dataQ', () => {
    it('should read and write', { timeout: 5000 }, async () => {
      const result = keyedDataQ.read('mytestkey  ')
      await new Promise((resolve) => setTimeout(resolve, 200))
      await keyedDataQ.write('mytestkey  ', 'ping')

      assert.strictEqual(await result, 'ping')
    })

    it('should fail on timeout', async () => {
      await assert.rejects(
        keyedDataQ.read({ key: 'mytestkey  ', wait: 1 }),
        (err: Error) => err.message.includes('timeout, key: mytestkey  '),
      )
    })

    it('should write to response', { timeout: 5000 }, async () => {
      const responder = keyedDataQ
        .read({ key: 'mytestkey  ', wait: 4, writeKeyLength: 11 })
        .then(async (res) => {
          assert.strictEqual(res.data, 'ping')
          await res.write('pong')
        })

      await new Promise((resolve) => setTimeout(resolve, 200))
      await keyedDataQ.write('mytestkey  ', 'returnkey  ping')

      const reply = await keyedDataQ.read({ key: 'returnkey  ', wait: 4 })
      assert.strictEqual(reply, 'pong')
      await responder
    })
  })

  describe('dataQ that does not exist', () => {
    it('should fail', async () => {
      const missing = db.createDataQ({
        path: '/QSYS.LIB/QTEMP.LIB/NOSUCHDTAQ.DTAQ',
      })
      await assert.rejects(missing.peek(), /not found|does not exist/i)
    })
  })
})
