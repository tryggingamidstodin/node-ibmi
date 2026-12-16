import assert from 'node:assert/strict'
import { after, before, beforeEach, describe, it } from 'node:test'
import { Connection, MessageQ } from '../index.js'
import { createTestPool, hasCredentials } from './db.js'

describe('MessageQ integration', { skip: !hasCredentials }, () => {
  const suffix = Math.floor(Math.random() * 1e7)
    .toString()
    .padStart(7, '0')
  const queueName = `NIM${suffix}`

  let db: Connection
  let library = ''
  let created = false
  let msgq: MessageQ

  const runCommand = (command: string) =>
    db.query('CALL QSYS2.QCMDEXC(?)', [command])

  before(async () => {
    db = createTestPool()
    if (process.env.AS400_TEST_MESSAGE_Q) {
      msgq = await db.openMessageQ({
        name: process.env.AS400_TEST_MESSAGE_Q,
      })
      return
    }

    const rows = await db.query<{ LIB: string }>(
      `SELECT SCHEMA_NAME AS LIB FROM QSYS2.LIBRARY_LIST_INFO
       WHERE TYPE = 'CURRENT'`,
    )
    assert.ok(rows.length > 0, 'the library list needs a current library')
    library = rows[0].LIB

    await runCommand(`CRTMSGQ MSGQ(${library}/${queueName})`)
    created = true
    msgq = await db.openMessageQ({
      path: `/QSYS.LIB/${library}.LIB/${queueName}.MSGQ`,
    })
  })

  after(async () => {
    try {
      if (created) {
        await runCommand(`DLTMSGQ MSGQ(${library}/${queueName})`)
      }
    } finally {
      await db?.close()
    }
  })

  beforeEach(async () => {
    while ((await msgq.read()) !== null) {
      // Clear queue
    }
  })

  it(
    'should open a message queue and write/read a message',
    { timeout: 5000 },
    async () => {
      const testMessage = 'Test Message'
      await msgq.sendInformational(testMessage)
      assert.strictEqual(await msgq.read(), testMessage)
      assert.strictEqual(await msgq.read(), null)
    },
  )

  it(
    'should handle single quotes in informational messages',
    { timeout: 5000 },
    async () => {
      const testMessage = "It's a quoted 'message'"
      await msgq.sendInformational(testMessage)
      assert.strictEqual(await msgq.read(), testMessage)
    },
  )

  it('should wait for an incoming message', { timeout: 5000 }, async () => {
    const pending = msgq.read({ wait: 4 })
    await new Promise((resolve) => setTimeout(resolve, 300))
    await msgq.sendInformational('Delayed Message')
    assert.strictEqual(await pending, 'Delayed Message')
  })
})
