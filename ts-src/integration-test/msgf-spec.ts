import assert from 'node:assert/strict'
import { after, before, describe, it } from 'node:test'
import { Connection } from '../index.js'
import { createTestPool, hasCredentials } from './db.js'

describe('MessageFileHandler integration', { skip: !hasCredentials }, () => {
  let db: Connection

  before(() => {
    db = createTestPool()
  })

  after(async () => {
    await db?.close()
  })

  it(
    'should open a message file and read an id',
    { timeout: 5000 },
    async () => {
      const file = await db.openMessageFile({
        path: '/QSYS.LIB/QCPFMSG.MSGF',
      })
      const msg = await file.read({ messageId: 'CPF2105' })
      const expectedText = 'Object &1 in &2 type *&3 not found.'
      const text = await msg.getText()
      assert.strictEqual(text, expectedText)
    },
  )

  it(
    'should reject when reading a non-existent message id',
    { timeout: 5000 },
    async () => {
      const file = await db.openMessageFile({
        path: '/QSYS.LIB/QCPFMSG.MSGF',
      })
      await assert.rejects(
        () => file.read({ messageId: 'ZZZ9999' }),
        /not found/i,
      )
    },
  )
})
