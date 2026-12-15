import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import { Db2OdbcError } from '../index.js'
import { createTestConnection, hasCredentials } from './db.js'

describe('connect', { skip: !hasCredentials }, () => {
  it('should connect', { timeout: 10000 }, async () => {
    const db = await createTestConnection()
    try {
      const nUpdated = await db.update('delete from tsttbl')
      assert.ok(nUpdated >= 0)
    } finally {
      await db.close()
    }
  })

  it('should close', { timeout: 6000 }, async () => {
    const db = await createTestConnection()
    await db.close()

    await assert.rejects(
      () => db.update('delete from tsttbl'),
      (err: unknown) => {
        assert.ok(err instanceof Db2OdbcError)
        return true
      },
    )
  })
})
