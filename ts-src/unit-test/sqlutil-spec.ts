import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { toInsertSql } from '../lib/sqlutil.js'

describe('sqlutil', () => {
  it('builds INSERT SQL for a single record', () => {
    const sql = toInsertSql('MYLIB.USERS', [{ NAME: 'Alice', AGE: 30 }])
    assert.equal(sql, 'INSERT INTO MYLIB.USERS (NAME, AGE) VALUES (?, ?)')
  })

  it('builds multi-row INSERT SQL for multiple records', () => {
    const sql = toInsertSql('USERS', [
      { NAME: 'Alice', AGE: 30 },
      { NAME: 'Bob', AGE: 25 },
    ])
    assert.equal(sql, 'INSERT INTO USERS (NAME, AGE) VALUES (?, ?), (?, ?)')
  })

  it('throws when given an empty record list', () => {
    assert.throws(() => toInsertSql('USERS', []), /empty record list/)
  })
})
