import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { insertListInOneStatement, toInsertSql } from '../lib/sqlutil.js'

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

  it('returns empty array when insertListInOneStatement is given no rows', async () => {
    let called = false
    const ids = await insertListInOneStatement(
      {
        async query() {
          called = true
          return []
        },
      },
      'USERS',
      'ID',
      [],
    )
    assert.deepEqual(ids, [])
    assert.equal(called, false)
  })

  it('maps uppercase or original-case id column values to numbers', async () => {
    const ids = await insertListInOneStatement(
      {
        async query<T>() {
          return [{ ID: '101' }, { id: 102 }] as unknown as T[]
        },
      },
      'USERS',
      'id',
      [{ NAME: 'Alice' }, { NAME: 'Bob' }],
    )
    assert.deepEqual(ids, [101, 102])
  })
})
