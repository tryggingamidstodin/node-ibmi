import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import {
  normalizeParam,
  normalizeParams,
  trimRowStrings,
} from '../lib/params.js'

describe('params utilities', () => {
  it('normalizes primitive, Date, Buffer, CLOB, BLOB, and nullish values', () => {
    const date = new Date('2026-01-15T10:20:30.123Z')
    assert.equal(normalizeParam(null), null)
    assert.equal(normalizeParam(undefined), null)
    assert.equal(normalizeParam('hello'), 'hello')
    assert.equal(normalizeParam(42), 42)
    assert.equal(normalizeParam(true), 1)
    assert.equal(normalizeParam(false), 0)
    assert.equal(normalizeParam(1234567890123456789n), '1234567890123456789')
    assert.equal(normalizeParam(date), '2026-01-15 10:20:30.123')
    const buf = Buffer.from('abc')
    assert.equal(normalizeParam(buf), buf)
    assert.equal(
      normalizeParam({ type: 'CLOB', value: 'long text' }),
      'long text',
    )
    const blobBuf = Buffer.from('bin')
    assert.equal(normalizeParam({ type: 'BLOB', value: blobBuf }), blobBuf)
    assert.deepEqual(
      normalizeParam({
        type: 'BLOB',
        value: Buffer.from('raw').toString('base64'),
      }),
      Buffer.from('raw'),
    )
  })

  it('normalizes parameter arrays', () => {
    assert.deepEqual(normalizeParams(), [])
    assert.deepEqual(normalizeParams(['a', undefined, true]), ['a', null, 1])
  })

  it('trims trailing whitespace on string columns when trim is enabled', () => {
    const row = { ID: 1, NAME: '  Alice   ', CODE: 'AB  ', EMPTY: null }
    assert.deepEqual(trimRowStrings(row, true), {
      ID: 1,
      NAME: '  Alice',
      CODE: 'AB',
      EMPTY: null,
    })
    assert.deepEqual(trimRowStrings(row, false), row)
  })
})
