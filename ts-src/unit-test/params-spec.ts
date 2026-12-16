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

  it('formats Date parameters in UTC as ODBC timestamp strings', () => {
    assert.equal(
      normalizeParam(new Date('2026-01-15T10:20:30.123Z')),
      '2026-01-15 10:20:30.123',
    )
    assert.equal(
      normalizeParam(new Date(Date.UTC(2014, 0, 15))),
      '2014-01-15 00:00:00.000',
    )
    assert.equal(
      normalizeParam(new Date(Date.UTC(2014, 0, 16, 15, 32, 5))),
      '2014-01-16 15:32:05.000',
    )
    assert.equal(
      normalizeParam(new Date('2014-01-15T00:00:00+02:00')),
      '2014-01-14 22:00:00.000',
    )
    assert.equal(normalizeParam(new Date(0)), '1970-01-01 00:00:00.000')
    assert.throws(() => normalizeParam(new Date('invalid')), RangeError)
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
    assert.equal(trimRowStrings(row, false), row)
  })

  it('converts ArrayBuffer binary columns to Buffer regardless of trim setting', () => {
    const bytes = Uint8Array.from([0x01, 0x02, 0x03, 0xff])
    const existingBuf = Buffer.from('keep')
    const row = {
      NAME: 'padded   ',
      BLOB_COL: bytes.buffer,
      BUF_COL: existingBuf,
      BIG_COL: 9007199254740993n,
      NULL_COL: null,
    }

    const trimmed = trimRowStrings(row, true)
    assert.equal(trimmed.NAME, 'padded')
    assert.ok(Buffer.isBuffer(trimmed.BLOB_COL))
    assert.deepEqual(trimmed.BLOB_COL, Buffer.from([0x01, 0x02, 0x03, 0xff]))
    assert.equal(trimmed.BUF_COL, existingBuf)
    assert.equal(trimmed.BIG_COL, 9007199254740993n)
    assert.equal(trimmed.NULL_COL, null)

    const untrimmed = trimRowStrings(row, false)
    assert.equal(untrimmed.NAME, 'padded   ')
    assert.ok(Buffer.isBuffer(untrimmed.BLOB_COL))
    assert.deepEqual(untrimmed.BLOB_COL, Buffer.from([0x01, 0x02, 0x03, 0xff]))
    assert.equal(untrimmed.BUF_COL, existingBuf)
  })
})
