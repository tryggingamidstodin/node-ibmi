import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { Db2OdbcError, ErrorContext, handleError } from '../lib/handleError.js'

function captureError(
  err: unknown,
  context: ErrorContext = { sql: 'select 1 from x' },
): Db2OdbcError {
  try {
    handleError(context)(err)
  } catch (caught) {
    assert.ok(caught instanceof Db2OdbcError)
    return caught
  }
  throw new Error('handleError did not throw')
}

describe('handleError', () => {
  it('keeps message, context, and cause for a plain Error', () => {
    const original = new Error('something went wrong')
    const err = captureError(original, { sql: 'select 1 from x', params: [42] })

    assert.equal(err.name, 'Db2OdbcError')
    assert.equal(err.message, 'something went wrong')
    assert.equal(err.sql, 'select 1 from x')
    assert.deepEqual(err.params, [42])
    assert.deepEqual(err.odbcErrors, [])
    assert.equal(err.cause, original)
  })

  it('stringifies non-Error values', () => {
    const err = captureError('raw failure')

    assert.equal(err.message, 'raw failure')
    assert.equal(err.cause, 'raw failure')
    assert.deepEqual(err.odbcErrors, [])
  })

  it('rethrows an existing Db2OdbcError without double-wrapping', () => {
    const existing = new Db2OdbcError(
      'already wrapped',
      { sql: 'select 1', params: ['a'] },
      [{ state: '42703', code: -206, message: 'Column not found' }],
    )
    const caught = captureError(existing, { sql: 'other sql' })

    assert.equal(caught, existing)
    assert.equal(caught.sql, 'select 1')
  })

  it('extracts single odbcError diagnostics and formats message', () => {
    const odbcErr = Object.assign(new Error('[odbc] Error executing query'), {
      odbcErrors: [
        {
          state: '42703',
          code: -206,
          message: 'Column NOPE not in specified tables.',
        },
      ],
    })

    const err = captureError(odbcErr, { sql: 'select nope from x', params: [] })

    assert.equal(
      err.message,
      '[42703] (-206) Column NOPE not in specified tables.',
    )
    assert.deepEqual(err.odbcErrors, [
      {
        state: '42703',
        code: -206,
        message: 'Column NOPE not in specified tables.',
      },
    ])
    assert.equal(err.sql, 'select nope from x')
    assert.deepEqual(err.params, [])
  })

  it('collects multiple chained odbcErrors', () => {
    const odbcErr = Object.assign(new Error('ODBC failure'), {
      odbcErrors: [
        { state: '23505', code: -803, message: 'Duplicate key value' },
        { state: '42703', code: -206, message: 'Column not found' },
        { state: '22001', code: -302, message: 'String data right truncation' },
      ],
    })

    const err = captureError(odbcErr)

    assert.equal(
      err.message,
      '[23505] (-803) Duplicate key value; [42703] (-206) Column not found; [22001] (-302) String data right truncation',
    )
    assert.equal(err.odbcErrors.length, 3)
    assert.deepEqual(err.odbcErrors[1], {
      state: '42703',
      code: -206,
      message: 'Column not found',
    })
  })

  it('handles partial or missing fields in odbcErrors entries', () => {
    const odbcErr = Object.assign(new Error('ODBC failure'), {
      odbcErrors: [{ state: undefined, code: undefined, message: undefined }],
    })

    const err = captureError(odbcErr)

    assert.deepEqual(err.odbcErrors, [{ state: '', code: 0, message: '' }])
    assert.equal(err.message, '[] (0) ')
  })

  it('preserves batch params in context', () => {
    const batchParams = [
      ['foo', 1],
      ['bar', 2],
    ]
    const err = captureError(new Error('batch error'), {
      sql: 'insert into t values (?, ?)',
      params: batchParams,
    })

    assert.equal(err.sql, 'insert into t values (?, ?)')
    assert.deepEqual(err.params, batchParams)
  })
})
