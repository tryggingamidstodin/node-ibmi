import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { isOops, type Oops, programmerOops } from 'oops-error'
import { ErrorContext, handleError } from '../lib/handleError.js'

function captureOops(
  err: unknown,
  context: ErrorContext = { sql: 'select 1 from x' },
): Oops {
  try {
    handleError(context)(err)
  } catch (caught) {
    assert.ok(isOops(caught))
    return caught
  }
  throw new Error('handleError did not throw')
}

describe('handleError', () => {
  it('keeps message, category, context, and cause for a plain Error', () => {
    const original = new Error('something went wrong')
    const err = captureOops(original, { sql: 'select 1 from x', params: [42] })

    assert.equal(err.message, 'something went wrong')
    assert.equal(err.category, 'ProgrammerError')
    assert.equal(err.context?.sql, 'select 1 from x')
    assert.deepEqual(err.context?.params, [42])
    assert.equal(err.context?.sqlError, undefined)
    assert.equal(err.cause, original)
  })

  it('stringifies non-Error values', () => {
    const err = captureOops('raw failure')

    assert.equal(err.message, 'raw failure')
    assert.equal(err.category, 'ProgrammerError')
    assert.equal(err.cause, 'raw failure')
    assert.equal(err.context?.sqlError, undefined)
  })

  it('rethrows an existing Oops error without double-wrapping', () => {
    const existing = programmerOops({
      message: 'already wrapped',
      context: {
        sql: 'select 1',
        params: ['a'],
        sqlError: { sqlState: '42703', errorCode: -206 },
      },
    })
    const caught = captureOops(existing, { sql: 'other sql' })

    assert.equal(caught, existing)
    assert.equal(caught.context?.sql, 'select 1')
  })

  it('categorises connection errors as OperationalError', () => {
    const odbcErr = Object.assign(new Error('ODBC failure'), {
      odbcErrors: [
        {
          state: '08S01',
          code: 0,
          message: 'Communication link failure.',
        },
      ],
    })
    const err1 = captureOops(odbcErr)
    assert.equal(err1.category, 'OperationalError')

    const err2 = captureOops(new Error('The connection does not exist.'))
    assert.equal(err2.category, 'OperationalError')
  })

  it('extracts single odbcError diagnostics into context.sqlError and formats message', () => {
    const odbcErr = Object.assign(new Error('[odbc] Error executing query'), {
      odbcErrors: [
        {
          state: '42703',
          code: -206,
          message: 'Column NOPE not in specified tables.',
        },
      ],
    })

    const err = captureOops(odbcErr, { sql: 'select nope from x', params: [] })

    assert.equal(
      err.message,
      '[42703] (-206) Column NOPE not in specified tables.',
    )
    assert.equal(err.category, 'ProgrammerError')
    assert.deepEqual(err.context?.sqlError, {
      sqlState: '42703',
      errorCode: -206,
    })
    assert.equal(err.context?.sql, 'select nope from x')
    assert.deepEqual(err.context?.params, [])
  })

  it('collects multiple chained odbcErrors into context.sqlError.chained', () => {
    const odbcErr = Object.assign(new Error('ODBC failure'), {
      odbcErrors: [
        { state: '23505', code: -803, message: 'Duplicate key value' },
        { state: '42703', code: -206, message: 'Column not found' },
        { state: '22001', code: -302, message: 'String data right truncation' },
      ],
    })

    const err = captureOops(odbcErr)

    assert.equal(
      err.message,
      '[23505] (-803) Duplicate key value; [42703] (-206) Column not found; [22001] (-302) String data right truncation',
    )
    assert.deepEqual(err.context?.sqlError, {
      sqlState: '23505',
      errorCode: -803,
      chained: [
        {
          message: 'Column not found',
          sqlState: '42703',
          errorCode: -206,
        },
        {
          message: 'String data right truncation',
          sqlState: '22001',
          errorCode: -302,
        },
      ],
    })
  })

  it('handles partial or missing fields in odbcErrors entries', () => {
    const odbcErr = Object.assign(new Error('ODBC failure'), {
      odbcErrors: [{ state: undefined, code: undefined, message: undefined }],
    })

    const err = captureOops(odbcErr)

    assert.deepEqual(err.context?.sqlError, { errorCode: 0 })
    assert.equal(err.message, '[] (0) ')
  })

  it('preserves batch params in context', () => {
    const batchParams = [
      ['foo', 1],
      ['bar', 2],
    ]
    const err = captureOops(new Error('batch error'), {
      sql: 'insert into t values (?, ?)',
      params: batchParams,
    })

    assert.equal(err.context?.sql, 'insert into t values (?, ?)')
    assert.deepEqual(err.context?.params, batchParams)
  })
})
