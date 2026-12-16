import assert from 'node:assert/strict'
import { after, before, describe, it } from 'node:test'
import { isOops } from 'oops-error'
import { Connection } from '../index.js'
import { createTestPool, hasCredentials } from './db.js'

describe('PGM integration', { skip: !hasCredentials }, () => {
  let db: Connection

  before(async () => {
    db = await createTestPool()
  })

  after(async () => {
    await db?.close()
  })

  it('should run rpg program', { timeout: 15000 }, async () => {
    const getIsk = db.defineProgram<{ mynt: string }, { mynt: string }>({
      programName: 'GET_ISK',
      paramsSchema: [{ name: 'mynt', size: 3 }],
    })
    const result = await Promise.all([
      getIsk({ mynt: 'Kr.' }),
      getIsk({ mynt: 'EUR' }),
    ])
    assert.strictEqual(result[0].mynt, 'ISK')
    assert.strictEqual(result[1].mynt, 'EUR')
  })

  it('should run GETNETFG', async () => {
    const getNetfang = db.defineProgram<
      { kt: string },
      { kt: number; email: string; valid: string }
    >({
      programName: 'GETNETFG',
      paramsSchema: [
        { name: 'kt', size: 10, decimals: 0 },
        { name: 'email', size: 30 },
        { name: 'valid', size: 1 },
      ],
    })
    const result = await getNetfang({ kt: '0123456789' })
    assert.strictEqual(result.valid, 'N')
  })

  it('should run pgm with datastructure param', async () => {
    const tstDs = db.defineProgram<
      { p1: { txt1: string; num1: number; num2: number } },
      { p1: { txt1: string; num1: number; num2: number } }
    >({
      programName: 'TST_DS',
      paramsSchema: [
        {
          p1: [
            { name: 'txt1', size: 3 },
            { name: 'num1', size: 9, decimals: 0 },
            { name: 'num2', type: 'numeric', size: 9, decimals: 0 },
          ],
        },
      ],
    })

    const result = await tstDs({ p1: { txt1: 'tst', num1: 400, num2: 7 } })
    assert.strictEqual(result.p1.txt1, 'tst')
    assert.strictEqual(result.p1.num1, 401)
    assert.strictEqual(result.p1.num2, 8)
  })

  it('should run pgm with datastructure param with columns format', async () => {
    const tstDs = db.defineProgram<
      { p1: { txt1: string; num1: number; num2: number } },
      { p1: { txt1: string; num1: number; num2: number } }
    >({
      programName: 'TST_DS',
      paramsSchema: [
        {
          p1: [
            { name: 'txt1', typeName: 'VARCHAR', precision: 3, scale: 0 },
            { name: 'num1', typeName: 'DECIMAL', precision: 9, scale: 0 },
            { name: 'num2', typeName: 'NUMERIC', precision: 9, scale: 0 },
          ],
        },
      ],
    })

    const result = await tstDs({ p1: { txt1: 'tst', num1: 400, num2: 7 } })
    assert.strictEqual(result.p1.txt1, 'tst')
    assert.strictEqual(result.p1.num1, 401)
    assert.strictEqual(result.p1.num2, 8)
  })

  it('should get timeout errors', async () => {
    const brokenProgram = db.pgm(
      'DTQHANG',
      [{ name: 'strengur', size: 7 }],
      'WTMEXC',
    )

    await assert.rejects(
      () => brokenProgram({ strengur: 'abcd123' }, 3),
      (err: unknown) => {
        assert.ok(isOops(err))
        assert.equal(err.category, 'OperationalError')
        assert.match(err.message, /timed out/i)
        return true
      },
    )
  })
})
