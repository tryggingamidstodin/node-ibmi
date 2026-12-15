import { after, before, describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { Connection, pool } from '../index.js'

const hasCredentials = Boolean(
  process.env.AS400_HOST &&
  process.env.AS400_USERNAME &&
  process.env.AS400_PASSWORD,
)

const LARGE_DATASET_SIZE = 10_000
const LARGE_DATASET_SQL = `
  WITH digits (d) AS (
    VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)
  ),
  nums (n) AS (
    SELECT d1.d * 1000 + d2.d * 100 + d3.d * 10 + d4.d + 1
    FROM digits d1
    CROSS JOIN digits d2
    CROSS JOIN digits d3
    CROSS JOIN digits d4
  )
  SELECT n AS ROW_NUM, CAST('ROW-' || CAST(n AS VARCHAR(10)) AS CHAR(20)) AS LABEL
  FROM nums
  ORDER BY n
`

interface LargeDatasetRow {
  ROW_NUM: number
  LABEL: string
}

describe('DB2 ODBC integration', { skip: !hasCredentials }, () => {
  let db: Connection

  before(async () => {
    db = await pool({
      host: process.env.AS400_HOST,
      user: process.env.AS400_USERNAME,
      password: process.env.AS400_PASSWORD,
    })
  })

  after(async () => {
    await db?.close()
  })

  it('connects to IBM i and queries SYSIBM.SYSDUMMY1', async () => {
    const rows = await db.query<{ IBMREQD: string }>(
      'SELECT IBMREQD FROM SYSIBM.SYSDUMMY1',
    )
    assert.equal(rows.length, 1)
    assert.equal(rows[0].IBMREQD, 'Y')
  })

  it('queries a large dataset (10,000 rows)', async () => {
    const rows = await db.query<LargeDatasetRow>(LARGE_DATASET_SQL)

    assert.equal(rows.length, LARGE_DATASET_SIZE)
    assert.equal(Number(rows[0].ROW_NUM), 1)
    assert.equal(rows[0].LABEL, 'ROW-1')
    assert.equal(
      Number(rows[LARGE_DATASET_SIZE - 1].ROW_NUM),
      LARGE_DATASET_SIZE,
    )
    assert.equal(
      rows[LARGE_DATASET_SIZE - 1].LABEL,
      `ROW-${LARGE_DATASET_SIZE}`,
    )
  })

  it('streams a large dataset (10,000 rows) via createReadStream', async () => {
    const stream = db.createReadStream(LARGE_DATASET_SQL, [], {
      fetchSize: 500,
    })

    let count = 0
    let firstRow: LargeDatasetRow | undefined
    let lastRow: LargeDatasetRow | undefined

    for await (const rawRow of stream) {
      const row = rawRow as LargeDatasetRow
      count++
      assert.equal(Number(row.ROW_NUM), count)
      if (count === 1) {
        firstRow = row
      }
      lastRow = row
    }

    assert.equal(count, LARGE_DATASET_SIZE)
    assert.equal(firstRow?.LABEL, 'ROW-1')
    assert.equal(lastRow?.LABEL, `ROW-${LARGE_DATASET_SIZE}`)
  })

  it('iterates a large dataset (10,000 rows) via execute().asIterable()', async () => {
    const stmt = await db.execute(LARGE_DATASET_SQL, [], {
      fetchSize: 1000,
    })

    let count = 0
    let lastRow: LargeDatasetRow | undefined

    for await (const row of stmt.asIterable<LargeDatasetRow>()) {
      count++
      assert.equal(Number(row.ROW_NUM), count)
      lastRow = row
    }

    assert.equal(count, LARGE_DATASET_SIZE)
    assert.equal(lastRow?.LABEL, `ROW-${LARGE_DATASET_SIZE}`)
    assert.deepEqual(
      stmt.metadata().map((col) => col.name),
      ['ROW_NUM', 'LABEL'],
    )
  })
})
