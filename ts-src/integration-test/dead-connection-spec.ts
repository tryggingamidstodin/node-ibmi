import assert from 'node:assert/strict'
import { pipeline } from 'node:stream/promises'
import { after, before, describe, it } from 'node:test'
import { BaseConnection, Connection, parseJsonArray } from '../index.js'
import { createTestPool, hasCredentials } from './db.js'

// Simulates the IBM i dropping a connection while it sits idle in the pool by
// ending the server job of that connection. Needs authority to end the
// caller's own QZDASOINIT jobs, which a normal user has.

const jobNameSql = 'select qsys2.job_name as JOB from sysibm.sysdummy1'

async function jobName(db: BaseConnection): Promise<string> {
  const [row] = await db.query<{ JOB: string }>(jobNameSql)
  return row.JOB.trim()
}

describe(
  'dead pooled connection',
  { skip: !hasCredentials, timeout: 60000, concurrency: true },
  () => {
    let admin: Connection

    before(() => {
      admin = createTestPool()
    })

    after(async () => {
      await admin?.close()
    })

    async function waitForJobsToEnd(jobs: Iterable<string>) {
      const remaining = new Set(jobs)
      const deadline = Date.now() + 5000
      while (remaining.size > 0 && Date.now() < deadline) {
        try {
          const rows = await admin.query<{ JOB_NAME: string }>(
            "select JOB_NAME from table(qsys2.active_job_info(job_name_filter => 'QZDASOINIT'))",
          )
          const active = new Set(rows.map((r) => r.JOB_NAME.trim()))
          for (const job of remaining) {
            if (!active.has(job)) {
              remaining.delete(job)
            }
          }
          if (remaining.size === 0) {
            break
          }
        } catch {
          await new Promise((resolve) => setTimeout(resolve, 1500))
          return
        }
        await new Promise((resolve) => setTimeout(resolve, 200))
      }
      // let the client see the socket close after the server job ends
      await new Promise((resolve) => setTimeout(resolve, 200))
    }

    async function endJob(job: string) {
      assert.ok(job.includes('QZDASOINIT'), `unexpected job ${job}`)
      await admin.update(
        `call qsys2.qcmdexc('ENDJOB JOB(${job}) OPTION(*IMMED)')`,
      )
      await waitForJobsToEnd([job])
    }

    // Gives the pool an idle connection and kills it on the server.
    async function poolWithDeadConnection(): Promise<{
      db: Connection
      deadJob: string
    }> {
      const db = createTestPool()
      const deadJob = await jobName(db)
      await endJob(deadJob)
      return { db, deadJob }
    }

    it('query gets a new connection', async () => {
      const { db, deadJob } = await poolWithDeadConnection()
      try {
        const job = await jobName(db)
        assert.notEqual(job, deadJob)
      } finally {
        await db.close()
      }
    })

    it('update gets a new connection', async () => {
      const { db } = await poolWithDeadConnection()
      try {
        const updated = await db.update('delete from tsttbl where 1 = 0')
        assert.equal(updated, 0)
      } finally {
        await db.close()
      }
    })

    it('read stream gets a new connection', async () => {
      const { db } = await poolWithDeadConnection()
      try {
        const rows: unknown[] = []
        await pipeline(
          db.createReadStream(jobNameSql),
          parseJsonArray(),
          async (parsed) => {
            for await (const row of parsed) {
              rows.push(row)
            }
          },
        )
        assert.ok(rows.length > 0)
      } finally {
        await db.close()
      }
    })

    it('transaction gets a new connection', async () => {
      const { db, deadJob } = await poolWithDeadConnection()
      try {
        const transaction = await db.transaction(async (tx) => {
          return jobName(tx)
        })
        assert.notEqual(transaction, deadJob)
      } finally {
        await db.close()
      }
    })

    it('skips several dead connections in the pool', async () => {
      const db = createTestPool()
      try {
        const jobs = new Set(
          await Promise.all([1, 2, 3, 4].map(() => jobName(db))),
        )
        for (const job of jobs) {
          await admin.update(
            `call qsys2.qcmdexc('ENDJOB JOB(${job}) OPTION(*IMMED)')`,
          )
        }
        await waitForJobsToEnd(jobs)
        const job = await jobName(db)
        assert.ok(!jobs.has(job), 'should not reuse a dead connection')
      } finally {
        await db.close()
      }
    })

    it('does not hide errors that are not connection errors', async () => {
      const db = createTestPool()
      try {
        await assert.rejects(() =>
          db.query('select * from table_that_does_not_exist'),
        )
      } finally {
        await db.close()
      }
    })
  },
)
