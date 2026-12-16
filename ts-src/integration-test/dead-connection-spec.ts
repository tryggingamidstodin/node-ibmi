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
  { skip: !hasCredentials, timeout: 60000 },
  () => {
    let admin: Connection
    let adminJob: string

    before(async () => {
      admin = createTestPool()
      adminJob = await jobName(admin)
    })

    after(async () => {
      await admin?.close()
    })

    async function waitForJobsToEnd(jobs: Iterable<string>, timeoutMs = 15000) {
      const remaining = new Set(jobs)
      const lastStatus = new Map<string, string>()
      const deadline = Date.now() + timeoutMs
      while (remaining.size > 0 && Date.now() < deadline) {
        try {
          const list = [...remaining]
          const placeholders = list.map(() => '?').join(', ')
          const rows = await admin.query<{
            JOB_NAME: string
            JOB_STATUS: string
            FUNCTION: string | null
          }>(
            `select JOB_NAME, JOB_STATUS, FUNCTION from table(qsys2.active_job_info(job_name_filter => 'QZDASOINIT')) where JOB_NAME in (${placeholders})`,
            list,
          )
          const active = new Map(
            rows.map((r) => [
              r.JOB_NAME.trim(),
              `${r.JOB_STATUS.trim()}/${(r.FUNCTION ?? '').trim()}`,
            ]),
          )
          for (const job of list) {
            const status = active.get(job)
            if (status === undefined) {
              remaining.delete(job)
            } else {
              lastStatus.set(job, status)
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
      assert.equal(
        remaining.size,
        0,
        `jobs did not end in time (admin=${adminJob}): ${[...remaining]
          .map((job) => `${job} (${lastStatus.get(job) ?? 'unknown'})`)
          .join(', ')}`,
      )
      // let the client see the socket close after the server job ends
      await new Promise((resolve) => setTimeout(resolve, 200))
    }

    async function endJobs(jobs: Iterable<string>, timeoutMs = 15000) {
      const list = [...jobs]
      for (const job of list) {
        assert.ok(job.includes('QZDASOINIT'), `unexpected job ${job}`)
        assert.notEqual(job, adminJob, 'refusing to end admin job')
      }
      await Promise.all(
        list.map((job) =>
          admin.update(
            `call qsys2.qcmdexc('ENDJOB JOB(${job}) OPTION(*IMMED) LOGLMT(0)')`,
          ),
        ),
      )
      await waitForJobsToEnd(list, timeoutMs)
    }

    async function endJob(job: string, timeoutMs = 15000) {
      await endJobs([job], timeoutMs)
    }

    // Gives the pool an idle connection and kills it on the server.
    // Recycled QZDASOINIT prestart jobs from earlier tests can occasionally
    // linger in END status after ENDJOB, so retry with a fresh pool if needed.
    async function poolWithDeadConnection(): Promise<{
      db: Connection
      deadJob: string
    }> {
      let lastErr: unknown
      for (let attempt = 0; attempt < 3; attempt++) {
        const db = createTestPool()
        try {
          const deadJob = await jobName(db)
          await endJob(deadJob, 5000)
          return { db, deadJob }
        } catch (err) {
          lastErr = err
          await db.close()
        }
      }
      throw lastErr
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
        await endJobs(jobs)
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
