import { Logger } from './logger.js'
import {
  OdbcConnectionConfig,
  OdbcConnectionLike,
  OdbcDriver,
  OdbcPoolConfig,
  OdbcPoolLike,
  OdbcResultLike,
} from './odbcAdapter.js'
import { OdbcParam } from './params.js'

const VALIDATION_SQL = 'SELECT QSYS2.JOB_NAME AS JOB FROM SYSIBM.SYSDUMMY1'

interface Waiter {
  resolve: (conn: OdbcConnectionLike) => void
  reject: (err: unknown) => void
}

export function isConnectionError(err: unknown): boolean {
  if (!err || typeof err !== 'object') {
    return false
  }
  if (
    'odbcErrors' in err &&
    Array.isArray((err as { odbcErrors?: unknown }).odbcErrors)
  ) {
    for (const detail of (err as { odbcErrors: Array<{ state?: unknown }> })
      .odbcErrors) {
      if (typeof detail?.state === 'string' && detail.state.startsWith('08')) {
        return true
      }
    }
  }
  if (err instanceof Error) {
    const msg = err.message.toLowerCase()
    if (
      msg.includes('communication link failure') ||
      msg.includes('connection has already been closed') ||
      msg.includes('connection does not exist')
    ) {
      return true
    }
  }
  return false
}

export async function createOdbcPool(
  driver: OdbcDriver,
  config: OdbcPoolConfig,
  logger: Logger,
): Promise<OdbcPoolLike> {
  const maxSize = config.maxSize ?? Number.MAX_SAFE_INTEGER
  const initialSize = Math.min(config.initialSize ?? 1, maxSize)
  const reuseConnections = config.reuseConnections ?? true
  let connectConfig: string | OdbcConnectionConfig = config.connectionString
  if (
    config.connectionTimeout !== undefined ||
    config.loginTimeout !== undefined
  ) {
    connectConfig = {
      connectionString: config.connectionString,
      ...(config.connectionTimeout !== undefined && {
        connectionTimeout: config.connectionTimeout,
      }),
      ...(config.loginTimeout !== undefined && {
        loginTimeout: config.loginTimeout,
      }),
    }
  }

  const idle: OdbcConnectionLike[] = []
  const waiters: Waiter[] = []
  const pendingCloses = new Set<Promise<void>>()
  const jobNames = new WeakMap<OdbcConnectionLike, string>()
  let totalCount = 0
  let closed = false

  const closeRawQuietly = (raw: OdbcConnectionLike): Promise<void> => {
    const p = raw
      .close()
      .catch((err) => {
        logger.debug(
          { err },
          'Ignoring error while closing discarded ODBC connection',
        )
      })
      .finally(() => {
        pendingCloses.delete(p)
      })
    pendingCloses.add(p)
    return p
  }

  const openRawConnection = async (): Promise<OdbcConnectionLike> => {
    return driver.connect(connectConfig)
  }

  const isAlive = async (raw: OdbcConnectionLike): Promise<boolean> => {
    try {
      const rows = (await raw.query<{ JOB?: unknown }>(
        VALIDATION_SQL,
      )) as OdbcResultLike<{ JOB?: unknown }>
      const job = rows[0]?.JOB
      if (typeof job === 'string' && job.trim()) {
        jobNames.set(raw, job.trim())
      }
      return true
    } catch (err) {
      logger.debug({ err }, 'Discarding dead pooled ODBC connection')
      return false
    }
  }

  const serveNextWaiter = (): void => {
    if (closed || waiters.length === 0 || totalCount >= maxSize) {
      return
    }
    const waiter = waiters.shift()!
    totalCount++
    void openRawConnection().then(
      (raw) => {
        if (closed) {
          totalCount--
          void closeRawQuietly(raw)
          waiter.reject(new Error('Pool has been closed'))
          return
        }
        waiter.resolve(wrapConnection(raw))
      },
      (err) => {
        totalCount--
        waiter.reject(err)
        serveNextWaiter()
      },
    )
  }

  const discard = (raw: OdbcConnectionLike): void => {
    totalCount = Math.max(0, totalCount - 1)
    void closeRawQuietly(raw)
    serveNextWaiter()
  }

  const release = (raw: OdbcConnectionLike, broken: boolean): void => {
    if (closed || broken || !reuseConnections) {
      discard(raw)
      return
    }
    const waiter = waiters.shift()
    if (waiter) {
      waiter.resolve(wrapConnection(raw))
      return
    }
    idle.push(raw)
  }

  const wrapConnection = (raw: OdbcConnectionLike): OdbcConnectionLike => {
    let released = false
    let broken = false

    const track = async <T>(op: () => Promise<T>): Promise<T> => {
      try {
        return await op()
      } catch (err) {
        if (isConnectionError(err)) {
          broken = true
        }
        throw err
      }
    }

    const wrapped: OdbcConnectionLike = {
      query(sql, params, options) {
        return track(() => raw.query(sql, params, options))
      },
      ...(raw.createStatement && {
        createStatement: () => track(() => raw.createStatement!()),
      }),
      callProcedure(catalog, schema, name, params) {
        return track(() => raw.callProcedure(catalog, schema, name, params))
      },
      ...(raw.cancel && {
        cancel: () => {
          if (released) {
            return Promise.resolve()
          }
          return raw.cancel!()
        },
      }),
      getJobName() {
        return released ? undefined : jobNames.get(raw)
      },
      beginTransaction() {
        return track(() => raw.beginTransaction())
      },
      commit() {
        return track(() => raw.commit())
      },
      rollback() {
        return track(() => raw.rollback())
      },
      async close() {
        if (released) {
          return
        }
        released = true
        release(raw, broken)
      },
    }

    return wrapped
  }

  // Open initial connections so invalid config/credentials fail immediately
  try {
    for (let i = 0; i < initialSize; i++) {
      totalCount++
      try {
        const raw = await openRawConnection()
        idle.push(raw)
      } catch (err) {
        totalCount--
        throw err
      }
    }
  } catch (err) {
    const opened = idle.splice(0)
    totalCount = Math.max(0, totalCount - opened.length)
    await Promise.allSettled(opened.map((c) => closeRawQuietly(c)))
    throw err
  }

  const pool: OdbcPoolLike = {
    async connect(): Promise<OdbcConnectionLike> {
      if (closed) {
        throw new Error('Pool has been closed')
      }

      while (idle.length > 0) {
        const raw = idle.pop()!
        if (await isAlive(raw)) {
          if (closed) {
            discard(raw)
            throw new Error('Pool has been closed')
          }
          return wrapConnection(raw)
        }
        discard(raw)
      }

      if (closed) {
        throw new Error('Pool has been closed')
      }

      if (totalCount < maxSize) {
        totalCount++
        try {
          const raw = await openRawConnection()
          if (closed) {
            discard(raw)
            throw new Error('Pool has been closed')
          }
          return wrapConnection(raw)
        } catch (err) {
          totalCount--
          serveNextWaiter()
          throw err
        }
      }

      return new Promise<OdbcConnectionLike>((resolve, reject) => {
        waiters.push({ resolve, reject })
      })
    },

    async query<T = Record<string, unknown>>(
      sql: string,
      params?: OdbcParam[],
    ): Promise<OdbcResultLike<T>> {
      const conn = await pool.connect()
      try {
        return (await conn.query<T>(sql, params)) as OdbcResultLike<T>
      } finally {
        await conn.close()
      }
    },

    async close(): Promise<void> {
      if (closed) {
        return
      }
      closed = true

      while (waiters.length > 0) {
        const waiter = waiters.shift()!
        waiter.reject(new Error('Pool has been closed'))
      }

      const toClose = idle.splice(0)
      totalCount = Math.max(0, totalCount - toClose.length)
      await Promise.allSettled([
        ...toClose.map((c) => closeRawQuietly(c)),
        ...pendingCloses,
      ])
    },
  }

  return pool
}
