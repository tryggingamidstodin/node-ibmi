import { createBaseConnection, OdbcExecutor } from './baseConnection.js'
import { Logger } from './logger.js'
import { OdbcConnectionLike, OdbcPoolLike } from './odbcAdapter.js'
import { Connection, TransactionFn } from './types.js'

function createDirectExecutor(conn: OdbcConnectionLike): OdbcExecutor {
  return {
    withConnection: (fn) => fn(conn),
    acquireConnection: async () => ({
      conn,
      release: async () => {},
    }),
  }
}

function createPoolExecutor(pool: OdbcPoolLike): OdbcExecutor {
  return {
    withConnection: async (fn) => {
      const conn = await pool.connect()
      try {
        return await fn(conn)
      } finally {
        await conn.close()
      }
    },
    acquireConnection: async () => {
      const conn = await pool.connect()
      return {
        conn,
        release: () => conn.close(),
      }
    },
  }
}

async function runTransaction<T>(
  conn: OdbcConnectionLike,
  logger: Logger,
  fn: TransactionFn<T>,
): Promise<T> {
  const txBase = createBaseConnection(createDirectExecutor(conn), logger)
  await conn.beginTransaction()
  try {
    const result = await fn(txBase)
    await conn.commit()
    return result
  } catch (err) {
    try {
      await conn.rollback()
    } catch (rollbackErr) {
      logger.error({ err: rollbackErr }, 'Failed to rollback transaction')
    }
    throw err
  }
}

export function createConnection(
  odbcConnection: OdbcConnectionLike,
  logger: Logger,
): Connection {
  const base = createBaseConnection(
    createDirectExecutor(odbcConnection),
    logger,
  )
  return {
    ...base,
    transaction<T>(fn: TransactionFn<T>): Promise<T> {
      return runTransaction(odbcConnection, logger, fn)
    },
    close() {
      return odbcConnection.close()
    },
  }
}

export function createPoolConnection(
  odbcPool: OdbcPoolLike,
  logger: Logger,
): Connection {
  const base = createBaseConnection(createPoolExecutor(odbcPool), logger)
  return {
    ...base,
    async transaction<T>(fn: TransactionFn<T>): Promise<T> {
      const conn = await odbcPool.connect()
      try {
        return await runTransaction(conn, logger, fn)
      } finally {
        await conn.close()
      }
    },
    close() {
      return odbcPool.close()
    },
  }
}
