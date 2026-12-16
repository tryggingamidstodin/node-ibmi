import { createBaseConnection, OdbcExecutor } from './baseConnection.js'
import { createDataQ, createKeyedDataQ } from './dataq.js'
import { createIfs } from './ifs.js'
import { Logger } from './logger.js'
import { OdbcConnectionLike, OdbcPoolLike } from './odbcAdapter.js'
import { createProgramRunner } from './pgm.js'
import {
  Connection,
  DataQOptions,
  DataQPathOptions,
  PgmParamType,
  ProgramDefinitionOptions,
  ProgramRunner,
  TransactionFn,
} from './types.js'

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

function createProgramAndIfsMethods(executor: OdbcExecutor, logger: Logger) {
  return {
    defineProgram<
      TParams = Record<string, unknown>,
      TResult = Record<string, unknown>,
    >(options: ProgramDefinitionOptions): ProgramRunner<TParams, TResult> {
      return createProgramRunner<TParams, TResult>(executor, logger, options)
    },
    pgm<TParams = Record<string, unknown>, TResult = Record<string, unknown>>(
      programName: string,
      paramsSchema: PgmParamType[],
      libraryName?: string,
    ): ProgramRunner<TParams, TResult> {
      return createProgramRunner<TParams, TResult>(executor, logger, {
        programName,
        paramsSchema,
        libraryName,
      })
    },
    createDataQ(options: DataQOptions | DataQPathOptions) {
      return createDataQ(executor, logger, options)
    },
    createKeyedDataQ(options: DataQOptions | DataQPathOptions) {
      return createKeyedDataQ(executor, logger, options)
    },
    ifs() {
      return createIfs(executor, logger)
    },
  }
}

export function createConnection(
  odbcConnection: OdbcConnectionLike,
  logger: Logger,
): Connection {
  const executor = createDirectExecutor(odbcConnection)
  const base = createBaseConnection(executor, logger)
  return {
    ...base,
    ...createProgramAndIfsMethods(executor, logger),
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
  const executor = createPoolExecutor(odbcPool)
  const base = createBaseConnection(executor, logger)
  return {
    ...base,
    ...createProgramAndIfsMethods(executor, logger),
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
