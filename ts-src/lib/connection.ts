import {
  BaseConnectionOptions,
  createBaseConnection,
  OdbcExecutor,
} from './baseConnection.js'
import { createDataQ, createKeyedDataQ } from './dataq.js'
import { createIfs } from './ifs.js'
import { Logger } from './logger.js'
import { createMetadataMethods } from './metadata.js'
import { openMessageFile } from './msgf.js'
import { openMessageQ } from './msgq.js'
import { OdbcConnectionLike, OdbcPoolLike } from './odbcAdapter.js'
import { createProgramRunner } from './pgm.js'
import {
  Connection,
  DataQOptions,
  DataQPathOptions,
  MessageFileHandlerOptions,
  MessageQOptions,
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
  options?: BaseConnectionOptions,
): Promise<T> {
  const txBase = createBaseConnection(
    createDirectExecutor(conn),
    logger,
    options,
  )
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
    openMessageFile(params: MessageFileHandlerOptions) {
      return openMessageFile(executor, logger, params)
    },
    openMessageQ(params: MessageQOptions) {
      return openMessageQ(executor, logger, params)
    },
    ifs() {
      return createIfs(executor, logger)
    },
  }
}

export function createConnection(
  odbcConnection: OdbcConnectionLike,
  logger: Logger,
  options?: BaseConnectionOptions,
): Connection {
  const executor = createDirectExecutor(odbcConnection)
  const base = createBaseConnection(executor, logger, options)
  return {
    ...base,
    ...createMetadataMethods(executor, logger),
    ...createProgramAndIfsMethods(executor, logger),
    transaction<T>(fn: TransactionFn<T>): Promise<T> {
      return runTransaction(odbcConnection, logger, fn, options)
    },
    close() {
      return odbcConnection.close()
    },
  }
}

function createLazyPool(factory: () => Promise<OdbcPoolLike>): OdbcPoolLike {
  let poolPromise: Promise<OdbcPoolLike> | undefined
  let closePromise: Promise<void> | undefined
  let closed = false

  const getPool = (): Promise<OdbcPoolLike> => {
    if (closed) {
      return Promise.reject(new Error('Pool has been closed'))
    }
    if (!poolPromise) {
      const created = factory().then(
        async (p) => {
          if (closed) {
            await p.close()
            throw new Error('Pool has been closed')
          }
          return p
        },
        (err) => {
          if (poolPromise === created) {
            poolPromise = undefined
          }
          throw err
        },
      )
      poolPromise = created
    }
    return poolPromise
  }

  return {
    async connect() {
      const p = await getPool()
      return p.connect()
    },
    async query(sql, params) {
      const p = await getPool()
      return p.query(sql, params)
    },
    close() {
      if (closePromise) {
        return closePromise
      }
      closed = true
      const pending = poolPromise
      poolPromise = undefined
      closePromise = (async () => {
        if (!pending) {
          return
        }
        try {
          const p = await pending
          await p.close()
        } catch {
          // Initialization failed or closed during init; nothing left to close.
        }
      })()
      return closePromise
    },
  }
}

export function createPoolConnection(
  odbcPool: OdbcPoolLike | (() => Promise<OdbcPoolLike>),
  logger: Logger,
): Connection {
  const resolvedPool =
    typeof odbcPool === 'function' ? createLazyPool(odbcPool) : odbcPool
  const executor = createPoolExecutor(resolvedPool)
  const base = createBaseConnection(executor, logger)
  return {
    ...base,
    ...createMetadataMethods(executor, logger),
    ...createProgramAndIfsMethods(executor, logger),
    async transaction<T>(fn: TransactionFn<T>): Promise<T> {
      const conn = await resolvedPool.connect()
      try {
        return await runTransaction(conn, logger, fn)
      } finally {
        await conn.close()
      }
    },
    close() {
      return resolvedPool.close()
    },
  }
}
