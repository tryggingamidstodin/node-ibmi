import { createConnection, createPoolConnection } from './lib/connection.js'
import { buildConnectionString } from './lib/connectionString.js'
import type {
  ChainedSqlError,
  ErrorContext,
  SqlErrorInfo,
} from './lib/handleError.js'
import {
  createInMemoryConnection,
  createSqliteOdbcConnection,
  type InMemoryConnection,
  type PgmMock,
} from './lib/inMemoryConnection.js'
import { createDefaultLogger, type Logger } from './lib/logger.js'
import { loadOdbcDriver, type OdbcPoolConfig } from './lib/odbcAdapter.js'
import { createOdbcPool } from './lib/pool.js'
import { parseJsonArray } from './lib/streamTransformers.js'
import type {
  Connection,
  ConnectionConfig,
  IbmiOptions,
  PoolConfig,
} from './lib/types.js'

export {
  buildConnectionString,
  createConnection,
  createInMemoryConnection,
  createOdbcPool,
  createPoolConnection,
  createSqliteOdbcConnection,
  parseJsonArray,
}
export type {
  ChainedSqlError,
  ErrorContext,
  InMemoryConnection,
  Logger,
  PgmMock,
  SqlErrorInfo,
}
export * from './lib/types.js'
export type {
  OdbcConnectionConfig,
  OdbcConnectionLike,
  OdbcCursorLike,
  OdbcDriver,
  OdbcPoolConfig,
  OdbcPoolLike,
  OdbcResultLike,
  OdbcStatementLike,
} from './lib/odbcAdapter.js'

export async function connect(
  config: ConnectionConfig = {},
  options: IbmiOptions = {},
): Promise<Connection> {
  const driver = await loadOdbcDriver()
  const connectionString = buildConnectionString(config)
  const odbcConn = await driver.connect(connectionString)
  return createConnection(odbcConn, options.logger ?? createDefaultLogger())
}

export function pool(
  config: PoolConfig = {},
  options: IbmiOptions = {},
): Connection {
  const connectionString = buildConnectionString(config)
  const logger = options.logger ?? createDefaultLogger()
  const poolConfig: OdbcPoolConfig = {
    connectionString,
    ...(config.initialSize !== undefined && { initialSize: config.initialSize }),
    ...(config.incrementSize !== undefined && {
      incrementSize: config.incrementSize,
    }),
    ...(config.maxSize !== undefined && { maxSize: config.maxSize }),
    ...(config.shrink !== undefined && { shrink: config.shrink }),
    ...(config.connectionTimeout !== undefined && {
      connectionTimeout: config.connectionTimeout,
    }),
    ...(config.loginTimeout !== undefined && {
      loginTimeout: config.loginTimeout,
    }),
    ...(config.reuseConnections !== undefined && {
      reuseConnections: config.reuseConnections,
    }),
  }
  return createPoolConnection(async () => {
    const driver = await loadOdbcDriver()
    return createOdbcPool(driver, poolConfig, logger)
  }, logger)
}

export function useInMemoryDb(options: IbmiOptions = {}): InMemoryConnection {
  return createInMemoryConnection(options.logger ?? createDefaultLogger())
}
