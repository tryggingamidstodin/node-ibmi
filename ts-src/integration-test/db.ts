import {
  connect,
  Connection,
  ConnectionConfig,
  pool,
  PoolConfig,
} from '../index.js'

export const hasCredentials = Boolean(
  process.env.AS400_HOST &&
  process.env.AS400_USERNAME &&
  process.env.AS400_PASSWORD,
)

export function createTestPool(
  overrides: PoolConfig = {},
): Promise<Connection> {
  return pool({
    host: process.env.AS400_HOST,
    user: process.env.AS400_USERNAME,
    password: process.env.AS400_PASSWORD,
    ...overrides,
  })
}

export function createTestConnection(
  overrides: ConnectionConfig = {},
): Promise<Connection> {
  return connect({
    host: process.env.AS400_HOST,
    user: process.env.AS400_USERNAME,
    password: process.env.AS400_PASSWORD,
    ...overrides,
  })
}
