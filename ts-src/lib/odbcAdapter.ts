import { OdbcParam } from './params.js'

export interface OdbcColumnMeta {
  name: string
  dataType: number
  dataTypeName?: string
  columnSize: number
  decimalDigits: number
  nullable: boolean
}

export interface OdbcResultLike<T = Record<string, unknown>> extends Array<T> {
  count?: number
  columns?: OdbcColumnMeta[]
  statement?: string
  parameters?: unknown[]
  return?: unknown
}

export interface OdbcCursorLike<T = Record<string, unknown>> {
  fetch: () => Promise<OdbcResultLike<T>>
  close: () => Promise<void>
  noData?: boolean
  columns?: OdbcColumnMeta[]
}

export interface OdbcStatementLike {
  prepare: (sql: string) => Promise<void>
  bind: (params: OdbcParam[]) => Promise<void>
  execute: () => Promise<OdbcResultLike>
  close: () => Promise<void>
}

export interface OdbcConnectionLike {
  query: <T = Record<string, unknown>>(
    sql: string,
    params?: OdbcParam[],
    options?: {
      cursor?: boolean
      fetchSize?: number
      initialBufferSize?: number
      timeout?: number
    },
  ) => Promise<OdbcResultLike<T> | OdbcCursorLike<T>>
  createStatement?: () => Promise<OdbcStatementLike>
  callProcedure: <T = Record<string, unknown>>(
    catalog: string | null,
    schema: string | null,
    name: string,
    params?: OdbcParam[],
  ) => Promise<OdbcResultLike<T>>
  cancel?: () => Promise<void>
  getJobName?: () => string | undefined
  beginTransaction: () => Promise<void>
  commit: () => Promise<void>
  rollback: () => Promise<void>
  close: () => Promise<void>
}

export interface OdbcPoolConfig {
  connectionString: string
  initialSize?: number
  incrementSize?: number
  maxSize?: number
  shrink?: boolean
  connectionTimeout?: number
  loginTimeout?: number
  reuseConnections?: boolean
}

export interface OdbcPoolLike {
  connect: () => Promise<OdbcConnectionLike>
  query: <T = Record<string, unknown>>(
    sql: string,
    params?: OdbcParam[],
  ) => Promise<OdbcResultLike<T>>
  close: () => Promise<void>
}

export interface OdbcConnectionConfig {
  connectionString: string
  connectionTimeout?: number
  loginTimeout?: number
}

export interface OdbcDriver {
  connect: (
    config: string | OdbcConnectionConfig,
  ) => Promise<OdbcConnectionLike>
  pool: (config: string | OdbcPoolConfig) => Promise<OdbcPoolLike>
}

let cachedDriver: OdbcDriver | null = null

export async function loadOdbcDriver(): Promise<OdbcDriver> {
  if (cachedDriver) {
    return cachedDriver
  }
  const mod = (await import('odbc')) as unknown as {
    default?: OdbcDriver
  } & OdbcDriver
  cachedDriver = mod.default ?? mod
  return cachedDriver
}
