import { Readable, Writable } from 'node:stream'
import { Logger } from './logger.js'

export { Readable, Writable }

export interface CLOB {
  type: 'CLOB'
  value: string
}

export interface BLOB {
  type: 'BLOB'
  value: string | Buffer
}

export type Param =
  | string
  | number
  | bigint
  | boolean
  | Date
  | Buffer
  | null
  | undefined
  | CLOB
  | BLOB

export interface QueryOptions {
  /** Trim trailing whitespace from string values (CHAR columns). Defaults to true. */
  trim?: boolean
}

export interface ReadStreamOptions {
  /** Number of rows fetched per cursor call. Defaults to 100. */
  fetchSize?: number
  /** Trim trailing whitespace from string values. Defaults to true. */
  trim?: boolean
}

export interface WriteStreamOptions {
  /** Number of rows buffered per batchUpdate call. Defaults to 100. */
  bufferSize?: number
}

export interface ColumnMetadata {
  name: string
  dataType: number
  columnSize: number
  decimalDigits: number
  nullable: boolean
}

export interface Statement {
  metadata: () => ColumnMetadata[]
  asArray: <T = Record<string, unknown>>() => Promise<T[]>
  asIterable: <T = Record<string, unknown>>() => AsyncIterable<T>
  asStream: (options?: ReadStreamOptions) => Readable
  close: () => Promise<void>
}

export type CommitMode =
  'none' | 'cs' | 'chg' | 'all' | 'rr' | 0 | 1 | 2 | 3 | 4

export interface ConnectionConfig {
  /** Raw ODBC connection string. If provided, other connection fields are ignored. */
  connectionString?: string
  /** ODBC driver name. Defaults to 'IBM i Access ODBC Driver'. */
  driver?: string
  /** IBM i hostname or IP (maps to SYSTEM). Defaults to process.env.AS400_HOST. */
  host?: string
  /** IBM i username (maps to UID). Defaults to process.env.AS400_USERNAME. */
  user?: string
  /** IBM i password (maps to PWD). Defaults to process.env.AS400_PASSWORD. */
  password?: string
  /** Naming convention: 'sql' (0) or 'system' (1). Defaults to 'system'. */
  naming?: 'sql' | 'system'
  /** Default library list (maps to DBQ). */
  libraries?: string | string[]
  /** Commitment control level (maps to CMT). */
  commitMode?: CommitMode
  /** Translate CCSID 65535 binary data as character data (maps to TRANSLATE). */
  translateBinary?: boolean
  /** Override client CCSID (maps to CCSID). */
  ccsid?: number
  /** Enable TLS/SSL (maps to SSL). */
  ssl?: boolean
  /** Additional raw ODBC connection string key/value pairs. */
  extra?: Record<string, string | number | boolean>
}

export interface PoolConfig extends ConnectionConfig {
  initialSize?: number
  incrementSize?: number
  maxSize?: number
  shrink?: boolean
  connectionTimeout?: number
  loginTimeout?: number
  reuseConnections?: boolean
}

export interface Db2OdbcOptions {
  logger?: Logger
}

export interface OdbcErrorDetail {
  state: string
  code: number
  message: string
}

export interface BaseConnection {
  query: <T = Record<string, unknown>>(
    sql: string,
    params?: Param[],
    options?: QueryOptions,
  ) => Promise<T[]>
  update: (sql: string, params?: Param[]) => Promise<number>
  batchUpdate: (sql: string, paramsList: Param[][]) => Promise<number[]>
  insertAndGetId: (sql: string, params?: Param[]) => Promise<number>
  insertList: <T extends { [K in keyof T]: Param }>(
    tableName: string,
    idColumn: string,
    rows: T[],
  ) => Promise<number[]>
  execute: (
    sql: string,
    params?: Param[],
    options?: ReadStreamOptions,
  ) => Promise<Statement>
  createReadStream: (
    sql: string,
    params?: Param[],
    options?: ReadStreamOptions,
  ) => Readable
  createWriteStream: (sql: string, options?: WriteStreamOptions) => Writable
  callProcedure: <T = Record<string, unknown>>(
    schema: string | null,
    procedure: string,
    params?: Param[],
  ) => Promise<T[]>
}

export type TransactionFn<T> = (transaction: BaseConnection) => Promise<T>

export interface Connection extends BaseConnection {
  transaction: <T>(fn: TransactionFn<T>) => Promise<T>
  close: () => Promise<void>
}
