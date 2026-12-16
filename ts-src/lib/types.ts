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

export interface StatementStreamOptions {
  /** Number of rows fetched/buffered per chunk. Alias for fetchSize. Defaults to 100. */
  bufferSize?: number
  /** Number of rows fetched per cursor call. Defaults to 100. */
  fetchSize?: number
  /** Trim trailing whitespace from string values. Defaults to true. */
  trim?: boolean
}

export interface ColumnMetadata {
  name: string
  dataType: number
  columnSize: number
  decimalDigits: number
  nullable: boolean
}

export interface Metadata {
  name: string
  typeName: string
  precision: number
  scale: number
  remarks?: string
}

export interface GetTablesParams {
  catalog?: string
  schema?: string
  table?: string
}

export interface TableMetadata {
  schema: string
  table: string
  remarks: string
}

export interface GetColumnsParams {
  catalog?: string
  schema?: string
  table?: string
  columns?: string
}

export interface GetPrimaryKeysParams {
  catalog?: string
  schema?: string
  table?: string
}

export interface PrimaryKeyMetadata {
  name: string
}

export type Close = () => Promise<void>

export interface Statement {
  isQuery: () => boolean
  metadata: () => Promise<Metadata[]>
  asArray: () => Promise<unknown[][]>
  asIterable: () => AsyncIterable<unknown[]>
  asStream: (options?: StatementStreamOptions) => Readable
  asObjectStream: (options?: StatementStreamOptions) => Promise<Readable>
  updated: () => Promise<number>
  close: Close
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

export interface IbmiOptions {
  logger?: Logger
}

export type JT400Options = IbmiOptions

export interface OdbcErrorDetail {
  state: string
  code: number
  message: string
}

export type Execute = (
  sql: string,
  params?: Param[],
  options?: StatementStreamOptions,
) => Promise<Statement>

export type Query = <T = Record<string, unknown>>(
  sql: string,
  params?: Param[],
  options?: QueryOptions,
) => Promise<T[]>

export type Update = (sql: string, params?: Param[]) => Promise<number>

export type CreateReadStream = (
  sql: string,
  params?: Param[],
  options?: ReadStreamOptions,
) => Readable

export type InsertAndGetId = (sql: string, params?: Param[]) => Promise<number>

export type CreateWriteStream = (
  sql: string,
  options?: WriteStreamOptions,
) => Writable

export type BatchUpdate = (
  sql: string,
  paramsList: Param[][],
) => Promise<number[]>

export type InsertList = <T extends { [K in keyof T]: Param }>(
  tableName: string,
  idColumn: string,
  rows: T[],
) => Promise<number[]>

export interface BaseConnection {
  query: Query
  update: Update
  batchUpdate: BatchUpdate
  insertAndGetId: InsertAndGetId
  insertList: InsertList
  execute: Execute
  createReadStream: CreateReadStream
  createWriteStream: CreateWriteStream
  callProcedure: <T = Record<string, unknown>>(
    schema: string | null,
    procedure: string,
    params?: Param[],
  ) => Promise<T[]>
  isInMemory: () => boolean
}

export interface PgmParamType1 {
  name: string
  size: number
  type?: string
  decimals?: number
}

export interface PgmParamType2 {
  name: string
  precision: number
  typeName?: string
  scale?: number
}

export interface PgmParamStructType {
  [key: string]: PgmParamType[]
}

export type PgmParamType = PgmParamType1 | PgmParamType2 | PgmParamStructType

export interface ProgramDefinitionOptions {
  programName: string
  paramsSchema: PgmParamType[]
  libraryName?: string
  ccsid?: number
  /** XMLSERVICE library name. Defaults to 'QXMLSERV'. */
  xmlserviceLibrary?: string
  /** XMLSERVICE stored procedure name. Defaults to 'IPLUGR512K'. */
  xmlserviceProcedure?: string
}

export type ProgramRunner<
  TParams = Record<string, unknown>,
  TResult = Record<string, unknown>,
> = (params: TParams, timeout?: number) => Promise<TResult>

export interface IfsFileMetadata {
  exists: boolean
  length: number
}

export interface IfsWriteStreamOptions {
  append?: boolean
  ccsid?: number
}

export interface Ifs {
  createReadStream: (fileName: string | Promise<string>) => Readable
  createWriteStream: (
    fileName: string | Promise<string>,
    options?: IfsWriteStreamOptions,
  ) => Writable
  listFiles: (folderName: string) => Promise<string[]>
  moveFile: (fileName: string, newFileName: string) => Promise<boolean>
  deleteFile: (fileName: string) => Promise<boolean>
  fileMetadata: (fileName: string) => Promise<IfsFileMetadata>
}

export interface DataQOptions {
  name: string
  library?: string
}

export interface DataQPathOptions {
  /** Data queue location, e.g. /QSYS.LIB/YOURLIBRARY.LIB/YOURDTAQ.DTAQ */
  path: string
}

export interface DataQWaitOptions {
  /**
   * Seconds to wait for an entry. Defaults to 0, which does not wait. -1 waits
   * until there is one, holding an ODBC connection the whole time.
   */
  wait?: number
}

/** A plain (sequential, non-keyed) data queue. */
export interface DataQ {
  write: (data: string) => Promise<void>
  /**
   * Removes the next entry from the queue and returns it. Resolves with null
   * when there is no entry within the wait. Does not wait by default.
   */
  read: (params?: DataQWaitOptions) => Promise<string | null>
  /**
   * Returns the next entry without removing it from the queue. Resolves with
   * null when there is no entry within the wait. Does not wait by default.
   */
  peek: (params?: DataQWaitOptions) => Promise<string | null>
}

export interface DataQReadOptions {
  key: string
  /**
   * Seconds to wait for an entry. Defaults to -1 (wait indefinitely).
   */
  wait?: number
  writeKeyLength?: number
}

export interface KeyedDataQResponse {
  data: string
  write: (data: string) => Promise<void>
}

/** A keyed data queue. */
export interface KeyedDataQ {
  write: (key: string, data: string) => Promise<void>
  read(key: string): Promise<string>
  read(
    params: DataQReadOptions & { writeKeyLength: number },
  ): Promise<KeyedDataQResponse>
  read(params: DataQReadOptions): Promise<string>
  read(params: DataQReadOptions | string): Promise<string | KeyedDataQResponse>
}

export interface MessageFileHandlerOptions {
  /** Message File Location, e.g. /QSYS.LIB/YOURLIBRARY.LIB/YOURMSGFILE.MSGF */
  path: string
}

export interface MessageFileReadOptions {
  /** Message ID, e.g. CPF2105 */
  messageId: string
}

export interface AS400Message {
  getText: () => Promise<string>
}

export interface MessageFileHandler {
  read: (params: MessageFileReadOptions) => Promise<AS400Message>
}

export interface JustNameMessageQ {
  name: string
  library?: string
}

export interface JustPathMessageQ {
  /** Message queue location, e.g. /QSYS.LIB/YOURLIBRARY.LIB/YOURMSGQ.MSGQ */
  path: string
}

export type MessageQOptions = JustNameMessageQ | JustPathMessageQ

export interface MessageQReadOptions {
  /**
   * Seconds to wait for a message. Defaults to 0, which does not wait.
   * -1 waits until a message arrives.
   */
  wait?: number
}

export interface MessageQ {
  sendInformational: (messageText: string) => Promise<void>
  read: (params?: MessageQReadOptions) => Promise<string | null>
}

export type TransactionFn<T = unknown> = (
  transaction: BaseConnection,
) => Promise<T>
export type TransactionFun<T = unknown> = TransactionFn<T>

export interface Connection extends BaseConnection {
  getTablesAsStream: (params?: GetTablesParams) => Readable
  getColumns: (params?: GetColumnsParams) => Promise<Metadata[]>
  getPrimaryKeys: (
    params?: GetPrimaryKeysParams,
  ) => Promise<PrimaryKeyMetadata[]>
  transaction: <T>(fn: TransactionFn<T>) => Promise<T>
  defineProgram: <
    TParams = Record<string, unknown>,
    TResult = Record<string, unknown>,
  >(
    options: ProgramDefinitionOptions,
  ) => ProgramRunner<TParams, TResult>
  pgm: <TParams = Record<string, unknown>, TResult = Record<string, unknown>>(
    programName: string,
    paramsSchema: PgmParamType[],
    libraryName?: string,
  ) => ProgramRunner<TParams, TResult>
  createDataQ: (options: DataQOptions | DataQPathOptions) => DataQ
  createKeyedDataQ: (options: DataQOptions | DataQPathOptions) => KeyedDataQ
  openMessageFile: (
    params: MessageFileHandlerOptions,
  ) => Promise<MessageFileHandler>
  openMessageQ: (params: MessageQOptions) => Promise<MessageQ>
  ifs: () => Ifs
  close: Close
}
