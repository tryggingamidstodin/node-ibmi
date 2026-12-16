import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import {
  buildConnectionString,
  connect,
  createConnection,
  createInMemoryConnection,
  createOdbcPool,
  createPoolConnection,
  createSqliteOdbcConnection,
  parseJsonArray,
  pool,
  Readable,
  useInMemoryDb,
  Writable,
  type AS400Message,
  type BaseConnection,
  type BatchUpdate,
  type BLOB,
  type ChainedSqlError,
  type CLOB,
  type Close,
  type ColumnMetadata,
  type CommitMode,
  type Connection,
  type ConnectionConfig,
  type CreateReadStream,
  type CreateWriteStream,
  type DataQ,
  type DataQOptions,
  type DataQPathOptions,
  type DataQReadOptions,
  type DataQWaitOptions,
  type ErrorContext,
  type Execute,
  type GetColumnsParams,
  type GetPrimaryKeysParams,
  type GetTablesParams,
  type IbmiOptions,
  type Ifs,
  type IfsFileMetadata,
  type IfsWriteStreamOptions,
  type InMemoryConnection,
  type InsertAndGetId,
  type InsertList,
  type JT400Options,
  type JustNameMessageQ,
  type JustPathMessageQ,
  type KeyedDataQ,
  type KeyedDataQResponse,
  type Logger,
  type MessageFileHandler,
  type MessageFileHandlerOptions,
  type MessageFileReadOptions,
  type MessageQ,
  type MessageQOptions,
  type MessageQReadOptions,
  type Metadata,
  type OdbcConnectionConfig,
  type OdbcConnectionLike,
  type OdbcCursorLike,
  type OdbcDriver,
  type OdbcErrorDetail,
  type OdbcPoolConfig,
  type OdbcPoolLike,
  type OdbcResultLike,
  type OdbcStatementLike,
  type Param,
  type PgmMock,
  type PgmParamStructType,
  type PgmParamType,
  type PgmParamType1,
  type PgmParamType2,
  type PoolConfig,
  type PrimaryKeyMetadata,
  type ProgramDefinitionOptions,
  type ProgramRunner,
  type Query,
  type QueryOptions,
  type ReadStreamOptions,
  type SqlErrorInfo,
  type Statement,
  type StatementStreamOptions,
  type TableMetadata,
  type TransactionFn,
  type TransactionFun,
  type Update,
  type WriteStreamOptions,
} from '../index.js'

export type PublicTypes = [
  AS400Message,
  BaseConnection,
  BatchUpdate,
  BLOB,
  ChainedSqlError,
  CLOB,
  Close,
  ColumnMetadata,
  CommitMode,
  Connection,
  ConnectionConfig,
  CreateReadStream,
  CreateWriteStream,
  DataQ,
  DataQOptions,
  DataQPathOptions,
  DataQReadOptions,
  DataQWaitOptions,
  ErrorContext,
  Execute,
  GetColumnsParams,
  GetPrimaryKeysParams,
  GetTablesParams,
  IbmiOptions,
  Ifs,
  IfsFileMetadata,
  IfsWriteStreamOptions,
  InMemoryConnection,
  InsertAndGetId,
  InsertList,
  JT400Options,
  JustNameMessageQ,
  JustPathMessageQ,
  KeyedDataQ,
  KeyedDataQResponse,
  Logger,
  MessageFileHandler,
  MessageFileHandlerOptions,
  MessageFileReadOptions,
  MessageQ,
  MessageQOptions,
  MessageQReadOptions,
  Metadata,
  OdbcConnectionConfig,
  OdbcConnectionLike,
  OdbcCursorLike,
  OdbcDriver,
  OdbcErrorDetail,
  OdbcPoolConfig,
  OdbcPoolLike,
  OdbcResultLike,
  OdbcStatementLike,
  Param,
  PgmMock,
  PgmParamStructType,
  PgmParamType,
  PgmParamType1,
  PgmParamType2,
  PoolConfig,
  PrimaryKeyMetadata,
  ProgramDefinitionOptions,
  ProgramRunner,
  Query,
  QueryOptions,
  ReadStreamOptions,
  SqlErrorInfo,
  Statement,
  StatementStreamOptions,
  TableMetadata,
  TransactionFn<void>,
  TransactionFun,
  Update,
  WriteStreamOptions,
]

describe('public exports', () => {
  it('exports runtime functions and stream constructors', () => {
    assert.equal(typeof connect, 'function')
    assert.equal(typeof pool, 'function')
    assert.equal(typeof useInMemoryDb, 'function')
    assert.equal(typeof parseJsonArray, 'function')
    assert.equal(typeof Readable, 'function')
    assert.equal(typeof Writable, 'function')
    assert.equal(typeof buildConnectionString, 'function')
    assert.equal(typeof createConnection, 'function')
    assert.equal(typeof createInMemoryConnection, 'function')
    assert.equal(typeof createOdbcPool, 'function')
    assert.equal(typeof createPoolConnection, 'function')
    assert.equal(typeof createSqliteOdbcConnection, 'function')
  })

  it('exports compatible JT400 type aliases', async () => {
    const jtOpts: JT400Options = {}
    const ibmiOpts: IbmiOptions = jtOpts
    const db: InMemoryConnection = useInMemoryDb(ibmiOpts)

    const query: Query = db.query
    const update: Update = db.update
    const batchUpdate: BatchUpdate = db.batchUpdate
    const insertAndGetId: InsertAndGetId = db.insertAndGetId
    const insertList: InsertList = db.insertList
    const execute: Execute = db.execute
    const createReadStream: CreateReadStream = db.createReadStream
    const createWriteStream: CreateWriteStream = db.createWriteStream
    const close: Close = db.close

    const txFun: TransactionFun = async (tx) => {
      assert.equal(tx.isInMemory(), true)
      return 1
    }
    const txFn: TransactionFn = txFun
    const txResult = await db.transaction(txFn)
    assert.equal(txResult, 1)

    assert.equal(typeof query, 'function')
    assert.equal(typeof update, 'function')
    assert.equal(typeof batchUpdate, 'function')
    assert.equal(typeof insertAndGetId, 'function')
    assert.equal(typeof insertList, 'function')
    assert.equal(typeof execute, 'function')
    assert.equal(typeof createReadStream, 'function')
    assert.equal(typeof createWriteStream, 'function')
    assert.equal(typeof close, 'function')

    await close()
  })
})
