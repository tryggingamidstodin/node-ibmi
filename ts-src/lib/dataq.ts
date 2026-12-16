import { operationalOops } from 'oops-error'
import { OdbcExecutor } from './baseConnection.js'
import { handleError } from './handleError.js'
import { Logger } from './logger.js'
import { OdbcResultLike } from './odbcAdapter.js'
import {
  DataQ,
  DataQOptions,
  DataQPathOptions,
  DataQReadOptions,
  DataQWaitOptions,
  KeyedDataQ,
  KeyedDataQResponse,
} from './types.js'

export interface DataQueueLocation {
  name: string
  library: string
}

const LIB_PATH_RE = /^\/QSYS\.LIB\/([^/]+)\.LIB\/([^/]+)\.DTAQ$/i
const QSYS_PATH_RE = /^\/QSYS\.LIB\/([^/]+)\.DTAQ$/i

export function resolveDataQueueLocation(
  options: DataQOptions | DataQPathOptions,
): DataQueueLocation {
  if ('path' in options) {
    const trimmed = options.path.trim()
    const libMatch = LIB_PATH_RE.exec(trimmed)
    if (libMatch) {
      return {
        library: libMatch[1].toUpperCase(),
        name: libMatch[2].toUpperCase(),
      }
    }
    const qsysMatch = QSYS_PATH_RE.exec(trimmed)
    if (qsysMatch) {
      return {
        library: 'QSYS',
        name: qsysMatch[1].toUpperCase(),
      }
    }
    throw new Error(
      `Invalid data queue path "${options.path}". Expected /QSYS.LIB/<LIBRARY>.LIB/<NAME>.DTAQ`,
    )
  }

  const name = options.name.trim().toUpperCase()
  if (!name) {
    throw new Error('Data queue name must not be empty')
  }
  const library = (options.library ?? '*LIBL').trim().toUpperCase() || '*LIBL'
  return { name, library }
}

interface ReceiveRow {
  MESSAGE_DATA?: unknown
  message_data?: unknown
}

function extractMessageData(row: ReceiveRow): string {
  const value = row.MESSAGE_DATA ?? row.message_data
  if (value === null || value === undefined) {
    return ''
  }
  if (Buffer.isBuffer(value)) {
    return value.toString('utf8')
  }
  return String(value)
}

function createQueryRunner(executor: OdbcExecutor) {
  return async function runQuery<T = Record<string, unknown>>(
    sql: string,
    params: (string | number | null)[],
  ): Promise<T[]> {
    try {
      const result = await executor.withConnection(
        (conn) => conn.query<T>(sql, params) as Promise<OdbcResultLike<T>>,
      )
      return Array.from(result)
    } catch (err) {
      return handleError({ sql, params })(err)
    }
  }
}

export function createDataQ(
  executor: OdbcExecutor,
  logger: Logger,
  options: DataQOptions | DataQPathOptions,
): DataQ {
  const { name, library } = resolveDataQueueLocation(options)
  const runQuery = createQueryRunner(executor)

  async function receive(
    remove: 'YES' | 'NO',
    wait: number,
  ): Promise<string | null> {
    const sql =
      `SELECT MESSAGE_DATA FROM TABLE(QSYS2.RECEIVE_DATA_QUEUE(` +
      `DATA_QUEUE => ?, DATA_QUEUE_LIBRARY => ?, REMOVE_MESSAGE => '${remove}', WAIT_TIME => ?))`
    logger.debug(
      { dataQueue: `${library}/${name}`, remove, wait },
      'Receiving entry via QSYS2.RECEIVE_DATA_QUEUE',
    )
    const rows = await runQuery<ReceiveRow>(sql, [name, library, wait])
    if (rows.length === 0) {
      return null
    }
    return extractMessageData(rows[0])
  }

  return {
    async write(data: string): Promise<void> {
      const sql =
        'CALL QSYS2.SEND_DATA_QUEUE(MESSAGE_DATA => ?, DATA_QUEUE => ?, DATA_QUEUE_LIBRARY => ?)'
      logger.debug(
        { dataQueue: `${library}/${name}`, bytes: data.length },
        'Sending entry via QSYS2.SEND_DATA_QUEUE',
      )
      await runQuery(sql, [data, name, library])
    },

    read(params?: DataQWaitOptions): Promise<string | null> {
      return receive('YES', params?.wait ?? 0)
    },

    peek(params?: DataQWaitOptions): Promise<string | null> {
      return receive('NO', params?.wait ?? 0)
    },
  }
}

export function createKeyedDataQ(
  executor: OdbcExecutor,
  logger: Logger,
  options: DataQOptions | DataQPathOptions,
): KeyedDataQ {
  const { name, library } = resolveDataQueueLocation(options)
  const runQuery = createQueryRunner(executor)

  async function write(key: string, data: string): Promise<void> {
    const sql =
      'CALL QSYS2.SEND_DATA_QUEUE(MESSAGE_DATA => ?, DATA_QUEUE => ?, DATA_QUEUE_LIBRARY => ?, KEY_DATA => ?)'
    logger.debug(
      { dataQueue: `${library}/${name}`, key, bytes: data.length },
      'Sending keyed entry via QSYS2.SEND_DATA_QUEUE',
    )
    await runQuery(sql, [data, name, library, key])
  }

  function read(key: string): Promise<string>
  function read(
    params: DataQReadOptions & { writeKeyLength: number },
  ): Promise<KeyedDataQResponse>
  function read(params: DataQReadOptions): Promise<string>
  async function read(
    params: DataQReadOptions | string,
  ): Promise<string | KeyedDataQResponse> {
    const key = typeof params === 'string' ? params : params.key
    const wait = typeof params === 'string' ? -1 : (params.wait ?? -1)
    const writeKeyLength =
      typeof params === 'string' ? undefined : params.writeKeyLength

    const sql =
      "SELECT MESSAGE_DATA FROM TABLE(QSYS2.RECEIVE_DATA_QUEUE(DATA_QUEUE => ?, DATA_QUEUE_LIBRARY => ?, REMOVE_MESSAGE => 'YES', WAIT_TIME => ?, KEY_DATA => ?, KEY_ORDER => 'EQ'))"
    const queryParams = [name, library, wait, key]

    logger.debug(
      { dataQueue: `${library}/${name}`, key, wait },
      'Receiving keyed entry via QSYS2.RECEIVE_DATA_QUEUE',
    )

    const rows = await runQuery<ReceiveRow>(sql, queryParams)
    if (rows.length === 0) {
      throw operationalOops({
        message: `Data queue ${library}/${name} read timeout, key: ${key}`,
        context: { sql, params: queryParams },
      })
    }

    const raw = extractMessageData(rows[0])
    if (writeKeyLength !== undefined && writeKeyLength > 0) {
      const replyKey = raw.slice(0, writeKeyLength)
      const data = raw.slice(writeKeyLength)
      return {
        data,
        write: (reply: string) => write(replyKey, reply),
      }
    }

    return raw
  }

  return {
    write,
    read,
  }
}
