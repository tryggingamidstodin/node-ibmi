import { operationalOops } from 'oops-error'
import { OdbcExecutor } from './baseConnection.js'
import { handleError } from './handleError.js'
import { Logger } from './logger.js'
import { OdbcResultLike } from './odbcAdapter.js'
import {
  AS400Message,
  MessageFileHandler,
  MessageFileHandlerOptions,
  MessageFileReadOptions,
} from './types.js'

export interface MessageFileLocation {
  name: string
  library: string
}

const LIB_PATH_RE = /^\/QSYS\.LIB\/([^/]+)\.LIB\/([^/]+)\.MSGF$/i
const QSYS_PATH_RE = /^\/QSYS\.LIB\/([^/]+)\.MSGF$/i

export function resolveMessageFileLocation(
  options: MessageFileHandlerOptions,
): MessageFileLocation {
  const trimmed = options.path.trim()
  const libMatch = LIB_PATH_RE.exec(trimmed)
  if (libMatch) {
    const rawLib = libMatch[1].toUpperCase()
    return {
      library: rawLib === '%LIBL%' ? '*LIBL' : rawLib,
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
    `Invalid message file path "${options.path}". Expected /QSYS.LIB/<LIBRARY>.LIB/<NAME>.MSGF or /QSYS.LIB/<NAME>.MSGF`,
  )
}

interface MessageFileRow {
  MESSAGE_TEXT?: unknown
  message_text?: unknown
}

function extractMessageText(row: MessageFileRow): string {
  const value = row.MESSAGE_TEXT ?? row.message_text
  if (value === null || value === undefined) {
    return ''
  }
  if (Buffer.isBuffer(value)) {
    return value.toString('utf8').trimEnd()
  }
  return String(value).trimEnd()
}

export async function openMessageFile(
  executor: OdbcExecutor,
  logger: Logger,
  options: MessageFileHandlerOptions,
): Promise<MessageFileHandler> {
  const { name, library } = resolveMessageFileLocation(options)

  async function runQuery<T = Record<string, unknown>>(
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

  return {
    async read(params: MessageFileReadOptions): Promise<AS400Message> {
      const messageId = params.messageId.trim().toUpperCase()
      if (!messageId) {
        throw new Error('Message ID must not be empty')
      }

      const useLibl = library === '*LIBL'
      const sql = useLibl
        ? `SELECT m.MESSAGE_TEXT FROM QSYS2.MESSAGE_FILE_DATA m INNER JOIN QSYS2.LIBRARY_LIST_INFO l ON m.MESSAGE_FILE_LIBRARY = l.SCHEMA_NAME WHERE m.MESSAGE_FILE = ? AND m.MESSAGE_ID = ? ORDER BY l.ORDINAL_POSITION FETCH FIRST 1 ROW ONLY`
        : `SELECT MESSAGE_TEXT FROM QSYS2.MESSAGE_FILE_DATA WHERE MESSAGE_FILE_LIBRARY = ? AND MESSAGE_FILE = ? AND MESSAGE_ID = ? FETCH FIRST 1 ROW ONLY`
      const queryParams = useLibl
        ? [name, messageId]
        : [library, name, messageId]

      logger.debug(
        { messageFile: `${library}/${name}`, messageId },
        'Reading message via QSYS2.MESSAGE_FILE_DATA',
      )

      const rows = await runQuery<MessageFileRow>(sql, queryParams)
      if (rows.length === 0) {
        throw operationalOops({
          message: `Message ${messageId} not found in message file ${library}/${name}`,
          context: { sql, params: queryParams },
        })
      }

      const text = extractMessageText(rows[0])
      return {
        async getText(): Promise<string> {
          return text
        },
      }
    },
  }
}
