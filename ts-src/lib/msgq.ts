import { programmerOops } from 'oops-error'
import { OdbcExecutor } from './baseConnection.js'
import { handleError } from './handleError.js'
import { Logger } from './logger.js'
import { OdbcResultLike } from './odbcAdapter.js'
import { parseXml, XmlNode } from './pgm.js'
import { MessageQ, MessageQOptions, MessageQReadOptions } from './types.js'

export interface MessageQLocation {
  name: string
  library: string
}

const LIB_PATH_RE = /^\/QSYS\.LIB\/([^/]+)\.LIB\/([^/]+)\.MSGQ$/i
const QSYS_PATH_RE = /^\/QSYS\.LIB\/([^/]+)\.MSGQ$/i
const DEFAULT_POLL_INTERVAL_MS = 100

export function resolveMessageQLocation(
  options: MessageQOptions,
): MessageQLocation {
  if ('path' in options) {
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
      `Invalid message queue path "${options.path}". Expected /QSYS.LIB/<LIBRARY>.LIB/<NAME>.MSGQ or /QSYS.LIB/<NAME>.MSGQ`,
    )
  }

  const name = options.name.trim().toUpperCase()
  if (!name) {
    throw new Error('Message queue name must not be empty')
  }
  const library = (options.library ?? '*LIBL').trim().toUpperCase() || '*LIBL'
  return { name, library }
}

function escapeClString(value: string): string {
  return value.replace(/'/g, "''")
}

interface MessageQueueRow {
  MESSAGE_KEY_HEX?: unknown
  message_key_hex?: unknown
  MESSAGE_KEY?: unknown
  message_key?: unknown
  MESSAGE_TEXT?: unknown
  message_text?: unknown
}

function extractMessageText(row: MessageQueueRow): string {
  const value = row.MESSAGE_TEXT ?? row.message_text
  if (value === null || value === undefined) {
    return ''
  }
  if (Buffer.isBuffer(value)) {
    return value.toString('utf8')
  }
  return String(value)
}

function extractMessageKeyHex(row: MessageQueueRow): string | null {
  const hexValue = row.MESSAGE_KEY_HEX ?? row.message_key_hex
  if (hexValue !== null && hexValue !== undefined) {
    const str = String(hexValue).trim().toUpperCase()
    if (str) {
      return str
    }
  }
  const rawKey = row.MESSAGE_KEY ?? row.message_key
  if (Buffer.isBuffer(rawKey)) {
    return rawKey.toString('hex').toUpperCase()
  }
  if (rawKey instanceof Uint8Array) {
    return Buffer.from(rawKey).toString('hex').toUpperCase()
  }
  return null
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

function buildRemoveMessageXml(
  name: string,
  library: string,
  keyHex: string,
): string {
  const qualMsgQ =
    name.slice(0, 10).padEnd(10, ' ') + library.slice(0, 10).padEnd(10, ' ')
  const paddedKey = keyHex.padStart(8, '0').slice(0, 8)
  return (
    `<?xml version="1.0"?><xmlservice>` +
    `<pgm name="QMHRCVM" lib="QSYS" error="fast">` +
    `<parm io="out"><data type="8b">0000000000000000</data></parm>` +
    `<parm io="in"><data type="10i0">8</data></parm>` +
    `<parm io="in"><data type="8A">RCVM0100</data></parm>` +
    `<parm io="in"><data type="20A"><![CDATA[${qualMsgQ}]]></data></parm>` +
    `<parm io="in"><data type="10A">*BYKEY</data></parm>` +
    `<parm io="in"><data type="4b">${paddedKey}</data></parm>` +
    `<parm io="in"><data type="10i0">0</data></parm>` +
    `<parm io="in"><data type="10A">*REMOVE</data></parm>` +
    `<parm io="both"><ds var="errCode">` +
    `<data var="bytesProvided" type="10i0">16</data>` +
    `<data var="bytesAvailable" type="10i0">0</data>` +
    `<data var="exceptionId" type="7A"></data>` +
    `<data var="reserved" type="1A"></data>` +
    `</ds></parm>` +
    `</pgm></xmlservice>`
  )
}

function findFirstByTag(node: XmlNode, tag: string): XmlNode | undefined {
  for (const child of node.children) {
    if (child.tag === tag) {
      return child
    }
    const found = findFirstByTag(child, tag)
    if (found) {
      return found
    }
  }
  return undefined
}

function findDataByVar(node: XmlNode, varName: string): XmlNode | undefined {
  for (const child of node.children) {
    if (child.tag === 'data' && child.attrs.var === varName) {
      return child
    }
    const found = findDataByVar(child, varName)
    if (found) {
      return found
    }
  }
  return undefined
}

function checkRemoveResponse(
  rows: Record<string, unknown>[],
  queueLabel: string,
): void {
  const chunks: string[] = []
  for (const row of rows) {
    const firstValue = Object.values(row)[0]
    if (typeof firstValue === 'string') {
      chunks.push(firstValue)
    }
  }
  const xmlOut = chunks.join('')
  if (!xmlOut) {
    return
  }

  const doc = parseXml(xmlOut)
  const errNode = findFirstByTag(doc, 'error')
  if (errNode) {
    const msg =
      findFirstByTag(errNode, 'xmlerrmsg')?.text.trim() ||
      errNode.text.trim() ||
      'QMHRCVM failed'
    throw programmerOops({
      message: `Failed to remove message from ${queueLabel}: ${msg}`,
      context: { sql: 'PGM QSYS/QMHRCVM' },
    })
  }

  const bytesAvail = Number(
    findDataByVar(doc, 'bytesAvailable')?.text.trim() ?? '0',
  )
  if (bytesAvail > 0) {
    const exceptionId =
      findDataByVar(doc, 'exceptionId')?.text.trim() || 'UNKNOWN'
    throw programmerOops({
      message: `Failed to remove message from ${queueLabel}: ${exceptionId}`,
      context: { sql: 'PGM QSYS/QMHRCVM', exceptionId },
    })
  }
}

export async function openMessageQ(
  executor: OdbcExecutor,
  logger: Logger,
  options: MessageQOptions,
  pollIntervalMs = DEFAULT_POLL_INTERVAL_MS,
): Promise<MessageQ> {
  const { name, library } = resolveMessageQLocation(options)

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

  async function receiveOnce(): Promise<string | null> {
    const selectSql =
      'SELECT HEX(MESSAGE_KEY) AS MESSAGE_KEY_HEX, MESSAGE_TEXT FROM TABLE(QSYS2.MESSAGE_QUEUE_INFO(QUEUE_LIBRARY => ?, QUEUE_NAME => ?)) ORDER BY MESSAGE_TIMESTAMP ASC FETCH FIRST 1 ROW ONLY'
    logger.debug(
      { messageQueue: `${library}/${name}` },
      'Receiving message via QSYS2.MESSAGE_QUEUE_INFO',
    )
    const rows = await runQuery<MessageQueueRow>(selectSql, [library, name])
    if (rows.length === 0) {
      return null
    }

    const row = rows[0]
    const keyHex = extractMessageKeyHex(row)
    if (keyHex) {
      const xmlIn = buildRemoveMessageXml(name, library, keyHex)
      logger.debug(
        { messageQueue: `${library}/${name}`, keyHex },
        'Removing message via QSYS/QMHRCVM',
      )
      const removeRows = await runQuery('CALL QXMLSERV.IPLUGR512K(?, ?, ?)', [
        '*na',
        '*here *cdata',
        xmlIn,
      ])
      checkRemoveResponse(removeRows, `${library}/${name}`)
    }

    return extractMessageText(row)
  }

  return {
    async sendInformational(messageText: string): Promise<void> {
      const cmd = `SNDMSG MSG('${escapeClString(messageText)}') TOMSGQ(${library}/${name}) MSGTYPE(*INFO)`
      logger.debug(
        { messageQueue: `${library}/${name}`, bytes: messageText.length },
        'Sending informational message via SNDMSG',
      )
      await runQuery('CALL QSYS2.QCMDEXC(?)', [cmd])
    },

    async read(params?: MessageQReadOptions): Promise<string | null> {
      const wait = params?.wait ?? 0
      if (wait === 0) {
        return receiveOnce()
      }

      if (wait < 0) {
        while (true) {
          const msg = await receiveOnce()
          if (msg !== null) {
            return msg
          }
          await sleep(pollIntervalMs)
        }
      }

      const deadline = Date.now() + wait * 1000
      while (true) {
        const msg = await receiveOnce()
        if (msg !== null) {
          return msg
        }
        const remaining = deadline - Date.now()
        if (remaining <= 0) {
          return null
        }
        await sleep(Math.min(pollIntervalMs, remaining))
      }
    },
  }
}
