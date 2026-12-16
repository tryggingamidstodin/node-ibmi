import { randomUUID } from 'node:crypto'
import { operationalOops, programmerOops } from 'oops-error'
import { OdbcExecutor } from './baseConnection.js'
import { handleError } from './handleError.js'
import { Logger } from './logger.js'
import { OdbcConnectionLike, OdbcResultLike } from './odbcAdapter.js'
import {
  PgmParamStructType,
  PgmParamType,
  PgmParamType1,
  PgmParamType2,
  ProgramDefinitionOptions,
  ProgramRunner,
} from './types.js'

const DEFAULT_XMLSERVICE_LIBRARY = 'QXMLSERV'
const DEFAULT_XMLSERVICE_PROCEDURE = 'IPLUGR512K'
const DEFAULT_TIMEOUT_SECONDS = 3

export type ParsedParam =
  | {
      kind: 'text'
      name: string
      size: number
    }
  | {
      kind: 'packed'
      name: string
      size: number
      decimals: number
    }
  | {
      kind: 'zoned'
      name: string
      size: number
      decimals: number
    }
  | {
      kind: 'struct'
      name: string
      fields: ParsedParam[]
    }

function isScalarParam(
  param: PgmParamType,
): param is PgmParamType1 | PgmParamType2 {
  return 'name' in param && typeof param.name === 'string'
}

export function parseParamSchema(param: PgmParamType): ParsedParam {
  let name: string
  let def: Record<string, unknown>

  if (isScalarParam(param)) {
    name = param.name
    def = param as unknown as Record<string, unknown>
  } else {
    const structParam = param as PgmParamStructType
    const keys = Object.keys(structParam)
    if (keys.length === 0) {
      throw new Error(
        'Program parameter schema object must have at least one key',
      )
    }
    name = keys[0]
    const value = structParam[name]
    if (Array.isArray(value)) {
      return {
        kind: 'struct',
        name,
        fields: value.map(parseParamSchema),
      }
    }
    def = value as unknown as Record<string, unknown>
  }

  const rawSize = def.size ?? def.precision
  const size = Number(rawSize)
  if (!Number.isFinite(size) || size <= 0) {
    throw new Error(`Invalid size/precision for program parameter "${name}"`)
  }

  const typeName = String(def.type ?? def.typeName ?? '').toLowerCase()
  const hasDecimals = def.decimals !== undefined
  const decimals = Number(def.decimals ?? def.scale ?? 0)

  if (typeName === 'numeric') {
    return { kind: 'zoned', name, size, decimals }
  }
  if (typeName === 'decimal' || hasDecimals) {
    return { kind: 'packed', name, size, decimals }
  }
  return { kind: 'text', name, size }
}

function escapeXmlAttr(value: string): string {
  return value
    .replace(/&/g, '&amp;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&apos;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
}

function wrapCdata(value: string): string {
  return `<![CDATA[${value.replace(/\]\]>/g, ']]]]><![CDATA[>')}]]>`
}

function serializeParamData(param: ParsedParam, value: unknown): string {
  if (param.kind === 'struct') {
    const obj =
      value && typeof value === 'object'
        ? (value as Record<string, unknown>)
        : {}
    const inner = param.fields
      .map((field) => serializeParamData(field, obj[field.name]))
      .join('')
    return `<ds var="${escapeXmlAttr(param.name)}">${inner}</ds>`
  }

  if (param.kind === 'packed') {
    const numStr = value === null || value === undefined ? '0' : String(value)
    return `<data var="${escapeXmlAttr(param.name)}" type="${param.size}p${param.decimals}">${escapeXmlAttr(numStr)}</data>`
  }

  if (param.kind === 'zoned') {
    const numStr = value === null || value === undefined ? '0' : String(value)
    return `<data var="${escapeXmlAttr(param.name)}" type="${param.size}s${param.decimals}">${escapeXmlAttr(numStr)}</data>`
  }

  const textStr = value === null || value === undefined ? '' : String(value)
  return `<data var="${escapeXmlAttr(param.name)}" type="${param.size}A">${wrapCdata(textStr)}</data>`
}

export function buildProgramXml(
  programName: string,
  libraryName: string | undefined,
  schema: ParsedParam[],
  params: Record<string, unknown>,
): string {
  const libAttr =
    libraryName && libraryName !== '*LIBL'
      ? ` lib="${escapeXmlAttr(libraryName)}"`
      : ''
  const parmsXml = schema
    .map(
      (param) =>
        `<parm io="both">${serializeParamData(param, params[param.name])}</parm>`,
    )
    .join('')

  return `<?xml version="1.0"?><xmlservice><pgm name="${escapeXmlAttr(programName)}"${libAttr} error="fast">${parmsXml}</pgm></xmlservice>`
}

export interface XmlNode {
  tag: string
  attrs: Record<string, string>
  children: XmlNode[]
  text: string
}

const XML_ENTITIES: Record<string, string> = {
  amp: '&',
  lt: '<',
  gt: '>',
  quot: '"',
  apos: "'",
}

function decodeXmlEntities(str: string): string {
  return str.replace(
    /&(#x[0-9a-fA-F]+|#[0-9]+|amp|lt|gt|quot|apos);/g,
    (match, entity: string) => {
      if (entity in XML_ENTITIES) {
        return XML_ENTITIES[entity]
      }
      if (entity.startsWith('#x')) {
        return String.fromCodePoint(parseInt(entity.slice(2), 16))
      }
      if (entity.startsWith('#')) {
        return String.fromCodePoint(parseInt(entity.slice(1), 10))
      }
      return match
    },
  )
}

function parseAttributes(attrStr: string): Record<string, string> {
  const attrs: Record<string, string> = {}
  const regex = /([a-zA-Z_][\w:.-]*)\s*=\s*(?:"([^"]*)"|'([^']*)')/g
  let match: RegExpExecArray | null
  while ((match = regex.exec(attrStr)) !== null) {
    attrs[match[1]] = decodeXmlEntities(match[2] ?? match[3] ?? '')
  }
  return attrs
}

export function parseXml(xml: string): XmlNode {
  const root: XmlNode = { tag: '#root', attrs: {}, children: [], text: '' }
  const stack: XmlNode[] = [root]
  let i = 0
  const len = xml.length

  while (i < len) {
    const lt = xml.indexOf('<', i)
    if (lt === -1) {
      stack[stack.length - 1].text += decodeXmlEntities(xml.slice(i))
      break
    }
    if (lt > i) {
      stack[stack.length - 1].text += decodeXmlEntities(xml.slice(i, lt))
    }

    if (xml.startsWith('<![CDATA[', lt)) {
      const end = xml.indexOf(']]>', lt + 9)
      if (end === -1) {
        stack[stack.length - 1].text += xml.slice(lt + 9)
        break
      }
      stack[stack.length - 1].text += xml.slice(lt + 9, end)
      i = end + 3
      continue
    }

    if (xml.startsWith('<!--', lt)) {
      const end = xml.indexOf('-->', lt + 4)
      i = end === -1 ? len : end + 3
      continue
    }

    if (xml.startsWith('<?', lt)) {
      const end = xml.indexOf('?>', lt + 2)
      i = end === -1 ? len : end + 2
      continue
    }

    const gt = xml.indexOf('>', lt + 1)
    if (gt === -1) {
      break
    }

    const tagContent = xml.slice(lt + 1, gt).trim()
    i = gt + 1

    if (tagContent.startsWith('/')) {
      if (stack.length > 1) {
        stack.pop()
      }
      continue
    }

    const selfClosing = tagContent.endsWith('/')
    const cleanContent = selfClosing
      ? tagContent.slice(0, -1).trim()
      : tagContent
    const spaceIdx = cleanContent.search(/\s/)
    const tag = spaceIdx === -1 ? cleanContent : cleanContent.slice(0, spaceIdx)
    const attrStr = spaceIdx === -1 ? '' : cleanContent.slice(spaceIdx + 1)

    const node: XmlNode = {
      tag,
      attrs: parseAttributes(attrStr),
      children: [],
      text: '',
    }
    stack[stack.length - 1].children.push(node)
    if (!selfClosing) {
      stack.push(node)
    }
  }

  return root
}

function findAllByTag(node: XmlNode, tag: string): XmlNode[] {
  const results: XmlNode[] = []
  for (const child of node.children) {
    if (child.tag === tag) {
      results.push(child)
    }
    results.push(...findAllByTag(child, tag))
  }
  return results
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

function extractErrorMessage(errorNodes: XmlNode[]): string {
  const parts: string[] = []
  for (const errNode of errorNodes) {
    const msgNode = findFirstByTag(errNode, 'xmlerrmsg')
    const hintNode = findFirstByTag(errNode, 'xmlhint')
    const ileNode = findFirstByTag(errNode, 'errnoile')
    const xmlNoNode = findFirstByTag(errNode, 'errnoxml')
    const details = [
      xmlNoNode?.text.trim() ? `errnoxml=${xmlNoNode.text.trim()}` : '',
      ileNode?.text.trim() ? `errnoile=${ileNode.text.trim()}` : '',
      msgNode?.text.trim() ?? '',
      hintNode?.text.trim() ?? '',
    ].filter(Boolean)

    if (details.length > 0) {
      parts.push(details.join(' '))
    } else if (errNode.text.trim()) {
      parts.push(errNode.text.trim())
    }
  }
  return parts.join('; ') || 'XMLSERVICE program call failed'
}

function readParamNode(param: ParsedParam, node: XmlNode | undefined): unknown {
  if (param.kind === 'struct') {
    const result: Record<string, unknown> = {}
    const dsNode = node?.tag === 'ds' ? node : node?.children[0]
    const childNodes = dsNode?.children ?? []
    for (let i = 0; i < param.fields.length; i++) {
      const field = param.fields[i]
      const childNode =
        childNodes.find((c) => c.attrs.var === field.name) ?? childNodes[i]
      result[field.name] = readParamNode(field, childNode)
    }
    return result
  }

  const dataNode = node?.tag === 'data' ? node : node?.children[0]
  const raw = dataNode?.text ?? ''

  if (param.kind === 'packed' || param.kind === 'zoned') {
    const trimmed = raw.trim()
    return trimmed === '' ? 0 : Number(trimmed)
  }

  return raw.trim()
}

export function parseProgramXmlResponse(
  xmlOut: string,
  schema: ParsedParam[],
  programLabel: string,
): Record<string, unknown> {
  const doc = parseXml(xmlOut)
  const errorNodes = findAllByTag(doc, 'error')
  if (errorNodes.length > 0) {
    const message = extractErrorMessage(errorNodes)
    throw programmerOops({
      message: `Program ${programLabel} did not run: ${message}`,
      context: { sql: `PGM ${programLabel}` },
    })
  }

  const pgmNode = findFirstByTag(doc, 'pgm')
  if (!pgmNode) {
    throw programmerOops({
      message: `Program ${programLabel} returned unexpected XMLSERVICE response`,
      context: { sql: `PGM ${programLabel}` },
    })
  }

  const parmNodes = pgmNode.children.filter((c) => c.tag === 'parm')
  const result: Record<string, unknown> = {}
  for (let i = 0; i < schema.length; i++) {
    const param = schema[i]
    const parmNode = parmNodes[i]
    const innerNode = parmNode?.children[0]
    result[param.name] = readParamNode(param, innerNode)
  }
  return result
}

function assembleXmlOutput(
  result: unknown[] & { parameters?: unknown[] },
  isResultSetProc: boolean,
): string {
  if (!isResultSetProc && Array.isArray(result.parameters)) {
    const outParam = result.parameters[3]
    if (typeof outParam === 'string') {
      return outParam
    }
  }

  const chunks: string[] = []
  for (const row of result) {
    if (row && typeof row === 'object') {
      const firstValue = Object.values(row as Record<string, unknown>)[0]
      if (typeof firstValue === 'string') {
        chunks.push(firstValue)
      }
    } else if (typeof row === 'string') {
      chunks.push(row)
    }
  }
  return chunks.join('')
}

function isTimeoutOdbcError(err: unknown): boolean {
  if (!err || typeof err !== 'object') {
    return false
  }
  if (
    'odbcErrors' in err &&
    Array.isArray((err as { odbcErrors?: unknown }).odbcErrors)
  ) {
    for (const detail of (err as { odbcErrors: Array<{ state?: unknown }> })
      .odbcErrors) {
      if (detail?.state === 'HYT00' || detail?.state === 'HY008') {
        return true
      }
    }
  }
  return false
}

function withTimeout<T>(
  promise: Promise<T>,
  timeoutSeconds: number,
  programLabel: string,
  onTimeout?: () => Promise<void> | void,
  reportedTimeoutSeconds: number = timeoutSeconds,
): Promise<T> {
  if (timeoutSeconds <= 0) {
    return promise
  }
  return new Promise<T>((resolve, reject) => {
    let settled = false
    const timer = setTimeout(() => {
      if (settled) {
        return
      }
      settled = true
      const timeoutErr = operationalOops({
        message: `Program ${programLabel} timed out after ${reportedTimeoutSeconds}s`,
        context: { sql: `PGM ${programLabel}` },
      })
      Promise.resolve()
        .then(() => onTimeout?.())
        .catch(() => {})
        .finally(() => reject(timeoutErr))
    }, timeoutSeconds * 1000)

    promise.then(
      (value) => {
        clearTimeout(timer)
        if (!settled) {
          settled = true
          resolve(value)
        }
      },
      (err) => {
        clearTimeout(timer)
        if (!settled) {
          settled = true
          reject(err)
        }
      },
    )
  })
}

export function createProgramRunner<
  TParams = Record<string, unknown>,
  TResult = Record<string, unknown>,
>(
  executor: OdbcExecutor,
  logger: Logger,
  options: ProgramDefinitionOptions,
): ProgramRunner<TParams, TResult> {
  const parsedSchema = options.paramsSchema.map(parseParamSchema)
  const libraryName = options.libraryName || '*LIBL'
  const xmlserviceLibrary = (
    options.xmlserviceLibrary ?? DEFAULT_XMLSERVICE_LIBRARY
  ).toUpperCase()
  const xmlserviceProcedure = (
    options.xmlserviceProcedure ?? DEFAULT_XMLSERVICE_PROCEDURE
  ).toUpperCase()
  const isResultSetProc = xmlserviceProcedure.startsWith('IPLUGR')
  const programLabel = `${libraryName}/${options.programName}`

  return async function run(
    params: TParams = {} as TParams,
    timeout: number = DEFAULT_TIMEOUT_SECONDS,
  ): Promise<TResult> {
    const paramRecord =
      params && typeof params === 'object'
        ? (params as Record<string, unknown>)
        : {}
    const xmlIn = buildProgramXml(
      options.programName,
      libraryName,
      parsedSchema,
      paramRecord,
    )
    const useServerTimeout = timeout > 0
    const ipc = useServerTimeout ? `/tmp/node_ibmi_${randomUUID()}` : '*na'
    const ctl = useServerTimeout
      ? `*sbmjob *cdata *call(${Math.ceil(timeout)}/kill)`
      : '*here *cdata'
    const callParams = isResultSetProc
      ? [ipc, ctl, xmlIn]
      : [ipc, ctl, xmlIn, '']
    const cleanupParams = isResultSetProc
      ? [ipc, '*immed', '']
      : [ipc, '*immed', '', '']
    const jsTimeout = useServerTimeout
      ? timeout + Math.min(5, Math.max(0, timeout))
      : 0

    logger.debug(
      {
        programName: options.programName,
        libraryName,
        xmlservice: `${xmlserviceLibrary}.${xmlserviceProcedure}`,
        state: 'starting',
      },
      'Calling RPG program via XMLSERVICE',
    )
    const startTime = process.hrtime.bigint()

    try {
      let activeConn: OdbcConnectionLike | undefined
      const queryOptions =
        jsTimeout > 0 ? { timeout: Math.ceil(jsTimeout) } : undefined
      const result = await withTimeout(
        executor.withConnection(async (conn) => {
          activeConn = conn
          try {
            if (isResultSetProc) {
              return (await conn.query(
                `CALL ${xmlserviceLibrary}.${xmlserviceProcedure}(?, ?, ?)`,
                callParams,
                queryOptions,
              )) as OdbcResultLike
            }
            return await conn.callProcedure(
              null,
              xmlserviceLibrary,
              xmlserviceProcedure,
              callParams,
            )
          } finally {
            if (useServerTimeout) {
              try {
                if (isResultSetProc) {
                  await conn.query(
                    `CALL ${xmlserviceLibrary}.${xmlserviceProcedure}(?, ?, ?)`,
                    cleanupParams,
                  )
                } else {
                  await conn.callProcedure(
                    null,
                    xmlserviceLibrary,
                    xmlserviceProcedure,
                    cleanupParams,
                  )
                }
              } catch {
                // Best-effort IPC cleanup
              }
            }
          }
        }),
        jsTimeout,
        programLabel,
        async () => {
          const jobName = activeConn?.getJobName?.()
          if (jobName && /^[\w#$@/]+$/.test(jobName)) {
            let ended = false
            await Promise.race([
              executor
                .withConnection(async (killConn) => {
                  if (killConn === activeConn) {
                    return
                  }
                  await killConn.query(
                    `CALL QSYS2.QCMDEXC('ENDJOB JOB(${jobName}) OPTION(*IMMED)')`,
                  )
                  ended = true
                })
                .catch((err) => {
                  logger.warn(
                    { err, jobName, programName: options.programName },
                    'Failed to end timed-out RPG server job',
                  )
                }),
              new Promise<void>((resolve) => {
                const t = setTimeout(resolve, 5000)
                t.unref()
              }),
            ])
            if (!ended) {
              activeConn?.cancel?.().catch(() => {})
            }
          } else {
            activeConn?.cancel?.().catch(() => {})
          }
        },
        timeout,
      )

      const xmlOut = assembleXmlOutput(result, isResultSetProc)
      if (
        useServerTimeout &&
        !/<\/pgm>/i.test(xmlOut) &&
        !/<error[\s>]/i.test(xmlOut)
      ) {
        throw operationalOops({
          message: `Program ${programLabel} timed out after ${timeout}s`,
          context: { sql: `PGM ${programLabel}` },
        })
      }
      const parsed = parseProgramXmlResponse(xmlOut, parsedSchema, programLabel)

      logger.info(
        {
          programName: options.programName,
          libraryName,
          state: 'finished',
          duration: Number(process.hrtime.bigint() - startTime),
        },
        'RPG program executed via XMLSERVICE',
      )

      return parsed as TResult
    } catch (err) {
      if (timeout > 0 && isTimeoutOdbcError(err)) {
        throw operationalOops({
          message: `Program ${programLabel} timed out after ${timeout}s`,
          context: { sql: `PGM ${programLabel}` },
        })
      }
      return handleError({ sql: `PGM ${programLabel}` })(err)
    }
  }
}
