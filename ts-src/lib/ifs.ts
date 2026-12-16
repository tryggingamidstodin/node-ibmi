import { Readable, Writable } from 'node:stream'
import { isOops, operationalOops } from 'oops-error'
import { OdbcExecutor } from './baseConnection.js'
import { handleError, SqlErrorInfo } from './handleError.js'
import { Logger } from './logger.js'
import { OdbcConnectionLike, OdbcResultLike } from './odbcAdapter.js'
import { Ifs, IfsFileMetadata, IfsWriteStreamOptions } from './types.js'

const READ_CHUNK_SIZE = 65536
const WRITE_CHUNK_SIZE = 512 * 1024
const DEFAULT_INITIAL_BUFFER_SIZE = 1024 * 1024
const MAX_SINGLE_READ_BUFFER_SIZE = 16 * 1024 * 1024

// Work around an odbc@2.4.9 SQLGetData bug where binary columns whose exact
// byte length equals initialBufferSize trigger a second SQLGetData call with
// BufferLength = 0.
function computeInitialBufferSize(fileLength: number): number {
  if (fileLength <= MAX_SINGLE_READ_BUFFER_SIZE) {
    return Math.max(fileLength + 1, READ_CHUNK_SIZE)
  }
  return DEFAULT_INITIAL_BUFFER_SIZE
}

function normalizePath(filePath: string): string {
  if (filePath.length > 1 && filePath.endsWith('/')) {
    return filePath.replace(/\/+$/, '')
  }
  return filePath
}

function escapeClString(value: string): string {
  return value.replace(/'/g, "''")
}

function isNotFoundError(err: unknown): boolean {
  const msg = err instanceof Error ? err.message : String(err)
  if (/CPFA0A9|object not found|no such path|not found/i.test(msg)) {
    return true
  }
  if (isOops(err)) {
    const sqlError = err.context?.sqlError as SqlErrorInfo | undefined
    if (sqlError?.sqlState === '42704') {
      return true
    }
    if (
      sqlError?.chained?.some(
        (e) =>
          e.sqlState === '42704' ||
          (e.message &&
            /CPFA0A9|object not found|no such path|not found/i.test(e.message)),
      )
    ) {
      return true
    }
  }
  return false
}

function toBuffer(value: unknown): Buffer {
  if (value === null || value === undefined) {
    return Buffer.alloc(0)
  }
  if (Buffer.isBuffer(value)) {
    return value
  }
  if (value instanceof Uint8Array) {
    return Buffer.from(value.buffer, value.byteOffset, value.byteLength)
  }
  if (value instanceof ArrayBuffer) {
    return Buffer.from(value)
  }
  if (typeof value === 'string') {
    return Buffer.from(value, 'utf8')
  }
  return Buffer.from(String(value), 'utf8')
}

export function createIfs(executor: OdbcExecutor, logger: Logger): Ifs {
  async function runQueryOnConnection<T = Record<string, unknown>>(
    conn: OdbcConnectionLike,
    sql: string,
    params: (string | number | Buffer | null)[],
    options?: { initialBufferSize?: number },
  ): Promise<T[]> {
    try {
      const result = await ((
        options
          ? conn.query<T>(sql, params, options)
          : conn.query<T>(sql, params)
      ) as Promise<OdbcResultLike<T>>)
      return Array.from(result)
    } catch (err) {
      return handleError({ sql, params })(err)
    }
  }

  async function runQuery<T = Record<string, unknown>>(
    sql: string,
    params: (string | number | Buffer | null)[],
    options?: { initialBufferSize?: number },
  ): Promise<T[]> {
    return executor.withConnection((conn) =>
      runQueryOnConnection<T>(conn, sql, params, options),
    )
  }

  async function getFileMetadataOnConnection(
    conn: OdbcConnectionLike,
    normalized: string,
  ): Promise<IfsFileMetadata> {
    const sql =
      "SELECT OBJECT_TYPE, DATA_SIZE FROM TABLE(QSYS2.IFS_OBJECT_STATISTICS(START_PATH_NAME => ?, SUBTREE_DIRECTORIES => 'NO')) WHERE PATH_NAME = ?"
    try {
      const rows = await runQueryOnConnection<{
        OBJECT_TYPE?: string
        DATA_SIZE?: number | string | bigint
      }>(conn, sql, [normalized, normalized])
      if (rows.length === 0) {
        return { exists: false, length: 0 }
      }
      return {
        exists: true,
        length: Number(rows[0].DATA_SIZE ?? 0),
      }
    } catch (err) {
      if (isNotFoundError(err)) {
        return { exists: false, length: 0 }
      }
      throw err
    }
  }

  async function writeBinaryChunk(
    filePath: string,
    chunk: Buffer,
    overwrite: 'REPLACE' | 'APPEND',
    ccsid?: number,
  ): Promise<void> {
    const hasCcsid = ccsid !== undefined
    const sql = hasCcsid
      ? "CALL QSYS2.IFS_WRITE_BINARY(PATH_NAME => ?, LINE => ?, OVERWRITE => ?, END_OF_LINE => 'NONE', FILE_CCSID => ?)"
      : "CALL QSYS2.IFS_WRITE_BINARY(PATH_NAME => ?, LINE => ?, OVERWRITE => ?, END_OF_LINE => 'NONE')"
    const params: (string | number | Buffer | null)[] = hasCcsid
      ? [filePath, chunk, overwrite, ccsid]
      : [filePath, chunk, overwrite]
    await runQuery(sql, params)
  }

  const ifs: Ifs = {
    createReadStream(fileName: string | Promise<string>): Readable {
      let dataPromise: Promise<Buffer> | null = null
      let buffer: Buffer | null = null
      let offset = 0

      return new Readable({
        highWaterMark: READ_CHUNK_SIZE,
        read() {
          const pushNext = () => {
            if (this.destroyed || !buffer) {
              return
            }
            if (offset >= buffer.length) {
              this.push(null)
              return
            }
            const end = Math.min(offset + READ_CHUNK_SIZE, buffer.length)
            const slice = buffer.subarray(offset, end)
            offset = end
            this.push(slice)
          }

          if (buffer !== null) {
            queueMicrotask(pushNext)
            return
          }

          if (!dataPromise) {
            dataPromise = Promise.resolve(fileName).then(async (resolved) => {
              const normalized = normalizePath(resolved)
              logger.debug(
                { path: normalized, state: 'starting' },
                'Reading IFS file via QSYS2.IFS_READ_BINARY',
              )
              const sql =
                "SELECT LINE FROM TABLE(QSYS2.IFS_READ_BINARY(PATH_NAME => ?, END_OF_LINE => 'NONE'))"
              return executor.withConnection(async (conn) => {
                const meta = await getFileMetadataOnConnection(conn, normalized)
                if (!meta.exists) {
                  throw operationalOops({
                    message: `IFS file not found: ${normalized}`,
                    context: { sql, params: [normalized] },
                  })
                }
                const initialBufferSize = computeInitialBufferSize(meta.length)
                const rows = await runQueryOnConnection<{
                  LINE?: unknown
                  line?: unknown
                }>(conn, sql, [normalized], { initialBufferSize })
                if (rows.length === 0) {
                  return Buffer.alloc(0)
                }
                const parts = rows.map((row) => toBuffer(row.LINE ?? row.line))
                return parts.length === 1 ? parts[0] : Buffer.concat(parts)
              })
            })
          }

          dataPromise.then(
            (buf) => {
              buffer = buf
              pushNext()
            },
            (err) => {
              this.destroy(err instanceof Error ? err : new Error(String(err)))
            },
          )
        },
      })
    },

    createWriteStream(
      fileName: string | Promise<string>,
      options: IfsWriteStreamOptions = { append: false },
    ): Writable {
      const append = options.append ?? false
      const ccsid = options.ccsid
      const resolvedPathPromise = Promise.resolve(fileName).then(normalizePath)
      const pending: Buffer[] = []
      let pendingBytes = 0
      let hasWritten = false

      const flush = async (allowEmpty: boolean): Promise<void> => {
        if (pendingBytes === 0 && !allowEmpty) {
          return
        }
        const filePath = await resolvedPathPromise
        const chunk =
          pending.length === 0
            ? Buffer.alloc(0)
            : pending.length === 1
              ? pending[0]
              : Buffer.concat(pending)
        pending.length = 0
        pendingBytes = 0

        const overwrite: 'REPLACE' | 'APPEND' =
          !hasWritten && !append ? 'REPLACE' : 'APPEND'
        hasWritten = true

        logger.debug(
          { path: filePath, bytes: chunk.length, overwrite },
          'Writing IFS chunk via QSYS2.IFS_WRITE_BINARY',
        )
        await writeBinaryChunk(filePath, chunk, overwrite, ccsid)
      }

      return new Writable({
        write(chunk, encoding, callback) {
          const buf = Buffer.isBuffer(chunk)
            ? chunk
            : Buffer.from(String(chunk), encoding)
          if (buf.length > 0) {
            pending.push(buf)
            pendingBytes += buf.length
          }
          if (pendingBytes >= WRITE_CHUNK_SIZE) {
            flush(false).then(
              () => callback(),
              (err) =>
                callback(err instanceof Error ? err : new Error(String(err))),
            )
          } else {
            callback()
          }
        },
        final(callback) {
          flush(!hasWritten).then(
            () => callback(),
            (err) =>
              callback(err instanceof Error ? err : new Error(String(err))),
          )
        },
      })
    },

    async fileMetadata(fileName: string): Promise<IfsFileMetadata> {
      const normalized = normalizePath(fileName)
      return executor.withConnection((conn) =>
        getFileMetadataOnConnection(conn, normalized),
      )
    },

    async listFiles(folderName: string): Promise<string[]> {
      const normalized = normalizePath(folderName)
      const sql =
        "SELECT PATH_NAME, OBJECT_TYPE FROM TABLE(QSYS2.IFS_OBJECT_STATISTICS(START_PATH_NAME => ?, SUBTREE_DIRECTORIES => 'NO'))"
      try {
        const rows = await runQuery<{
          PATH_NAME?: string
          OBJECT_TYPE?: string
        }>(sql, [normalized])
        if (rows.length === 0) {
          return []
        }
        const rootRow = rows.find(
          (r) =>
            normalizePath(String(r.PATH_NAME ?? '').trimEnd()) === normalized,
        )
        if (rootRow && String(rootRow.OBJECT_TYPE ?? '').trim() !== '*DIR') {
          return []
        }

        const files: string[] = []
        for (const row of rows) {
          const entryPath = normalizePath(String(row.PATH_NAME ?? '').trimEnd())
          if (!entryPath || entryPath === normalized) {
            continue
          }
          const idx = entryPath.lastIndexOf('/')
          const base = idx === -1 ? entryPath : entryPath.slice(idx + 1)
          if (base) {
            files.push(base)
          }
        }
        return files
      } catch (err) {
        if (isNotFoundError(err)) {
          return []
        }
        throw err
      }
    },

    async deleteFile(fileName: string): Promise<boolean> {
      const normalized = normalizePath(fileName)
      const sql =
        'SELECT QSYS2.IFS_UNLINK(PATH_NAME => ?) AS RESULT FROM SYSIBM.SYSDUMMY1'
      try {
        const rows = await runQuery<{ RESULT?: number | string }>(sql, [
          normalized,
        ])
        if (rows.length === 0) {
          return false
        }
        return Number(rows[0].RESULT) === 0
      } catch (err) {
        if (isNotFoundError(err)) {
          return false
        }
        throw err
      }
    },

    async moveFile(fileName: string, newFileName: string): Promise<boolean> {
      const src = normalizePath(fileName)
      const dst = normalizePath(newFileName)
      const meta = await ifs.fileMetadata(src)
      if (!meta.exists) {
        return false
      }
      const cmd = `MOV OBJ('${escapeClString(src)}') TOOBJ('${escapeClString(dst)}')`
      try {
        await runQuery('CALL QSYS2.QCMDEXC(?)', [cmd])
        return true
      } catch (err) {
        if (isNotFoundError(err)) {
          return false
        }
        throw err
      }
    },
  }

  return ifs
}
