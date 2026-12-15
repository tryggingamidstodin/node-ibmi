import { Readable } from 'node:stream'
import { Logger } from './logger.js'
import { OdbcCursorLike } from './odbcAdapter.js'
import { trimRowStrings } from './params.js'

export interface Db2ReadStreamOptions {
  cursorPromise: Promise<OdbcCursorLike>
  trim: boolean
  logger: Logger
  onClose?: () => Promise<void>
}

export class Db2ReadStream extends Readable {
  private readonly cursorPromise: Promise<OdbcCursorLike>
  private readonly trim: boolean
  private readonly logger: Logger
  private readonly onClose?: () => Promise<void>
  private cursor: OdbcCursorLike | null = null
  private buffer: unknown[] = []
  private reading = false
  private cursorClosed = false
  private closePromise: Promise<void> | null = null

  constructor(options: Db2ReadStreamOptions) {
    super({ objectMode: true })
    this.cursorPromise = options.cursorPromise
    this.cursorPromise.catch(() => {})
    this.trim = options.trim
    this.logger = options.logger
    this.onClose = options.onClose
  }

  private closeCursor(): Promise<void> {
    if (this.closePromise) {
      return this.closePromise
    }
    this.cursorClosed = true
    this.closePromise = (async () => {
      let cursor = this.cursor
      if (!cursor) {
        try {
          cursor = await this.cursorPromise
          this.cursor = cursor
        } catch {
          // Query/acquire failed; do not log as a close failure
        }
      }
      try {
        if (cursor) {
          await cursor.close()
        }
      } catch (err) {
        this.logger.warn({ err }, 'Error closing ODBC cursor')
      } finally {
        if (this.onClose) {
          await this.onClose().catch((err) => {
            this.logger.warn({ err }, 'Error releasing ODBC connection')
          })
        }
      }
    })()
    return this.closePromise
  }

  override _read(): void {
    if (this.reading || this.cursorClosed) {
      return
    }
    this.reading = true
    this.pump()
      .catch((err) => {
        this.destroy(err instanceof Error ? err : new Error(String(err)))
      })
      .finally(() => {
        this.reading = false
      })
  }

  private async pump(): Promise<void> {
    if (!this.cursor) {
      this.cursor = await this.cursorPromise
    }

    while (!this.cursorClosed) {
      if (this.buffer.length === 0) {
        if (this.cursor.noData) {
          await this.closeCursor()
          this.push(null)
          return
        }
        const chunk = await this.cursor.fetch()
        if (this.cursorClosed) {
          return
        }
        if (!chunk || chunk.length === 0) {
          await this.closeCursor()
          this.push(null)
          return
        }
        for (const row of chunk) {
          this.buffer.push(trimRowStrings(row, this.trim))
        }
      }

      while (this.buffer.length > 0) {
        if (this.cursorClosed) {
          return
        }
        const row = this.buffer.shift()
        const canContinue = this.push(row)
        if (!canContinue) {
          return
        }
      }
    }
  }

  override _destroy(
    err: Error | null,
    callback: (error?: Error | null) => void,
  ): void {
    this.closeCursor()
      .then(() => callback(err))
      .catch((closeErr) =>
        callback(
          err ??
            (closeErr instanceof Error
              ? closeErr
              : new Error(String(closeErr))),
        ),
      )
  }
}
