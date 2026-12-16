import { Readable } from 'node:stream'
import { Logger } from './logger.js'
import { OdbcCursorLike } from './odbcAdapter.js'
import { trimRowStrings } from './params.js'

export interface Db2ReadStreamOptions {
  cursorPromise: Promise<OdbcCursorLike>
  trim: boolean
  logger: Logger
  onClose?: () => Promise<void>
  objectMode?: boolean
  rowMode?: 'object' | 'array'
  columnNames?: string[]
  chunkSize?: number
}

export class Db2ReadStream extends Readable {
  private readonly cursorPromise: Promise<OdbcCursorLike>
  private readonly trim: boolean
  private readonly logger: Logger
  private readonly onClose?: () => Promise<void>
  private readonly objectMode: boolean
  private readonly rowMode: 'object' | 'array'
  private readonly chunkSize?: number
  private columnNames?: string[]
  private cursor: OdbcCursorLike | null = null
  private buffer: unknown[] = []
  private started = false
  private endedArray = false
  private reading = false
  private readPending = false
  private closedEarly = false
  private ending = false
  private pumpPromise: Promise<void> | null = null
  private closePromise: Promise<void> | null = null

  constructor(options: Db2ReadStreamOptions) {
    const objectMode = options.objectMode ?? false
    super({ objectMode })
    this.objectMode = objectMode
    this.rowMode = options.rowMode ?? 'object'
    this.chunkSize = options.chunkSize
    this.columnNames =
      options.columnNames && options.columnNames.length > 0
        ? options.columnNames
        : undefined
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
    this.closePromise = (async () => {
      // Wait for any in-flight cursor.fetch() to settle before closing the
      // cursor: node-odbc frees StatementData in CursorCloseAsyncWorker, which
      // races with FetchAsyncWorker (use-after-free SIGSEGV) if called while
      // a fetch is still running on a libuv worker thread.
      if (this.pumpPromise) {
        await this.pumpPromise.catch(() => {})
      }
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

  private finish(): void {
    if (this.ending || this.destroyed) {
      return
    }
    this.ending = true
    void this.closeCursor().then(() => {
      if (!this.destroyed) {
        this.push(null)
      }
    })
  }

  /**
   * Ends the stream early. Remaining rows are dropped, the ODBC cursor and its
   * pooled connection are released, and the stream ends normally without
   * emitting an error. Release happens immediately unless a fetch is in flight.
   */
  close(): void {
    this.closedEarly = true
    if (this.destroyed || this.ending) {
      return
    }
    if (!this.reading) {
      this.finish()
    }
  }

  override _read(): void {
    if (this.ending || this.destroyed) {
      return
    }
    if (this.closedEarly) {
      this.finish()
      return
    }
    if (this.reading) {
      this.readPending = true
      return
    }
    this.reading = true
    this.readPending = false
    const currentPump = this.pump()
    this.pumpPromise = currentPump
    currentPump
      .catch((err) => {
        this.destroy(err instanceof Error ? err : new Error(String(err)))
      })
      .finally(() => {
        if (this.pumpPromise === currentPump) {
          this.pumpPromise = null
        }
        this.reading = false
        if (this.closedEarly && !this.ending && !this.destroyed) {
          this.finish()
        } else if (this.readPending && !this.ending && !this.destroyed) {
          this.readPending = false
          this._read()
        }
      })
  }

  private finalizeJsonArray(): void {
    if (this.objectMode || this.closedEarly || this.endedArray) {
      return
    }
    this.endedArray = true
    if (this.started) {
      this.push(']')
    } else {
      this.started = true
      this.push('[]')
    }
  }

  private async pump(): Promise<void> {
    if (!this.cursor) {
      this.cursor = await this.cursorPromise
      if (this.destroyed) {
        return
      }
      if (this.closedEarly) {
        this.finish()
        return
      }
    }

    if (this.objectMode) {
      await this.pumpObjects()
    } else {
      await this.pumpJson()
    }
  }

  private formatRow(row: unknown): unknown {
    const trimmed = trimRowStrings(row, this.trim)
    if (
      this.rowMode === 'array' &&
      trimmed &&
      typeof trimmed === 'object' &&
      !Array.isArray(trimmed)
    ) {
      const record = trimmed as Record<string, unknown>
      if (this.columnNames && this.columnNames.length > 0) {
        return this.columnNames.map((name) => record[name])
      }
      return Object.values(record)
    }
    return trimmed
  }

  private async pumpJson(): Promise<void> {
    while (!this.ending && !this.destroyed) {
      if (this.closedEarly) {
        this.finish()
        return
      }
      if (this.buffer.length === 0) {
        if (this.cursor!.noData) {
          this.finalizeJsonArray()
          this.finish()
          return
        }
        const chunk = await this.cursor!.fetch()
        if (this.destroyed) {
          return
        }
        if (this.closedEarly) {
          this.finish()
          return
        }
        if (!this.columnNames && chunk?.columns && chunk.columns.length > 0) {
          this.columnNames = chunk.columns.map((c) => c.name)
        }
        if (!chunk || chunk.length === 0) {
          this.finalizeJsonArray()
          this.finish()
          return
        }
        for (const row of chunk) {
          this.buffer.push(this.formatRow(row))
        }
      }

      const batchSize =
        this.chunkSize && this.chunkSize > 0
          ? this.chunkSize
          : this.buffer.length
      const batch = this.buffer.splice(0, batchSize)

      const prefix = this.started ? ',' : '['
      this.started = true
      const isLast = this.buffer.length === 0 && Boolean(this.cursor!.noData)
      const suffix = isLast ? ']' : ''
      if (suffix) {
        this.endedArray = true
      }
      const json =
        prefix + batch.map((row) => JSON.stringify(row)).join(',') + suffix
      const canContinue = this.push(json)
      if (isLast || this.closedEarly) {
        this.finish()
        return
      }
      if (!canContinue) {
        return
      }
    }
  }

  private async pumpObjects(): Promise<void> {
    while (!this.ending && !this.destroyed) {
      if (this.closedEarly) {
        this.finish()
        return
      }
      if (this.buffer.length === 0) {
        if (this.cursor!.noData) {
          this.finish()
          return
        }
        const chunk = await this.cursor!.fetch()
        if (this.destroyed) {
          return
        }
        if (this.closedEarly) {
          this.finish()
          return
        }
        if (!chunk || chunk.length === 0) {
          this.finish()
          return
        }
        for (const row of chunk) {
          this.buffer.push(trimRowStrings(row, this.trim))
        }
      }

      while (this.buffer.length > 0) {
        if (this.destroyed) {
          return
        }
        if (this.closedEarly) {
          this.finish()
          return
        }
        const row = this.buffer.shift()
        const canContinue = this.push(row)
        if (this.closedEarly) {
          this.finish()
          return
        }
        if (!canContinue) {
          return
        }
      }

      if (this.cursor!.noData) {
        this.finish()
        return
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
