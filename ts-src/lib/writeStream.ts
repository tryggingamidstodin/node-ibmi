import { Writable } from 'node:stream'
import { Param } from './types.js'

export function createDb2WriteStream(
  batchUpdate: (sql: string, paramsList: Param[][]) => Promise<number[]>,
  sql: string,
  bufferSize = 100,
): Writable {
  const maxBuffer = Math.max(1, bufferSize)
  let buffer: Param[][] = []

  const flush = async (): Promise<void> => {
    if (buffer.length === 0) {
      return
    }
    const batch = buffer
    buffer = []
    await batchUpdate(sql, batch)
  }

  return new Writable({
    objectMode: true,
    write(chunk: Param[], _encoding, callback) {
      buffer.push(chunk)
      if (buffer.length >= maxBuffer) {
        flush()
          .then(() => callback())
          .catch((err) =>
            callback(err instanceof Error ? err : new Error(String(err))),
          )
      } else {
        callback()
      }
    },
    final(callback) {
      flush()
        .then(() => callback())
        .catch((err) =>
          callback(err instanceof Error ? err : new Error(String(err))),
        )
    },
  })
}
