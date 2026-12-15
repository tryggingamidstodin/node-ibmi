import { BLOB, CLOB, Param } from './types.js'

export type OdbcParam = string | number | null

function isClob(v: unknown): v is CLOB {
  return (
    typeof v === 'object' &&
    v !== null &&
    'type' in v &&
    (v as CLOB).type === 'CLOB'
  )
}

function isBlob(v: unknown): v is BLOB {
  return (
    typeof v === 'object' &&
    v !== null &&
    'type' in v &&
    (v as BLOB).type === 'BLOB'
  )
}

export function normalizeParam(value: Param): OdbcParam {
  if (value === null || value === undefined) {
    return null
  }
  if (value instanceof Date) {
    return value.toISOString().replace('T', ' ').replace('Z', '')
  }
  if (typeof value === 'boolean') {
    return value ? 1 : 0
  }
  if (typeof value === 'bigint') {
    return value.toString()
  }
  if (Buffer.isBuffer(value)) {
    return value.toString('utf8')
  }
  if (isClob(value)) {
    return value.value
  }
  if (isBlob(value)) {
    return Buffer.isBuffer(value.value)
      ? value.value.toString('utf8')
      : value.value
  }
  return value
}

export function normalizeParams(params?: Param[]): OdbcParam[] {
  if (!params || params.length === 0) {
    return []
  }
  return params.map(normalizeParam)
}

export function trimRowStrings<T>(row: T, trim: boolean): T {
  if (!trim || !row || typeof row !== 'object') {
    return row
  }
  const result: Record<string, unknown> = {}
  for (const [key, value] of Object.entries(row as Record<string, unknown>)) {
    result[key] = typeof value === 'string' ? value.trimEnd() : value
  }
  return result as T
}
