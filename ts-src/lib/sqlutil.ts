import { BaseConnection, Param } from './types.js'

function recordToValues(record: object): string {
  const placeholders = Object.keys(record)
    .map(() => '?')
    .join(', ')
  return `(${placeholders})`
}

export function toInsertSql(tableName: string, records: object[]): string {
  if (records.length === 0) {
    throw new Error('Cannot build INSERT SQL for an empty record list')
  }
  const keys = Object.keys(records[0])
  return `INSERT INTO ${tableName} (${keys.join(', ')}) VALUES ${records
    .map(recordToValues)
    .join(', ')}`
}

export async function insertListInOneStatement<
  T extends { [K in keyof T]: Param },
>(
  connection: Pick<BaseConnection, 'query'>,
  tableName: string,
  idColumn: string,
  rows: T[],
): Promise<number[]> {
  if (!rows || rows.length === 0) {
    return []
  }
  const sql = `SELECT ${idColumn} FROM NEW TABLE(${toInsertSql(tableName, rows)})`
  const params: Param[] = []
  for (const record of rows) {
    params.push(...(Object.values(record) as Param[]))
  }
  const idList = await connection.query<Record<string, unknown>>(sql, params)
  const upperCol = idColumn.toUpperCase()
  return idList.map((row) => {
    const val = row[upperCol] ?? row[idColumn]
    return Number(val)
  })
}

export async function insertListReturning<T extends { [K in keyof T]: Param }>(
  connection: Pick<BaseConnection, 'query'>,
  tableName: string,
  idColumn: string,
  rows: T[],
): Promise<number[]> {
  if (!rows || rows.length === 0) {
    return []
  }
  const sql = `${toInsertSql(tableName, rows)} RETURNING ${idColumn}`
  const params: Param[] = []
  for (const record of rows) {
    params.push(...(Object.values(record) as Param[]))
  }
  const idList = await connection.query<Record<string, unknown>>(sql, params)
  const upperCol = idColumn.toUpperCase()
  return idList.map((row) => {
    const val = row[upperCol] ?? row[idColumn]
    return Number(val)
  })
}
