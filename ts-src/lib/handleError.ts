import { isOops, oops } from 'oops-error'
import { isConnectionError } from './pool.js'
import { OdbcErrorDetail, Param } from './types.js'

export interface ErrorContext {
  sql: string
  params?: Param[] | Param[][]
  [key: string]: unknown
}

export interface ChainedSqlError {
  message?: string
  sqlState?: string
  errorCode?: number
}

export interface SqlErrorInfo {
  sqlState?: string
  errorCode?: number
  chained?: ChainedSqlError[]
}

function withoutMissing<T extends object>(obj: T): T {
  return Object.fromEntries(
    Object.entries(obj).filter(([, value]) => value !== undefined),
  ) as T
}

function extractOdbcErrors(error: unknown): OdbcErrorDetail[] {
  if (
    error &&
    typeof error === 'object' &&
    'odbcErrors' in error &&
    Array.isArray((error as { odbcErrors?: unknown }).odbcErrors)
  ) {
    return (error as { odbcErrors: any[] }).odbcErrors.map((e) => ({
      state: String(e?.state ?? ''),
      code: Number(e?.code ?? 0),
      message: String(e?.message ?? ''),
    }))
  }
  return []
}

function extractSqlErrorInfo(
  odbcErrors: OdbcErrorDetail[],
): SqlErrorInfo | undefined {
  if (odbcErrors.length === 0) {
    return undefined
  }
  const [first, ...rest] = odbcErrors
  const chained: ChainedSqlError[] = rest
    .map((e) =>
      withoutMissing<ChainedSqlError>({
        message: e.message || undefined,
        sqlState: e.state || undefined,
        errorCode: e.code,
      }),
    )
    .filter((entry) => Object.keys(entry).length > 0)

  const info = withoutMissing<SqlErrorInfo>({
    sqlState: first.state || undefined,
    errorCode: first.code,
    chained: chained.length > 0 ? chained : undefined,
  })
  return Object.keys(info).length > 0 ? info : undefined
}

export function handleError(context: ErrorContext) {
  return (error: unknown): never => {
    if (isOops(error)) {
      throw error
    }
    const odbcErrors = extractOdbcErrors(error)
    let primaryMessage: string
    if (odbcErrors.length > 0) {
      primaryMessage = odbcErrors
        .map((e) => `[${e.state}] (${e.code}) ${e.message}`)
        .join('; ')
    } else if (error instanceof Error) {
      primaryMessage = error.message
    } else {
      primaryMessage = String(error)
    }

    const category =
      isConnectionError(error) ||
      primaryMessage.toLowerCase().includes('connection')
        ? 'OperationalError'
        : 'ProgrammerError'

    const sqlError = extractSqlErrorInfo(odbcErrors)
    throw oops({
      message: primaryMessage,
      context: sqlError ? { ...context, sqlError } : context,
      category,
      cause: error,
    })
  }
}
