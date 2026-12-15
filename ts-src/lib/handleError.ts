import { OdbcErrorDetail, Param } from './types.js'

export interface ErrorContext {
  sql: string
  params?: Param[] | Param[][]
}

export class Db2OdbcError extends Error {
  readonly sql: string
  readonly params?: Param[] | Param[][]
  readonly odbcErrors: OdbcErrorDetail[]

  constructor(
    message: string,
    context: ErrorContext,
    odbcErrors: OdbcErrorDetail[] = [],
    cause?: unknown,
  ) {
    super(message, { cause })
    this.name = 'Db2OdbcError'
    this.sql = context.sql
    this.params = context.params
    this.odbcErrors = odbcErrors
  }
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

export function handleError(context: ErrorContext) {
  return (error: unknown): never => {
    if (error instanceof Db2OdbcError) {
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

    throw new Db2OdbcError(primaryMessage, context, odbcErrors, error)
  }
}
