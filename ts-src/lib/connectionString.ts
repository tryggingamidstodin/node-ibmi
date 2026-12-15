import { CommitMode, ConnectionConfig } from './types.js'

const DEFAULT_DRIVER = 'IBM i Access ODBC Driver'

const COMMIT_MODE_MAP: Record<string, number> = {
  none: 0,
  cs: 1,
  chg: 2,
  all: 3,
  rr: 4,
}

function formatValue(value: string): string {
  if (/[;{}]/.test(value)) {
    return `{${value.replace(/}/g, '}}')}}`
  }
  return value
}

function resolveCommitMode(mode: CommitMode): number {
  if (typeof mode === 'number') {
    return mode
  }
  return COMMIT_MODE_MAP[mode] ?? 0
}

export function buildConnectionString(config: ConnectionConfig = {}): string {
  if (config.connectionString) {
    return config.connectionString
  }

  const host = config.host ?? process.env.AS400_HOST
  const user = config.user ?? process.env.AS400_USERNAME
  const password = config.password ?? process.env.AS400_PASSWORD
  const driver = config.driver ?? DEFAULT_DRIVER
  const naming = config.naming ?? 'system'

  const parts: string[] = []
  const add = (key: string, value: string | number | undefined) => {
    if (value !== undefined && value !== '') {
      parts.push(`${key}=${formatValue(String(value))}`)
    }
  }

  add('DRIVER', driver)
  add('SYSTEM', host)
  add('UID', user)
  add('PWD', password)
  add('NAM', naming === 'system' ? 1 : 0)

  if (config.libraries !== undefined) {
    const libs = Array.isArray(config.libraries)
      ? config.libraries.join(',')
      : config.libraries
    add('DBQ', libs)
  }

  if (config.commitMode !== undefined) {
    add('CMT', resolveCommitMode(config.commitMode))
  }

  if (config.translateBinary !== undefined) {
    add('TRANSLATE', config.translateBinary ? 1 : 0)
  }

  if (config.ccsid !== undefined) {
    add('CCSID', config.ccsid)
  }

  if (config.ssl !== undefined) {
    add('SSL', config.ssl ? 1 : 0)
  }

  if (config.extra) {
    for (const [key, val] of Object.entries(config.extra)) {
      if (typeof val === 'boolean') {
        add(key, val ? 1 : 0)
      } else {
        add(key, val)
      }
    }
  }

  return parts.join(';')
}
