import { afterEach, beforeEach, describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { buildConnectionString } from '../lib/connectionString.js'

describe('buildConnectionString', () => {
  let prevHost: string | undefined
  let prevUser: string | undefined
  let prevPass: string | undefined

  beforeEach(() => {
    prevHost = process.env.AS400_HOST
    prevUser = process.env.AS400_USERNAME
    prevPass = process.env.AS400_PASSWORD
    delete process.env.AS400_HOST
    delete process.env.AS400_USERNAME
    delete process.env.AS400_PASSWORD
  })

  afterEach(() => {
    if (prevHost === undefined) delete process.env.AS400_HOST
    else process.env.AS400_HOST = prevHost
    if (prevUser === undefined) delete process.env.AS400_USERNAME
    else process.env.AS400_USERNAME = prevUser
    if (prevPass === undefined) delete process.env.AS400_PASSWORD
    else process.env.AS400_PASSWORD = prevPass
  })
  it('returns raw connectionString as-is when provided', () => {
    const raw = 'DSN=MY_IBMI;UID=alice;PWD=secret'
    assert.equal(buildConnectionString({ connectionString: raw }), raw)
  })

  it('builds a standard IBM i Access ODBC connection string', () => {
    const cs = buildConnectionString({
      host: 'ibmi.example.com',
      user: 'alice',
      password: 'secret',
      naming: 'system',
      libraries: ['LIB1', 'LIB2'],
      commitMode: 'cs',
      translateBinary: true,
      ccsid: 1208,
      ssl: true,
    })

    assert.equal(
      cs,
      'DRIVER=IBM i Access ODBC Driver;SYSTEM=ibmi.example.com;UID=alice;PWD=secret;NAM=1;DBQ=LIB1,LIB2;CMT=1;TRANSLATE=1;CCSID=1208;SSL=1',
    )
  })

  it('supports sql naming and numeric commitMode', () => {
    const cs = buildConnectionString({
      driver: 'Custom Driver',
      host: 'myhost',
      naming: 'sql',
      commitMode: 0,
      libraries: 'MYLIB',
      extra: { UNICODESQL: 1, ALLOWPROCCALLS: true },
    })

    assert.equal(
      cs,
      'DRIVER=Custom Driver;SYSTEM=myhost;NAM=0;DBQ=MYLIB;CMT=0;UNICODESQL=1;ALLOWPROCCALLS=1',
    )
  })

  it('escapes values containing semicolons or closing braces', () => {
    const cs = buildConnectionString({
      host: 'myhost',
      user: 'alice',
      password: 'p;w}d',
    })

    assert.equal(
      cs,
      'DRIVER=IBM i Access ODBC Driver;SYSTEM=myhost;UID=alice;PWD={p;w}}d};NAM=1',
    )
  })

  it('falls back to AS400_* environment variables', () => {
    const prevHost = process.env.AS400_HOST
    const prevUser = process.env.AS400_USERNAME
    const prevPass = process.env.AS400_PASSWORD
    try {
      process.env.AS400_HOST = 'envhost'
      process.env.AS400_USERNAME = 'envuser'
      process.env.AS400_PASSWORD = 'envpass'

      const cs = buildConnectionString()
      assert.equal(
        cs,
        'DRIVER=IBM i Access ODBC Driver;SYSTEM=envhost;UID=envuser;PWD=envpass;NAM=1',
      )
    } finally {
      if (prevHost === undefined) delete process.env.AS400_HOST
      else process.env.AS400_HOST = prevHost
      if (prevUser === undefined) delete process.env.AS400_USERNAME
      else process.env.AS400_USERNAME = prevUser
      if (prevPass === undefined) delete process.env.AS400_PASSWORD
      else process.env.AS400_PASSWORD = prevPass
    }
  })
})
