import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { isOops } from 'oops-error'
import {
  createConnection,
  createPoolConnection,
  OdbcConnectionLike,
  OdbcPoolLike,
  OdbcResultLike,
} from '../index.js'
import { createDefaultLogger } from '../lib/logger.js'
import {
  buildProgramXml,
  parseParamSchema,
  parseProgramXmlResponse,
} from '../lib/pgm.js'

function makeResult<T>(
  rows: T[],
  meta: { parameters?: unknown[] } = {},
): OdbcResultLike<T> {
  const arr = [...rows] as OdbcResultLike<T>
  if (meta.parameters !== undefined) {
    arr.parameters = meta.parameters
  }
  return arr
}

function createMockConn(overrides: {
  query?: OdbcConnectionLike['query']
  callProcedure?: OdbcConnectionLike['callProcedure']
}): OdbcConnectionLike {
  return {
    query:
      overrides.query ??
      (async () => {
        return makeResult([]) as any
      }),
    callProcedure:
      overrides.callProcedure ??
      (async () => {
        return makeResult([]) as any
      }),
    async beginTransaction() {},
    async commit() {},
    async rollback() {},
    async close() {},
  }
}

describe('RPG Program Calls (defineProgram / pgm)', () => {
  const logger = createDefaultLogger()

  it('parses text, packed decimal, zoned decimal, and struct schemas matching JT400', () => {
    assert.deepEqual(parseParamSchema({ name: 'mynt', size: 3 }), {
      kind: 'text',
      name: 'mynt',
      size: 3,
    })
    assert.deepEqual(parseParamSchema({ name: 'kt', size: 10, decimals: 0 }), {
      kind: 'packed',
      name: 'kt',
      size: 10,
      decimals: 0,
    })
    assert.deepEqual(
      parseParamSchema({
        name: 'num2',
        type: 'numeric',
        size: 9,
        decimals: 2,
      }),
      {
        kind: 'zoned',
        name: 'num2',
        size: 9,
        decimals: 2,
      },
    )
    assert.deepEqual(
      parseParamSchema({
        p1: [
          { name: 'txt1', typeName: 'VARCHAR', precision: 3, scale: 0 },
          { name: 'num1', typeName: 'DECIMAL', precision: 9, scale: 0 },
          { name: 'num2', typeName: 'NUMERIC', precision: 9, scale: 0 },
        ],
      }),
      {
        kind: 'struct',
        name: 'p1',
        fields: [
          { kind: 'text', name: 'txt1', size: 3 },
          { kind: 'packed', name: 'num1', size: 9, decimals: 0 },
          { kind: 'zoned', name: 'num2', size: 9, decimals: 0 },
        ],
      },
    )
  })

  it('builds XMLSERVICE input XML with CDATA escaping and defaults for omitted params', () => {
    const schema = [
      parseParamSchema({ name: 'kt', size: 10, decimals: 0 }),
      parseParamSchema({ name: 'note', size: 20 }),
      parseParamSchema({ name: 'valid', size: 1 }),
    ]
    const xml = buildProgramXml('GETNETFG', 'MYLIB', schema, {
      kt: '0123456789',
      note: 'a]]>b',
    })

    assert.ok(xml.includes('<pgm name="GETNETFG" lib="MYLIB" error="fast">'))
    assert.ok(xml.includes('<data var="kt" type="10p0">0123456789</data>'))
    assert.ok(
      xml.includes(
        '<data var="note" type="20A"><![CDATA[a]]]]><![CDATA[>b]]></data>',
      ),
    )
    assert.ok(xml.includes('<data var="valid" type="1A"><![CDATA[]]></data>'))
  })

  it('omits lib attribute when libraryName is *LIBL', () => {
    const schema = [parseParamSchema({ name: 'mynt', size: 3 })]
    const xml = buildProgramXml('GET_ISK', '*LIBL', schema, { mynt: 'Kr.' })
    assert.ok(xml.includes('<pgm name="GET_ISK" error="fast">'))
    assert.ok(!xml.includes('lib='))
  })

  it('parses XMLSERVICE responses for scalar params and nested data structures', () => {
    const schema = [
      parseParamSchema({
        p1: [
          { name: 'txt1', size: 3 },
          { name: 'num1', size: 9, decimals: 0 },
          { name: 'num2', type: 'numeric', size: 9, decimals: 0 },
        ],
      }),
    ]
    const xmlOut = `<?xml version="1.0"?>
      <xmlservice>
        <pgm name="TST_DS">
          <parm io="both">
            <ds var="p1">
              <data var="txt1" type="3A"><![CDATA[tst  ]]></data>
              <data var="num1" type="9p0">401</data>
              <data var="num2" type="9s0">8</data>
            </ds>
          </parm>
          <success>+++ success TST_DS</success>
        </pgm>
      </xmlservice>`

    const result = parseProgramXmlResponse(xmlOut, schema, '*LIBL/TST_DS')
    assert.deepEqual(result, {
      p1: { txt1: 'tst', num1: 401, num2: 8 },
    })
  })

  it('throws oops-error when XMLSERVICE returns an <error> block', () => {
    const schema = [parseParamSchema({ name: 'mynt', size: 3 })]
    const xmlOut = `<?xml version="1.0"?>
      <xmlservice>
        <pgm name="NOPE" lib="MYLIB">
          <error>
            <errnoxml>1100016</errnoxml>
            <xmlerrmsg>XML run pgm failed</xmlerrmsg>
            <xmlhint>MCH3401 Cannot resolve to object NOPE</xmlhint>
          </error>
        </pgm>
      </xmlservice>`

    assert.throws(
      () => parseProgramXmlResponse(xmlOut, schema, 'MYLIB/NOPE'),
      (err: unknown) => {
        assert.ok(isOops(err))
        assert.equal(err.category, 'ProgrammerError')
        assert.match(err.message, /Program MYLIB\/NOPE did not run/)
        assert.match(err.message, /XML run pgm failed/)
        assert.match(err.message, /MCH3401/)
        return true
      },
    )
  })

  it('calls QXMLSERV.IPLUGR512K by default via CALL query and concatenates chunked result set rows', async () => {
    const calls: Array<{
      sql: string
      params?: unknown[]
    }> = []
    const conn = createMockConn({
      query: async (sql, params) => {
        calls.push({ sql, params })
        return makeResult([
          { OUT151: '<?xml version="1.0"?><xmlservice><pgm name="GET_ISK">' },
          {
            OUT151:
              '<parm io="both"><data var="mynt" type="3A"><![CDATA[ISK]]></data></parm></pgm></xmlservice>',
          },
        ]) as any
      },
    })

    const db = createConnection(conn, logger)
    const getIsk = db.defineProgram<{ mynt: string }, { mynt: string }>({
      programName: 'GET_ISK',
      paramsSchema: [{ name: 'mynt', size: 3 }],
    })

    const res = await getIsk({ mynt: 'Kr.' })
    assert.deepEqual(res, { mynt: 'ISK' })
    assert.equal(calls.length, 2)
    assert.equal(calls[0].sql, 'CALL QXMLSERV.IPLUGR512K(?, ?, ?)')
    assert.match(String(calls[0].params?.[0]), /^\/tmp\/node_ibmi_/)
    assert.equal(calls[0].params?.[1], '*sbmjob *cdata *call(3/kill)')
    assert.equal(calls[1].params?.[0], calls[0].params?.[0])
    assert.equal(calls[1].params?.[1], '*immed')

    // timeout <= 0 uses stateless *here mode without IPC cleanup
    calls.length = 0
    const resNoTimeout = await getIsk({ mynt: 'Kr.' }, 0)
    assert.deepEqual(resNoTimeout, { mynt: 'ISK' })
    assert.equal(calls.length, 1)
    assert.equal(calls[0].params?.[0], '*na')
    assert.equal(calls[0].params?.[1], '*here *cdata')
  })

  it('maps truncated XMLSERVICE *call(N/kill) response to OperationalError timeout', async () => {
    const conn = createMockConn({
      query: async () => makeResult([{ OUT151: '<xmlservice>' }]) as any,
    })

    const db = createConnection(conn, logger)
    const hang = db.pgm('DTQHANG', [{ name: 'strengur', size: 7 }], 'WTMEXC')

    await assert.rejects(
      () => hang({ strengur: 'abcd123' }, 3),
      (err: unknown) => {
        assert.ok(isOops(err))
        assert.equal(err.category, 'OperationalError')
        assert.match(err.message, /Program WTMEXC\/DTQHANG timed out after 3s/)
        return true
      },
    )
  })

  it('supports OUT-parameter XMLSERVICE procedures such as iPLUG512K', async () => {
    const conn = createMockConn({
      callProcedure: async (_catalog, schema, name, params) => {
        assert.equal(schema, 'XMLSERVICE')
        assert.equal(name, 'IPLUG512K')
        assert.equal(params?.length, 4)
        return makeResult([], {
          parameters: [
            '*na',
            '*here *cdata',
            params?.[2],
            '<xmlservice><pgm name="GET_ISK"><parm><data type="3A">EUR</data></parm></pgm></xmlservice>',
          ],
        }) as any
      },
    })

    const db = createConnection(conn, logger)
    const getIsk = db.defineProgram({
      programName: 'GET_ISK',
      paramsSchema: [{ name: 'mynt', size: 3 }],
      xmlserviceLibrary: 'xmlservice',
      xmlserviceProcedure: 'iPLUG512K',
    })

    const res = await getIsk({ mynt: 'EUR' })
    assert.deepEqual(res, { mynt: 'EUR' })
  })

  it('supports pgm() shorthand and rejects with oops-error on timeout', async () => {
    let closed = 0
    let cancelled = 0
    const conn = createMockConn({
      query: () =>
        new Promise((resolve) => {
          const t = setTimeout(() => resolve(makeResult([]) as any), 2000)
          t.unref()
        }),
    })
    conn.cancel = async () => {
      cancelled++
    }
    conn.close = async () => {
      closed++
    }
    const mockPool: OdbcPoolLike = {
      async connect() {
        return conn
      },
      async query() {
        return makeResult([]) as any
      },
      async close() {},
    }

    const db = createPoolConnection(mockPool, logger)
    const hang = db.pgm('DTQHANG', [{ name: 'strengur', size: 7 }], 'WTMEXC')

    await assert.rejects(
      () => hang({ strengur: 'abcd123' }, 0.05),
      (err: unknown) => {
        assert.ok(isOops(err))
        assert.equal(err.category, 'OperationalError')
        assert.match(err.message, /Program WTMEXC\/DTQHANG timed out/)
        return true
      },
    )
    assert.equal(cancelled, 1)
    assert.equal(closed, 0)
  })

  it('ends the hung server job on timeout when getJobName is available on a pooled connection', async () => {
    const endJobSqls: string[] = []
    let connectCount = 0
    const hungConn = createMockConn({
      query: () =>
        new Promise((resolve) => {
          const t = setTimeout(() => resolve(makeResult([]) as any), 2000)
          t.unref()
        }),
    })
    hungConn.getJobName = () => '123456/QUSER/QZDASOINIT'
    const killConn = createMockConn({
      query: async (sql) => {
        endJobSqls.push(sql)
        return makeResult([]) as any
      },
    })
    const mockPool: OdbcPoolLike = {
      async connect() {
        connectCount++
        return connectCount === 1 ? hungConn : killConn
      },
      async query() {
        return makeResult([]) as any
      },
      async close() {},
    }

    const db = createPoolConnection(mockPool, logger)
    const hang = db.pgm('DTQHANG', [{ name: 'strengur', size: 7 }], 'WTMEXC')

    await assert.rejects(
      () => hang({ strengur: 'abcd123' }, 0.05),
      (err: unknown) => {
        assert.ok(isOops(err))
        assert.equal(err.category, 'OperationalError')
        assert.match(err.message, /Program WTMEXC\/DTQHANG timed out/)
        return true
      },
    )
    assert.deepEqual(endJobSqls, [
      "CALL QSYS2.QCMDEXC('ENDJOB JOB(123456/QUSER/QZDASOINIT) OPTION(*IMMED)')",
    ])
  })

  it('passes native query timeout option and maps ODBC HYT00 timeout to OperationalError', async () => {
    const seenOptions: unknown[] = []
    const conn = createMockConn({
      query: async (_sql, _params, options) => {
        seenOptions.push(options)
        throw Object.assign(new Error('ODBC error'), {
          odbcErrors: [
            {
              state: 'HYT00',
              code: 0,
              message: '[IBM][System i Access ODBC Driver]Timeout expired.',
            },
          ],
        })
      },
    })

    const db = createConnection(conn, logger)
    const hang = db.pgm('DTQHANG', [{ name: 'strengur', size: 7 }], 'WTMEXC')

    await assert.rejects(
      () => hang({ strengur: 'abcd123' }, 3),
      (err: unknown) => {
        assert.ok(isOops(err))
        assert.equal(err.category, 'OperationalError')
        assert.match(err.message, /Program WTMEXC\/DTQHANG timed out after 3s/)
        return true
      },
    )
    assert.deepEqual(seenOptions[0], { timeout: 6 })
  })
})
