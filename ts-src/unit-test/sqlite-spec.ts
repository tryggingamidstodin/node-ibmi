import assert from 'node:assert/strict'
import { once } from 'node:events'
import { Readable } from 'node:stream'
import { pipeline } from 'node:stream/promises'
import { after, afterEach, beforeEach, describe, it } from 'node:test'
import { isOops } from 'oops-error'
import { parseJsonArray, useInMemoryDb } from '../index.js'

const db = useInMemoryDb()

describe('sqlite in memory', () => {
  beforeEach(async () => {
    await db.update(
      'CREATE TABLE testtbl (ID INTEGER PRIMARY KEY AUTOINCREMENT, NAME VARCHAR(300), START DATE, STAMP TIMESTAMP)',
    )
    await db.update("INSERT INTO testtbl (NAME) VALUES ('Foo bar baz')")
  })

  afterEach(async () => {
    await db.update('DROP TABLE testtbl')
  })

  after(async () => {
    await db.close()
    await db.close()
  })

  describe('query', () => {
    it('should be in memory', () => {
      assert.strictEqual(db.isInMemory(), true)
    })

    it('should isolate separate in-memory instances', async () => {
      const other = useInMemoryDb()
      try {
        await assert.rejects(() => other.query('SELECT * FROM testtbl'))
      } finally {
        await other.close()
      }
    })

    it('should select from testtbl', async () => {
      const res = await db.query<any>('SELECT * FROM testtbl')
      assert.strictEqual(res.length, 1)
      assert.strictEqual(res[0].ID, 1)
      assert.strictEqual(res[0].NAME, 'Foo bar baz')
    })

    it('should use column alias when selecting', async () => {
      const res = await db.query<any>('SELECT ID, NAME MYNAME FROM testtbl')
      assert.ok('MYNAME' in res[0])
      assert.strictEqual(res[0].MYNAME, 'Foo bar baz')
    })

    it('should trim trailing whitespace by default and respect trim: false', async () => {
      await db.update('INSERT INTO testtbl (NAME) VALUES (?)', ['padded   '])
      const trimmed = await db.query<any>(
        'SELECT NAME FROM testtbl WHERE ID = 2',
      )
      assert.strictEqual(trimmed[0].NAME, 'padded')

      const untrimmed = await db.query<any>(
        'SELECT NAME FROM testtbl WHERE ID = 2',
        [],
        { trim: false },
      )
      assert.strictEqual(untrimmed[0].NAME, 'padded   ')
    })

    it('should round-trip BLOB buffers', async () => {
      await db.update('CREATE TABLE blobtbl (DATA BLOB)')
      try {
        const payload = Buffer.from([0x01, 0x02, 0x03, 0xff])
        await db.update('INSERT INTO blobtbl (DATA) VALUES (?)', [
          { type: 'BLOB', value: payload },
        ])
        const rows = await db.query<{ DATA: Buffer }>(
          'SELECT DATA FROM blobtbl',
        )
        assert.ok(Buffer.isBuffer(rows[0].DATA))
        assert.deepStrictEqual(rows[0].DATA, payload)
      } finally {
        await db.update('DROP TABLE blobtbl')
      }
    })

    it('should query as stream', async () => {
      const stream = db.createReadStream('SELECT * FROM testtbl')
      const data: any[] = []
      await pipeline(stream, parseJsonArray(), async (rows) => {
        for await (const row of rows) {
          data.push(row)
        }
      })
      assert.strictEqual(data.length, 1)
      assert.strictEqual(data[0].NAME, 'Foo bar baz')
    })

    it('should emit empty JSON array for empty createReadStream result', async () => {
      const stream = db.createReadStream('SELECT * FROM testtbl WHERE 1 = 0')
      let text = ''
      for await (const chunk of stream) {
        text += chunk.toString()
      }
      assert.strictEqual(text, '[]')
      assert.deepStrictEqual(JSON.parse(text), [])
    })

    it('should fail createReadStream with oops error', async () => {
      const sql = 'SELECT * FROM testtbl'
      const params = ['a']
      const stream = db.createReadStream(sql, params)
      stream.resume()

      const [err] = await once(stream, 'error')
      assert.ok(isOops(err))
      assert.strictEqual(err.context?.sql, sql)
      assert.deepStrictEqual(err.context?.params, params)
      assert.strictEqual(err.category, 'ProgrammerError')
    })
  })

  describe('insert', () => {
    it('should insert and return id', async () => {
      const res = await db.insertAndGetId(
        'INSERT INTO testtbl (NAME) VALUES (?)',
        ['foo'],
      )
      assert.strictEqual(res, 2)
    })

    it('should insert list', async () => {
      const res = await db.insertList('testtbl', 'ID', [
        { NAME: 'foo' },
        { NAME: 'bar' },
      ])

      assert.deepStrictEqual(res, [2, 3])

      const select = await db.query('SELECT * FROM testtbl')
      assert.strictEqual(select.length, 3)
    })

    it('should accept interface-typed rows', async () => {
      interface Row {
        NAME: string
        STAMP: Date
      }
      const rows: Row[] = [{ NAME: 'iface', STAMP: new Date() }]
      const ids = await db.insertList('testtbl', 'ID', rows)
      assert.deepStrictEqual(ids, [2])
    })

    it('should reject rows with invalid property types', async () => {
      interface BadRow {
        NAME: { nested: true }
      }
      const rows: BadRow[] = []
      // @ts-expect-error property type is not a valid Param
      await db.insertList('testtbl', 'ID', rows)
    })

    it('should insert date and timestamp', async () => {
      const ids = await db.insertList('testtbl', 'ID', [
        {
          START: new Date().toISOString().slice(0, 10),
          STAMP: new Date(),
        },
      ])

      assert.deepStrictEqual(ids, [2])
    })

    it('should create write stream', async () => {
      let c = 97
      const dataStream = new Readable({
        objectMode: true,
        read() {
          if (c > 'z'.charCodeAt(0)) {
            this.push(null)
            return
          }
          this.push([String.fromCharCode(c++)])
        },
      })

      const ws = db.createWriteStream('INSERT INTO testtbl (NAME) VALUES (?)', {
        bufferSize: 10,
      })
      await pipeline(dataStream, ws)

      const res = await db.query('SELECT NAME FROM testtbl')
      assert.strictEqual(res.length, 27)
    })
  })

  describe('batch update', () => {
    it('should insert batch', async () => {
      const res = await db.batchUpdate(
        'INSERT INTO testtbl (NAME, START) VALUES (?, ?)',
        [
          ['foo', '2015-01-02'],
          ['bar', '2015-03-04'],
        ],
      )

      assert.deepStrictEqual(res, [1, 1])
    })

    it('should fail insert batch with oops-error', async () => {
      const sql = 'INSERT INTO testtbl (NAME, START) VALUES (?, ?)'
      const params = [
        ['foo', '2015-01-02'],
        ['bar', '2015-03-04'],
        ['a', 'b', 'c', 'd'],
      ]

      await assert.rejects(
        () => db.batchUpdate(sql, params),
        (error: unknown) => {
          assert.ok(isOops(error))
          assert.strictEqual(error.context?.sql, sql)
          assert.deepStrictEqual(error.context?.params, params)
          assert.strictEqual(error.category, 'ProgrammerError')
          return true
        },
      )
    })
  })

  describe('pgm call mock', () => {
    let callFoo: (input: any) => Promise<any>
    let input: { bar: string; baz: number }

    beforeEach(() => {
      callFoo = db.defineProgram({
        programName: 'foo',
        paramsSchema: [
          { name: 'bar', size: 10 },
          { name: 'baz', size: 9, decimals: 2 },
        ],
      })

      input = { bar: 'a', baz: 10 }
    })

    it('should return input by default', async () => {
      const res = await callFoo(input)
      assert.deepStrictEqual(res, input)
    })

    it('should register sync and async mocks and support pgm() shorthand', async () => {
      const chained = db.mockPgm('foo', (inp) => {
        inp.baz = 20
        return inp
      })
      assert.strictEqual(chained, db)

      const res = await callFoo(input)
      assert.strictEqual(res.baz, 20)

      db.mockPgm('bar', async (inp) => ({ ...inp, async: true }))
      const callBar = db.pgm('bar', [{ name: 'bar', size: 10 }])
      assert.deepStrictEqual(await callBar({ bar: 'x' }), {
        bar: 'x',
        async: true,
      })
    })
  })

  describe('mock ifs', () => {
    it('should return default stub values', async () => {
      const ifs = db.ifs()
      assert.deepStrictEqual(await ifs.fileMetadata('/foo/bar.txt'), {
        exists: false,
        length: 0,
      })
      assert.deepStrictEqual(await ifs.listFiles('/foo'), [])
      assert.strictEqual(await ifs.deleteFile('/foo/bar.txt'), false)
      assert.strictEqual(await ifs.moveFile('/a', '/b'), false)
    })
  })

  describe('execute', () => {
    it('should get metadata immediately after execute()', async () => {
      const statement = await db.execute('SELECT * FROM testtbl')
      try {
        assert.strictEqual(statement.isQuery(), true)
        const metadata = await statement.metadata()
        assert.deepStrictEqual(metadata, [
          {
            name: 'ID',
            typeName: 'INTEGER',
            precision: 10,
            scale: 0,
          },
          {
            name: 'NAME',
            typeName: 'VARCHAR',
            precision: 300,
            scale: 0,
          },
          {
            name: 'START',
            typeName: 'DATE',
            precision: 10,
            scale: 0,
          },
          {
            name: 'STAMP',
            typeName: 'TIMESTAMP',
            precision: 26,
            scale: 6,
          },
        ])
      } finally {
        await statement.close()
      }
    })

    it('should get result as array of tuples', async () => {
      const statement = await db.execute('SELECT * FROM testtbl')
      assert.strictEqual(statement.isQuery(), true)
      const data = await statement.asArray()

      assert.deepStrictEqual(data, [[1, 'Foo bar baz', null, null]])
    })

    it('should get result as stream of JSON tuple chunks', async () => {
      const statement = await db.execute('SELECT * FROM testtbl')
      assert.strictEqual(statement.isQuery(), true)
      let text = ''
      for await (const chunk of statement.asStream()) {
        text += chunk.toString()
      }
      assert.strictEqual(text, '[[1,"Foo bar baz",null,null]]')
    })

    it('should get result as object stream', async () => {
      const statement = await db.execute('SELECT * FROM testtbl')
      const stream = await statement.asObjectStream()
      const data: unknown[] = []
      for await (const row of stream) {
        data.push(row)
      }
      assert.deepStrictEqual(data, [
        { ID: 1, NAME: 'Foo bar baz', START: null, STAMP: null },
      ])
    })

    it('should get result as iterable of tuples', async () => {
      const statement = await db.execute('SELECT * FROM testtbl')
      const rows = statement.asIterable()
      let count = 0
      for await (const row of rows) {
        count++
        assert.deepStrictEqual(row, [1, 'Foo bar baz', null, null])
      }
      assert.strictEqual(count, 1)
    })

    it('should get update count for non-query statement', async () => {
      const statement = await db.execute('UPDATE testtbl SET NAME = ?', [
        'testing',
      ])
      assert.strictEqual(statement.isQuery(), false)
      const updated = await statement.updated()
      assert.strictEqual(updated, 1)

      const rows = await db.query<{ NAME: string }>('SELECT NAME FROM testtbl')
      assert.strictEqual(rows[0].NAME, 'testing')
    })

    it('should stream many rows across multiple chunks', async () => {
      await db.batchUpdate(
        'INSERT INTO testtbl (NAME) VALUES (?)',
        Array.from({ length: 109 }, (_, i) => ['n' + (i + 1)]),
      )
      const statement = await db.execute(
        'SELECT NAME FROM testtbl ORDER BY ID',
        [],
        { fetchSize: 10 },
      )
      const res: any[] = []
      await pipeline(statement.asStream(), parseJsonArray(), async (rows) => {
        for await (const row of rows) {
          res.push(row)
        }
      })
      assert.strictEqual(res.length, 110)
      res.forEach((row, index) => {
        if (index > 0) {
          assert.strictEqual(row[0], 'n' + index)
        }
      })
    })

    it('should stream multiple chunks with fetchSize and support early close', async () => {
      await db.batchUpdate(
        'INSERT INTO testtbl (NAME) VALUES (?)',
        Array.from({ length: 39 }, (_, i) => ['n' + (i + 1)]),
      )
      const statement = await db.execute(
        'SELECT NAME FROM testtbl ORDER BY ID',
        [],
        { fetchSize: 10 },
      )
      const res: any[] = []
      for await (const row of statement.asIterable()) {
        res.push(row)
        if (res.length >= 10) {
          await statement.close()
          break
        }
      }
      assert.strictEqual(res.length, 10)
    })

    it('should close statement stream early with bufferSize option', async () => {
      await db.batchUpdate(
        'INSERT INTO testtbl (NAME) VALUES (?)',
        Array.from({ length: 39 }, (_, i) => ['n' + (i + 1)]),
      )
      const res: any[] = []
      const statement = await db.execute('SELECT NAME FROM testtbl ORDER BY ID')
      const stream = statement
        .asStream({ bufferSize: 10 })
        .pipe(parseJsonArray())

      stream.on('data', (row) => {
        res.push(row)
        if (res.length >= 10) {
          void statement.close()
        }
      })

      await once(stream, 'end')
      assert.ok(res.length < 21)
    })
  })

  describe('metadata', () => {
    it('should return table metadata as stream', async () => {
      const stream = db.getTablesAsStream({ schema: 'main' })
      const tables: unknown[] = []
      for await (const table of stream) {
        tables.push(table)
      }
      assert.deepStrictEqual(tables, [
        {
          schema: 'main',
          table: 'testtbl',
          remarks: '',
        },
      ])
    })

    it('should filter tables by LIKE pattern and include views while excluding sqlite internal tables', async () => {
      await db.update('CREATE TABLE other_tbl (A INT)')
      await db.update('CREATE VIEW test_view AS SELECT ID FROM testtbl')
      try {
        const allTables: any[] = []
        for await (const table of db.getTablesAsStream()) {
          allTables.push(table)
        }
        assert.deepStrictEqual(
          allTables.map((t) => t.table),
          ['other_tbl', 'test_view', 'testtbl'],
        )

        const filtered: any[] = []
        for await (const table of db.getTablesAsStream({ table: 'test%' })) {
          filtered.push(table)
        }
        assert.deepStrictEqual(
          filtered.map((t) => t.table),
          ['test_view', 'testtbl'],
        )

        const wrongSchema: any[] = []
        for await (const table of db.getTablesAsStream({ schema: 'OTHER' })) {
          wrongSchema.push(table)
        }
        assert.deepStrictEqual(wrongSchema, [])
      } finally {
        await db.update('DROP VIEW test_view')
        await db.update('DROP TABLE other_tbl')
      }
    })

    it('should support early destroy() and close() on getTablesAsStream', async () => {
      const s1 = db.getTablesAsStream({ schema: 'main' })
      s1.destroy()
      await once(s1, 'close')

      const s2 = db.getTablesAsStream({ schema: 'main' }) as any
      s2.close()
      s2.resume()
      await once(s2, 'end')

      // Connection remains usable after stream cleanup
      const rows = await db.query('SELECT COUNT(*) AS CNT FROM testtbl')
      assert.strictEqual(rows.length, 1)
    })

    it('should return columns', async () => {
      const res = await db.getColumns({
        schema: 'main',
        table: 'testtbl',
      })

      assert.deepStrictEqual(res, [
        {
          name: 'ID',
          typeName: 'INTEGER',
          precision: 10,
          scale: 0,
        },
        {
          name: 'NAME',
          typeName: 'VARCHAR',
          precision: 300,
          scale: 0,
        },
        {
          name: 'START',
          typeName: 'DATE',
          precision: 10,
          scale: 0,
        },
        {
          name: 'STAMP',
          typeName: 'TIMESTAMP',
          precision: 26,
          scale: 6,
        },
      ])
    })

    it('should filter columns by LIKE pattern', async () => {
      const res = await db.getColumns({
        table: 'testtbl',
        columns: 'ST%',
      })
      assert.deepStrictEqual(
        res.map((c) => c.name),
        ['START', 'STAMP'],
      )
    })

    it('should return primary key', async () => {
      const res = await db.getPrimaryKeys({
        table: 'testtbl',
      })

      assert.deepStrictEqual(res, [{ name: 'ID' }])
    })

    it('should return composite primary keys ordered by ordinal position', async () => {
      await db.update(
        'CREATE TABLE comp_pk (A INT, B INT, C TEXT, PRIMARY KEY (B, A))',
      )
      try {
        const res = await db.getPrimaryKeys({
          schema: 'main',
          table: 'comp_pk',
        })
        assert.deepStrictEqual(res, [{ name: 'B' }, { name: 'A' }])
      } finally {
        await db.update('DROP TABLE comp_pk')
      }
    })
  })

  describe('transaction', () => {
    it('should commit', async () => {
      let rowId = 0
      await db.transaction(async (transaction) => {
        rowId = await transaction.insertAndGetId(
          "INSERT INTO testtbl (NAME) VALUES ('Transaction 1')",
        )
        await transaction.update(
          "UPDATE testtbl SET NAME = 'Transaction 2' WHERE ID = ?",
          [rowId],
        )
      })
      const res = await db.query<any>('SELECT NAME FROM testtbl WHERE ID = ?', [
        rowId,
      ])
      assert.strictEqual(res[0].NAME, 'Transaction 2')
    })

    it('should rollback', async () => {
      const fakeError = new Error('fake error')
      let rowId = 0
      await assert.rejects(
        () =>
          db.transaction(async (transaction) => {
            rowId = await transaction.insertAndGetId(
              "INSERT INTO testtbl (NAME) VALUES ('Transaction 1')",
            )
            throw fakeError
          }),
        (err) => err === fakeError,
      )
      const res = await db.query('SELECT NAME FROM testtbl WHERE ID = ?', [
        rowId,
      ])
      assert.strictEqual(res.length, 0)
    })

    it('should support batchUpdate and insertList inside a transaction', async () => {
      const { counts, ids } = await db.transaction(async (transaction) => {
        const counts = await transaction.batchUpdate(
          'INSERT INTO testtbl (NAME) VALUES (?)',
          [['Foo'], ['Bar']],
        )
        const ids = await transaction.insertList('testtbl', 'ID', [
          { NAME: 'Baz' },
        ])
        return { counts, ids }
      })
      assert.deepStrictEqual(counts, [1, 1])
      assert.deepStrictEqual(ids, [4])
    })

    it('should report isInMemory() as true inside a transaction', async () => {
      const inMemory = await db.transaction(async (transaction) =>
        transaction.isInMemory(),
      )
      assert.strictEqual(inMemory, true)
    })
  })

  describe('unsupported operations', () => {
    it('should fail createDataQ and createKeyedDataQ with a clear error', () => {
      assert.throws(
        () => db.createDataQ({ name: 'SDQP1' }),
        /Data queues are not supported by the in-memory database/,
      )
      assert.throws(
        () => db.createKeyedDataQ({ name: 'SDQP1' }),
        /Data queues are not supported by the in-memory database/,
      )
    })

    it('should fail openMessageFile and openMessageQ with a clear error', async () => {
      await assert.rejects(
        () => db.openMessageFile({ path: '/QSYS.LIB/QCPFMSG.MSGF' }),
        /Message files are not supported by the in-memory database/,
      )
      await assert.rejects(
        () => db.openMessageQ({ name: 'QSYSOPR' }),
        /Message queues are not supported by the in-memory database/,
      )
    })

    it('should fail callProcedure with oops-error', async () => {
      await assert.rejects(
        () => db.callProcedure('MYLIB', 'MYPROC', ['a']),
        (err: unknown) => {
          assert.ok(isOops(err))
          assert.match(
            err.message,
            /Stored procedures are not supported by the in-memory database/,
          )
          return true
        },
      )
    })
  })
})
