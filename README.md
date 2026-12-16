# node-ibmi

IBM i client for Node.js — a Java-free alternative to `node-jt400` built on top of `odbc` and the IBM i Access ODBC Driver.

## Requirements

- Node.js `^22.22.2 || ^24.15.0 || >=26.0.0`
- `unixODBC` (macOS / Linux) or Windows ODBC Driver Manager
- **IBM i Access Client Solutions (ACS) ODBC Driver** installed on the host

## Setup

### 1. Install `unixODBC`

Install `unixODBC` **before** installing the IBM i Access driver so the driver installer can automatically register itself with `odbcinst`.

- **macOS (Homebrew):**

  ```bash
  brew install unixodbc
  ```

- **Debian / Ubuntu:**

  ```bash
  sudo apt-get install unixodbc unixodbc-dev
  ```

- **RHEL / Fedora:**

  ```bash
  sudo dnf install unixODBC unixODBC-devel
  ```

### 2. Install the IBM i Access ODBC Driver

- **macOS:**

  Install the IBM i Access Client Solutions package included in `deps/`:

  ```bash
  sudo installer -pkg deps/ibm-iaccess-1.1.0.29.pkg -target /
  ```

  (Or open `deps/ibm-iaccess-1.1.0.29.pkg` in Finder and follow the installer.)

- **Linux / Windows:**

  Download and install the IBM i Access Client Solutions Application Package for your platform from IBM.

### 3. Verify & Install Dependencies

Confirm the driver is registered with `unixODBC`:

```bash
odbcinst -q -d
```

You should see `IBM i Access ODBC Driver` in the output. Then install the Node.js dependencies:

```bash
npm install
```

## Usage

```ts
import { pool, connect } from 'node-ibmi'

const db = pool({
  host: process.env.AS400_HOST,
  user: process.env.AS400_USERNAME,
  password: process.env.AS400_PASSWORD,
  naming: 'system',
  libraries: ['MYLIB'],
})

const rows = await db.query<{ ID: number; NAME: string }>(
  'SELECT ID, NAME FROM MYTABLE WHERE ID = ?',
  [1],
)

await db.transaction(async (tx) => {
  await tx.update('UPDATE MYTABLE SET NAME = ? WHERE ID = ?', ['Alice', 1])
})

await db.close()
```

## Data Types & Differences from `node-jt400`

Because `node-ibmi` talks to DB2 over `odbc` rather than JDBC's `ResultSet.getString()`, some column return types are native JavaScript / Node.js values instead of strings:

| DB2 SQL Type | `node-jt400` return type | `node-ibmi` return type | Notes |
| --- | --- | --- | --- |
| `BLOB` / `BINARY` / `VARBINARY` | Base64 `string` | `Buffer` | `node-ibmi` converts `node-odbc`'s `ArrayBuffer` into a Node.js `Buffer` (matching the in-memory SQLite connection). Parameters accept `Buffer`, `{ type: 'BLOB', value: Buffer }`, or `{ type: 'BLOB', value: base64String }`. |
| `DECIMAL` / `NUMERIC` / `REAL` / `FLOAT` / `DOUBLE` | `string` | `number` | `node-odbc` parses `DECIMAL`/`NUMERIC` to JS `number` (IEEE 754 double, ~15–17 significant digits). For columns needing exact precision beyond `Number.MAX_SAFE_INTEGER`, cast to `VARCHAR` in SQL (e.g. `CAST(col AS VARCHAR(40))`). |
| `INTEGER` / `SMALLINT` | `string` | `number` | Returned as native JS `number`. |
| `BIGINT` | `string` | `bigint` | Returned as JS `bigint` (note `JSON.stringify` does not serialize `bigint` by default). `bigint` parameters are sent as strings. |
| `DATE` | `string` (`YYYY-MM-DD`) | `string` (`YYYY-MM-DD`) | Identical ISO date string format. |
| `TIMESTAMP` | `string` (`YYYY-MM-DD HH:mm:ss.ffffff`) | `string` (`YYYY-MM-DD HH:mm:ss.ffffff`) | Identical timestamp string format. |
| `CHAR` / `VARCHAR` / `CLOB` | `string` | `string` | With default `trim: true`, `node-ibmi` trims trailing whitespace only (`trimEnd()`) to strip fixed-width `CHAR` padding while preserving leading spaces; `node-jt400` trimmed both ends (`String.trim()`). |

### `Date` Parameter Handling

Matching `node-jt400`, JavaScript `Date` parameters are formatted in **UTC** as `YYYY-MM-DD HH:mm:ss.sss` (`date.toISOString().replace('T', ' ').replace('Z', '')`).

- Because formatting uses UTC, local-time constructors like `new Date(2014, 0, 15)` will shift by the host's UTC offset when running outside UTC (e.g. `'2014-01-14 23:00:00.000'` in UTC+1). Prefer `new Date(Date.UTC(2014, 0, 15))` or ISO strings with an explicit timezone when passing `Date` objects to `TIMESTAMP` columns.
- For `DATE` columns, pass ISO date strings (`'YYYY-MM-DD'`) directly, since ODBC `DATE` parameters may reject full timestamp strings that JT400 JDBC accepted.

## Scripts

- `npm run build` — build ESM output (`dist`)
- `npm test` — run unit tests
- `npm run integration-test` — run integration tests against a live IBM i (`AS400_HOST`, `AS400_USERNAME`, `AS400_PASSWORD`)
- `npm run lint` / `npm run format-verify` — lint and formatting checks
- `npm run ci` — full verification pipeline
