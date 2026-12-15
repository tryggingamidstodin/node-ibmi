# node-db2-odbc

IBM i / DB2 ODBC client for Node.js — a Java-free alternative to `node-jt400` built on top of `odbc` and the IBM i Access ODBC Driver.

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
import { pool, connect } from 'node-db2-odbc'

const db = await pool({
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

## Scripts

- `npm run build` — build ESM output (`dist`)
- `npm test` — run unit tests
- `npm run integration-test` — run integration tests against a live IBM i (`AS400_HOST`, `AS400_USERNAME`, `AS400_PASSWORD`)
- `npm run lint` / `npm run format-verify` — lint and formatting checks
- `npm run ci` — full verification pipeline
