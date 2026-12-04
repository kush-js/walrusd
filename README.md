# walrusd

walrusd ("Write-Ahead Log in object storage") is a horizontally scalable,
multi-tenant SQLite runtime with one logical database per user. Cheap
object storage (Wasabi, Backblaze B2, Sliplane, or any S3-compatible store
— no conditional writes needed) is the durable database; Redis/Valkey
holds the write leases; API processes are disposable compute running an
embedded runtime.

- Any API instance can serve any request for any user — no writer fleet, no
  routing layer, no sticky sessions.
- Writes are acknowledged only after the Redis/Valkey lease selects the
  staged LTX and its committed manifest is visible in object storage.
- Reads see only remote-committed state, through Litestream's VFS, with no
  local hydration.
- Go core (CGO), exposed to Node.js and Bun through one Node-API addon
  (`@walrusd/db`) over a narrow C ABI.

See [docs/specs.md](docs/specs.md) for the design and invariants and
[docs/usage.md](docs/usage.md) for the full guide (Go core, `@walrusd/db`,
C ABI, error model, provider conformance, configuration).

## Installing (Node.js / Bun)

```sh
npm install @walrusd/db
```

```ts
import { WalrusdDatabase } from "@walrusd/db";

const db = new WalrusdDatabase({ owner: "my-api-instance" });
const database = {
  database_id: "users/user_1",
  storage: { provider: "file", file_root: "/tmp/walrusd-example" },
  credentials: {},
};

await db.write({
  database,
  idempotencyKey: "set-greeting",
  statements: [{ sql: "CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT)" }],
});

await db.write({
  database,
  idempotencyKey: "greeting",
  statements: [{ sql: "INSERT INTO kv VALUES ('greeting', 'hello')" }],
});

const { rows } = await db.read({
  database,
  sql: "SELECT v FROM kv WHERE k = 'greeting'",
});

console.log(rows[0].v);
await db.close();
```

The published package includes the prebuilt addon and Go shared library for
`linux-x64` and `linux-arm64`. Both files must be present for the host
platform. Unsupported platforms must build from source with Go and CGO
enabled.

## How it fits together

```mermaid
flowchart LR
    subgraph API["API process (disposable compute)"]
        direction TB
        JS["Your code\n(Node.js / Bun / Go)"] --> RT["walrusd runtime"]
        RT --> LF["Litestream VFS (CGO)"]
    end

    subgraph RED["Redis / Valkey (leases)"]
        direction TB
        L["lease key\n(CAS serialized)"]
    end

    subgraph OS["Object storage (S3)"]
        direction TB
        R["replica/\n(LTX segments + committed manifests)"]
    end

    LF -- "read: no lease,\nremote-committed state" --> R
    LF -- "write: one LTX\nflush per transaction" --> R
    RT -- "CAS acquire/release\n(Lua compare-and-swap)" --> L

    API2["Any other API instance"] -.-> OS
```

Any instance can serve any request — there is no routing layer. Mutual
exclusion comes from the lease object, not from where a request lands.

### Write path

The acknowledgment means both the LTX segment and its commit marker are
durable in object storage:

```mermaid
sequenceDiagram
    participant C as Your code
    participant R as Runtime
    participant L as lease key (Redis CAS)
    participant V as Litestream VFS
    participant O as replica/ (LTX)

    C->>R: WithWrite(descriptor, idempotencyKey, fn)
    R->>L: acquire (SET NX / Lua CAS)
    L-->>R: lease held
    R->>V: open write-mode session
    C->>V: SQL transaction (fn)
    V->>O: stage immutable LTX
    R->>O: stage manifest
    R->>L: select manifest (Lua CAS)
    R->>O: publish committed marker
    R->>L: release (Lua CAS)
    R-->>C: ack + TXID
    Note over C,O: crash anywhere? retry with the same<br/>idempotency key — the result is deduplicated
    Note over R,O: a background worker compacts the chain<br/>under a separate lease, outside the write
```

## Quick start (Bun)

Build the native pieces once:

```sh
# Go core as a shared library (requires Go with CGO)
go build -buildmode=c-shared -tags vfs -trimpath -ldflags="-s -w" -o bindings/node/lib/libwalrusd.dylib ./bindings/c/lib

# Node-API addon (requires node + node-gyp)
cd bindings/node/native && npx node-gyp rebuild && cd ../../..
```

Litestream's VFS is behind the `vfs` build tag, so Go builds, tests, and
vet runs without `-tags vfs` fail. The package's `test` script invokes Bun,
so Bun is required to run `npm test`.

Write and read a database:

```ts
import { WalrusdDatabase } from "./bindings/node/src/index";

const db = new WalrusdDatabase({ owner: "my-api-instance" });

// The descriptor is issued by your control plane — never by end users.
const d = {
  database_id: "users/user_1",   // your ID; objects land at <root_prefix>/users/user_1/
  storage: { provider: "file", file_root: "/tmp/walrusd-quickstart" },
  credentials: {},
};

// One write = one batch = one transaction = one lease = one confirmed flush.
await db.write({
  database: d,
  idempotencyKey: "schema",
  statements: [{ sql: "CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT)" }],
});

const { txid } = await db.write({
  database: d,
  idempotencyKey: "set-greeting",   // retrying this key is safe: deduplicated
  statements: [{ sql: "INSERT OR REPLACE INTO kv (k, v) VALUES ('greeting', 'hello from walrusd')" }],
});
console.log("durable at txid", txid);

// Reads see only flushed, remote-committed state.
const { rows } = await db.read({ database: d, sql: "SELECT v FROM kv WHERE k = 'greeting'" });
console.log("read:", rows[0].v);

await db.close();
```

Run it:

```sh
bun run quickstart.ts
# durable at txid 0000000000000002
# read: hello from walrusd
```

For production, swap `provider: "file"` for `"s3"` with your bucket
endpoint and org-scoped credentials, and pass `redisAddress` (plus
optional `redisPassword`/`redisDB`) so all instances share leases. The S3
signing region comes from the profile's `region`, else `AWS_REGION`, else
`AWS_DEFAULT_REGION`. `provider: "memory"` runs the same write/flush/read
path fully in-process for unit tests, with no object storage or network.
The same code runs unchanged on Node.js.
For read-after-write across processes, pass the returned `txid` as
`minTxid` on a subsequent `read`.

**Upgrading an existing deployment:** stop all old writers before starting
this version. Existing replicas are readable and migrate on the first new
write. After migration, old runtimes do not understand new segments; do not
roll back to them. Redis/Valkey must retain its publication state across
restarts and failover.
An executable conformance suite for Bun lives in
`bindings/bun/walrusd.test.ts` (`bun test bindings/bun/walrusd.test.ts` after
pointing `WALRUSD_TEST_FILE_ROOT` at a temp dir).

## Repository layout

| Path | Contents |
| --- | --- |
| `identity/` | Canonical database IDs and object-key layout |
| `lease/` | Redis/Valkey + memory lease stores, CAS acquire/release, expiry takeover, single-flight |
| `litestream/` | Bridge to Litestream's CGO VFS: replica clients, flush barrier |
| `runtime/` | `WithRead`/`WithWrite`: lease → transaction → flush → release, idempotency |
| `walrusderr/` | Classified `DB_*` error model |
| `bindings/c/` | Narrow C ABI over the core (JSON envelopes) |
| `bindings/node/` | Node-API addon + `@walrusd/db` TypeScript wrapper |
