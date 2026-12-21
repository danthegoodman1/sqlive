# Cached chat with encrypted snapshots

Start here when **gateways are trusted and the shared store is not**.
Clients use the [normal typed chat API](../app.ts). A gateway can read a
snapshot, answer a query and subscribe a WebSocket while SQLite sleeps.
Only encrypted objects go to the file store, S3 or a shared KV store.

After [setup](../README.md#setup), run this [standalone demo](main.ts)
from the repository root. It uses a temporary directory and fresh keys.

```sh
npm --prefix packages run example:cache
```

Expect two worker starts. The initial query starts SQLite once. Subscribing
uses the cached result while SQLite sleeps. Both posts and the single
matching refresh share the second worker.

## Request sequence

```mermaid
sequenceDiagram
    accTitle: Trusted gateway with encrypted storage
    accDescr: The first query populates an encrypted cache. Subscribing hits memory. Two writes share one worker and only the second updates the room.
    participant C as Chat client
    participant G as Gateway
    participant S as Shared store
    participant H as Hypervisor
    participant W as SQLite worker
    C->>G: Read room 7
    G->>S: GET by opaque name
    S-->>G: Miss
    G->>H: Evaluate room 7
    H->>W: Wake 1 · query
    W-->>H: Rows, read set and version
    H-->>G: Snapshot
    G-->>C: Empty list
    G-)S: Encrypt and PUT in background
    Note over W: Asleep
    C->>G: Subscribe to room 7
    G-->>C: Rows from memory
    C->>G: Post to room 8
    G->>H: Forward post
    H->>W: Wake 2 · commit
    W-->>H: Receipt and changes
    H-->>G: Receipt
    G-->>C: Success
    H-)G: Ordered commit · no match
    C->>G: Post to room 7
    G->>H: Forward post
    H->>W: Reuse worker · commit
    W-->>H: Receipt and changes
    H-->>G: Receipt
    G-->>C: Success
    H-)G: Ordered commit · room 7 matches
    G->>H: Refresh room 7
    H->>W: Reuse worker · query
    W-->>H: Updated snapshot
    H-->>G: Updated snapshot
    G-->>C: WebSocket update
    G-)S: Encrypt and PUT in background
```

## What the gateway keeps

The [gateway](gateway.ts) shares one decoded page and one native read set
per active query. It drops the entry when the last listener leaves and
keeps up to 128 one-off reads. A new gateway decrypts one object on demand
and replays commits since its version. A bad object, replay gap or matching
change requires fresh SQL. Boot and writes require no snapshot GETs.

The [hypervisor](hypervisor.ts) combines concurrent refreshes. It returns
a successful post after SQLite commits, then publishes to [ordered fanout](fanout.ts)
and schedules uploads independently. Both run in the gateway process here.
One recovery marker stays pending from the first write in a burst until
the worker sleeps and publication catches up. After an interrupted burst
the hypervisor checks SQLite's version once. Reads are eventually consistent.

## What the store sees

The [gateway adapter](store.ts) encrypts the entire snapshot with AES-256-GCM,
including rows, read set, generation, key and version. The authenticated
filename is a keyed digest of the [query identity](key.ts), which covers
the operation, exact SQL and validated positional arguments. For example,
`{ room: 7 }` and `{ room: 7, limit: 50 }` share an object. Changing the SQL
or limit changes its name. The store sees names, lengths and access patterns.

Use separate keys per tenant, database generation and authorization scope.
Protect gateway memory, logs, crash dumps and the commit stream.
[Gateway encryption across a restart](../encrypted/README.md) shows a
fresh gateway reading and decrypting the object while SQLite sleeps.

## Use S3 or MinIO

Generate a key pair for this run and print the object name for room 7.
The command exits before starting SQLite. Keep the key private.

```sh
export SQLIVE_CACHE_KEY="$(openssl rand -hex 64)"
npm --prefix packages run --silent example:cache -- --key
```

Presign GET and PUT for that filename under a fresh private prefix. Set
`SQLIVE_CACHE_GET_URL` and `SQLIVE_CACHE_PUT_URL` in the same shell, keep
the same key and run the demo. The initial GET should return 404. The
encrypted object remains for inspection. Room 8 needs no object.

See [multiple gateways and recovery](../../../docs/gateways.md) and the
[benchmark results](../../bench/README.md).
