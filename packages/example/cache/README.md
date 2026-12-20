# Cached chat with SQLite offline

A browser can read room 7 and subscribe while its SQLite worker is stopped.
**A successful post confirms the SQLite commit.** The HTTP response can
return while the change notification and snapshot upload are still pending.

This is a separate demo from [live chat](../README.md#live-chat). Both use
the [same typed chat app](../app.ts). The [entry point](main.ts) connects
four components.

| Component | Responsibility |
| --- | --- |
| [Gateway](gateway.ts) | Owns sockets and a local read-set index. Loads one snapshot on a cache miss and requests refreshes for matching subscriptions. |
| [Hypervisor](hypervisor.ts) | Starts SQLite workers, returns mutation results and runs two background queues for commit publication and snapshot uploads. |
| [SQLite worker](worker.ts) | Opens the database for one query or mutation and exits. It receives no storage URLs. |
| [Ordered fanout](fanout.ts) | Delivers every commit to each gateway and keeps the last 64 notices for replay. |

The gateway, hypervisor and fanout run in one Node.js process here. The
[tests](../../test/cache.test.mjs) also run two independent gateways with
different subscriptions against the same writer.

## Run it

After [setup](../README.md#setup), run this from the repository root.
The default store uses temporary files and needs no credentials.

```sh
npm --prefix packages run example:cache
```

Watch the counters. `wakes` counts worker starts, `evaluations` counts SQL
query evaluations and `hits` counts results served from memory or storage.

| Step | Wakes | Evaluations | Hits |
| --- | ---: | ---: | ---: |
| First read of room 7 | 1 | 1 | 0 |
| Subscribe to room 7 | 1 | 1 | 1 |
| Post to room 8 | 2 | 1 | 1 |
| Post to room 7 and receive its WebSocket update | 4 | 2 | 1 |
| Read room 7 again | 4 | 2 | 2 |

The room 7 post uses two short-lived workers. One commits the write. The
other runs only after a gateway sees a matching subscription. Concurrent
refreshes of the same query share one evaluation.

## What identifies a snapshot?

The [cache key](key.ts) uses the [same SQL and parameters](../app.ts)
that SQLite receives. The gateway validates the request, applies defaults
and encodes a JSON array containing the key format version, operation name,
exact SQL text and positional arguments. The filename is the base64url
SHA-256 digest of those bytes followed by `.json`. The gateway and
hypervisor use that same key in memory, on disk and in S3.

For example, `{ room: 7 }` and `{ limit: 50, room: 7 }` both bind
`[7, 50]`. Changing the limit, switching the SQL from `DESC` to `ASC`,
or changing the selected columns produces a different object. Even SQL
whitespace is preserved so string literals keep their exact meaning.

## Request sequence

There are no snapshot GETs at boot or on either post. The gateway makes
one GET on the first read. Background arrows show work that the HTTP
response does not wait for.

```mermaid
sequenceDiagram
    accTitle: Cached reads and asynchronous publication
    accDescr: The gateway loads room 7 on demand. Both posts return after commit. Only the room 7 event triggers a query and a WebSocket update. The hypervisor uploads snapshots in the background.
    participant C as Chat client
    participant G as Gateway
    participant H as Hypervisor
    participant W as SQLite worker
    participant F as Fanout
    participant S as File or S3

    C->>G: Read room 7
    G->>S: GET room 7
    S-->>G: Miss
    G->>H: Request room 7
    H->>+W: Evaluate query
    W-->>-H: Rows and read set
    H-->>G: Snapshot
    G-->>C: Empty list
    H-)S: PUT room 7

    C->>G: Subscribe to room 7
    Note over W: Offline
    G-->>C: Rows from memory

    C->>G: Post to room 8
    G->>H: Forward post
    H->>+W: Commit
    W-->>-H: Result and event
    H-->>G: Committed
    G-->>C: HTTP success
    H-)F: Publish commit
    F-->>G: Room 8 changed
    G->>G: No match

    C->>G: Post to room 7
    G->>H: Forward post
    H->>+W: Commit
    W-->>-H: Result and event
    H-->>G: Committed
    G-->>C: HTTP success
    H-)F: Publish commit
    F-->>G: Room 7 changed
    G->>H: Refresh room 7
    H->>+W: Evaluate query
    W-->>-H: Rows and read set
    H-->>G: Updated snapshot
    G-->>C: Hello SqLive over WebSocket
    H-)S: PUT room 7
    C->>G: Read room 7
    G-->>C: Hello SqLive from memory
```

## Freshness and recovery

Reads are eventually consistent. A read immediately after a post can still
return the previous rows. An optimistic UI can keep the pending message
visible until the subscription catches up. The demo waits for background
work during shutdown with `app.drain()`.

Each stored query has its own version and serialized read set. A new
gateway checks commits since that version, including any that arrived
during the GET. If the history has a gap or the result could have changed,
the gateway requests a fresh evaluation. When the last subscriber leaves,
the gateway drops its local entry and read set. It also keeps up to 128
one-off HTTP reads. The remote snapshots remain available for later reads.

The hypervisor marks a small local checkpoint pending before a mutation.
It clears the marker after ordered publication catches up. On an unclean
restart, it checks SQLite's version once and starts a new feed there.
This makes older snapshots miss safely even if the last commit never
reached fanout. A failed PUT can leave an older object behind, which goes
through the same validation. The demo retries publications in order and
reports exhausted retries at shutdown.

## Use S3 or MinIO

Print the required filename for room 7 with the default limit. This
command exits before opening a database.

```sh
npm --prefix packages run --silent example:cache -- --key
```

Choose a fresh private prefix for each run because the demo creates a new
database. Presign GET and PUT for the same endpoint and object under that
prefix, with the printed filename as the last path segment. Set
`SQLIVE_CACHE_GET_URL` and `SQLIVE_CACHE_PUT_URL` and run the demo as
above. The first GET should return 404.

The URL pair grants access to one query. Sign a new pair if you change
its SQL or arguments. Room 8 has no subscribers and needs no snapshot.
The demo leaves the object for inspection. Keep it private because the
read set can contain parameter values.

See [Scaling WebSocket gateways](../../../docs/gateways.md) for the
production design, including tenant isolation, durable delivery and
recovery across separate processes.
