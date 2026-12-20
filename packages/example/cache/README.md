# Cached chat with SQLite offline

This demo keeps a WebSocket open while the SQLite worker is stopped. It
runs independently of [live chat](../README.md#live-chat). The `../app.js`
import in [`worker.ts`](worker.ts) loads the [shared chat app](../app.ts).
The [entry point](main.ts) wires together three roles.

| Component | Responsibility |
| --- | --- |
| [Gateway](gateway.ts) | Holds WebSockets, serves cached rows from memory and forwards misses and mutations. |
| [Hypervisor](hypervisor.ts) | Starts the worker, saves its snapshot to a file or S3 and releases the result to the gateway after the PUT succeeds. |
| [SQLite worker](worker.ts) | Runs the application, checks read sets and returns an updated snapshot before exiting. |

The gateway and hypervisor share one Node.js process for this demo. Only
the hypervisor receives the object store. The worker runs in a child
process without the presigned URLs.

## Run it

After the [one-time setup](../README.md#setup), run the following from the
repository root. The default store uses a temporary file and needs no credentials.

```sh
npm --prefix packages run example:cache
```

The [client](main.ts) reads room 7, subscribes, posts to two rooms and reads
room 7 again. The counters are cumulative.

| Step | Worker starts (`wakes`) | Reads from cache (`hits`) | Query runs (`evaluations`) |
| --- | ---: | ---: | ---: |
| First read of room 7 | 1 | 0 | 1 |
| Subscribe to room 7 | 1 | 1 | 1 |
| Post to room 8 | 2 | 1 | 1 |
| Post to room 7 | 3 | 1 | 2 |
| Read room 7 again | 3 | 2 | 2 |

**Subscribing leaves `wakes` at 1.** The hypervisor loads the snapshot
once at startup and shares the last successful upload with the gateway in memory.
Subscriptions, both posts and the final read need no further GETs. The final
read returns the same `Hello SqLive` message delivered over the WebSocket.

## Request sequence

Each bar on the SQLite worker line represents one short-lived process.
The gateway accepts the subscription after the first worker exits and keeps
the WebSocket open through both writes.

```mermaid
sequenceDiagram
    accTitle: Cached chat with three SQLite worker starts
    accDescr: The hypervisor loads the cache once, starts a worker on a miss or write and saves each snapshot. The gateway serves subscribers from memory and sends updates after storage confirms the save.
    participant C as Chat client
    participant G as Gateway
    participant H as Hypervisor
    participant W as SQLite worker
    participant S as File or S3

    H->>S: GET snapshot at startup
    S-->>H: Empty on first run
    C->>G: HTTP query for room 7
    G->>H: Cache miss
    H->>+W: Query room 7
    W-->>-H: Rows and read sets
    H->>S: PUT snapshot
    S-->>H: Saved
    H-->>G: Published snapshot
    G-->>C: Empty list

    C->>G: Subscribe over WebSocket
    Note over W: Offline
    G-->>C: Initial rows from memory

    C->>G: HTTP post to room 8
    G->>H: Forward post
    H->>+W: Commit and check read sets
    W-->>-H: Room 7 unaffected
    H->>S: PUT new version, same rows
    S-->>H: Saved
    H-->>G: No room updates
    G-->>C: HTTP response

    C->>G: HTTP post to room 7
    G->>H: Forward post
    H->>+W: Commit and check read sets
    Note over W: Rerun room 7 query
    W-->>-H: Updated rows and read sets
    H->>S: PUT updated snapshot
    S-->>H: Saved
    H-->>G: Published snapshot
    G-->>C: Hello SqLive over WebSocket
    G-->>C: HTTP response

    C->>G: HTTP query for room 7
    Note over W: Offline
    G-->>C: Hello SqLive from memory
```

## How the cache stays current

Each read set describes which rows and columns could change a query result.
On a write, the hypervisor passes the last saved snapshot to the worker.
The worker checks its read sets against the commit. The room 8 post skips
the room 7 query. The room 7 post reruns it. After the worker exits, the
hypervisor uploads the snapshot and returns it directly to the gateway.

The [integration tests](../../test/cache.test.mjs) check that 100 subscribers
share one startup GET, that a delayed upload holds back delivery and that
a restart restores the saved rows and version while SQLite stays offline.
If an upload fails, the hypervisor withholds cached rows until the next
request catches up from SQLite.

## Use S3 or MinIO

Set `SQLIVE_CACHE_GET_URL` and `SQLIVE_CACHE_PUT_URL` to presigned GET and PUT
URLs for the same fresh, private object. Run the same command. The first GET
must return 404. The [store](store.ts) leaves the remote object available
for inspection after the demo deletes its temporary database. Use a new key
for each run and keep the object private because read sets can contain query
parameters.

## Scope

This loopback demo serializes requests through one gateway and stores all
public chat results in one JSON object keyed by the arguments to `recent`.
The hypervisor remembers a failed upload in memory. Production use would also
require tenant isolation, authorization and durable recovery if the hypervisor
crashes between a commit and an upload.

[Scaling WebSocket gateways](../../../docs/gateways.md) shows how multiple
gateways can follow the same commits and refresh only their own subscriptions.
