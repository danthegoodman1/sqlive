# Cached chat with SQLite offline

This demo keeps a WebSocket open while the SQLite worker is stopped. It
runs independently of [live chat](../README.md#live-chat). The `../app.js`
import in [`worker.ts`](worker.ts) loads the [shared chat app](../app.ts).
The [entry point](main.ts) imports only its TypeScript types.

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

**Subscribing leaves `wakes` at 1.** The [gateway](gateway.ts) loads the
snapshot once at startup and keeps the last successful upload in memory.
Subscriptions, both posts and the final read need no further GETs. The final
read returns the same `Hello SqLive` message delivered over the WebSocket.

## Request sequence

Each bar on the SQLite worker line represents one short-lived process.
The gateway accepts the subscription after the first worker exits and keeps
the WebSocket open through both writes.

```mermaid
sequenceDiagram
    accTitle: Cached chat with three SQLite worker starts
    accDescr: One GET at startup. A cold read and two writes each start a worker. The gateway serves subscribers and the final read from memory. The room 7 post triggers a refresh and a WebSocket update.
    participant C as Chat client
    participant G as Gateway
    participant S as File or S3
    participant W as SQLite worker

    G->>S: Load snapshot at startup
    S-->>G: Empty on first run
    C->>G: HTTP query for room 7
    G->>+W: Query room 7
    W-->>-G: Rows and read sets
    G->>S: Save snapshot
    G-->>C: Empty list

    C->>G: Subscribe over WebSocket
    Note over W: Offline
    G-->>C: Initial rows from memory

    C->>G: HTTP post to room 8
    G->>+W: Commit and check saved read sets
    W-->>-G: Room 7 unaffected
    G->>S: Save new version, same rows
    G-->>C: HTTP response

    C->>G: HTTP post to room 7
    G->>+W: Commit and check saved read sets
    Note over W: Rerun room 7 query
    W-->>-G: Updated rows and read sets
    G->>S: Save updated snapshot
    S-->>G: Saved
    G-->>C: Hello SqLive over WebSocket
    G-->>C: HTTP response

    C->>G: HTTP query for room 7
    Note over W: Offline
    G-->>C: Hello SqLive from memory
```

## How the cache stays current

The worker returns the query result and its serialized read sets to the gateway.
Each read set describes which rows and columns could change that result.
On a write, the worker restores the read sets and checks them against the
commit. The room 8 post wakes SQLite but skips the room 7 query. The room 7
post reruns it. The gateway saves the updated snapshot before notifying clients.

The [integration tests](../../test/cache.test.mjs) check that 100 subscribers
share one startup GET and that a new gateway can restore the saved rows and
version with one GET while SQLite stays offline. If an upload fails, the
next read catches up from SQLite before serving cached rows.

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
The gateway remembers a failed upload in memory. Production use would also
require tenant isolation, authorization and durable recovery if the gateway
crashes between a commit and an upload.

[Scaling WebSocket gateways](../../../docs/gateways.md) shows how multiple
gateways can follow the same commits and refresh only their own subscriptions.
