# Scaling WebSocket gateways

Keep one SQLite writer per database. Let any gateway accept a WebSocket.
Each gateway holds the rows, read sets and sockets for its active queries.
The writer can sleep while gateways serve cached results.

SqLive supplies the [read sets and commit events](../README.md#send-commits-to-independent-gateways).
As in [cached chat](../packages/example/cache/README.md), the hypervisor
starts the SQLite worker and owns snapshot uploads. With multiple gateways,
give each gateway read access to the private snapshot store and a subscription
to ordered commit notifications. Only the hypervisor needs write access.

## Subscribe while the writer sleeps

Authorize each subscription. Key snapshots by tenant, database generation,
query revision, validated arguments and authorization scope. A generation
identifies one history of the database. Change it after restoring a backup.
Clients with the same key on one gateway share a single cached result.

On a local miss, start buffering live notifications **before** loading the
snapshot. The snapshot contains the rows, serialized read sets and the last
version checked against them. Replay from there through the point where
buffering began, then drain the buffer in order. This covers a write that
races the GET.

```mermaid
sequenceDiagram
    accTitle: Subscribe from a snapshot while commits are arriving
    accDescr: The gateway starts listening before it reads S3. It catches up through version 41 and serves two clients without waking SQLite.
    participant C as Clients
    participant G as Gateway A
    participant F as Ordered fanout
    participant S as Snapshot store
    C->>G: Subscribe to room 7
    G->>F: Start buffering after the current tip
    F-->>G: Tip is 40
    G->>S: GET room 7
    F-->>G: Commit 41 arrives during GET
    S-->>G: Rows and read set checked through 39
    G->>F: Replay commit 40
    F-->>G: Commit 40
    G->>G: Neither 40 nor 41 affects room 7
    G-->>C: Initial rows over WebSocket
    C->>G: Another client subscribes to room 7
    G-->>C: Same rows from memory
```

If the gateway already follows this database, keep that cursor running.
Catch the new query up to it before adding the query to the live index.
Serialize the final handoff with processing the next commit. On a cache
miss, an intersecting commit or unavailable replay, request a snapshot
checked through at least the required version.

## Fan out each commit

The worker opens `db.changes()` before taking writes and returns
`event.serialize()` to the hypervisor for publication. Fan out **every
version**, including empty commits. Route by tenant, database and
generation. Every interested gateway needs its own copy in version order.
Consumers competing for one queue would split the updates between gateways.
Different databases can progress independently.

```mermaid
sequenceDiagram
    accTitle: Only the gateway watching room 7 needs new rows
    accDescr: The hypervisor publishes commit 42 to both gateways. Gateway B skips it. Gateway A requests a refresh and gets the new rows after the hypervisor saves the snapshot.
    participant A as Gateway A, room 7
    participant H as Hypervisor
    participant W as SQLite worker
    participant F as Ordered fanout
    participant B as Gateway B, room 8
    participant S as Snapshot store
    A->>H: Post to room 7
    H->>W: Run mutation
    W-->>H: Serialized commit 42
    H->>F: Publish commit 42
    par Each gateway checks its own index
        F-->>B: Commit 42
        B->>B: No matches, advance to 42
    and
        F-->>A: Commit 42
        A->>A: Room 7 matches
    end
    A->>H: Refresh room 7 through 42
    H->>W: Evaluate room 7 once
    W-->>H: Rows, read sets and version
    H->>S: PUT snapshot
    S-->>H: Saved
    H-->>A: Updated snapshot
    A->>A: Replace read sets and push public rows
```

A match means the result *might* have changed. If a snapshot covering
version 42 is already published, use it. Otherwise the hypervisor can combine
concurrent refresh requests for the same key. The worker uses
`app.evaluate(name, args, request)` to get rows, version and read sets together.
The hypervisor saves the snapshot and returns it directly to waiting gateways
to avoid a second trip to storage.

## Match events locally

For the chat query with its default limit, one SQL read produces one read set
per room. The gateway below handles one authorized scope in one database.
Call `install` after catching up a subscription. Serialize installs, removals
and calls to `apply` for the database. The caller supplies snapshot loading
and delivery to local sockets. Set `through` to the last version checked,
even when the query ran earlier.

```ts
import { CommitEvent, ReadSet, ReadSetIndex } from '@danthegoodman/sqlive'

type Page = { data: unknown, through: number, readSets: string[] }

function rooms(
  checked: number,
  refresh: (room: number, minimum: number) => Promise<Page>,
  send: (room: number, rows: unknown, through: number) => void,
) {
  const index = new ReadSetIndex<number>()

  function install(room: number, page: Page, minimum = checked) {
    if (page.through < minimum) throw new Error('Snapshot is behind')
    const [bytes] = page.readSets
    if (!bytes || page.readSets.length !== 1) throw new Error('Expected one chat read set')
    index.insert(room, ReadSet.deserialize(Buffer.from(bytes, 'base64')))
    send(room, page.data, page.through)
  }

  async function apply(bytes: Uint8Array) {
    const event = CommitEvent.deserialize(bytes)
    if (event.version <= checked) return // redelivery
    if (event.version !== checked + 1) throw new Error('Replay from ' + checked)
    for (const room of index.affected(event)) {
      const page = await refresh(room, event.version)
      install(room, page, event.version)
    }
    checked = event.version
  }

  return { install, apply, remove: (room: number) => index.delete(room) }
}
```

Remove a room when its last local subscriber leaves. For a handler with
multiple SQL reads, give each read set its own index key, group matches
by query and replace **all** its read sets on refresh, even if the rows
are unchanged. [The SDK](../packages/server/src/subscriptions.ts) does this.
Send only authorized public results to browsers. Commit events can include
old and new values from every table touched by a transaction.

## Recovery

- **Duplicate or missing versions.** Advance the cursor only after all
  matches are handled. On a gap or decode error, stop and replay from the
  last checked version. If replay is unavailable, buffer new events and
  refresh every active query for that database before resuming.
- **Crash after commit.** SqLive's change log is in memory. A lost final
  notification leaves no later gap to detect. Record pending work durably
  before the write, retry with an idempotency key and clear the work only
  after durable publication. On recovery compare SQLite's version with the
  last published version. If events are gone, publish a reset through the
  current version so gateways refresh and cold readers reject older pages.
- **Gateway restart.** Clients reconnect to any gateway. Rebuild its local
  index from snapshots and replay. Keep each page's last checked version
  separate from its read set's original query version.
