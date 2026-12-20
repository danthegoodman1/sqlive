# Scaling WebSocket gateways

Keep one SQLite writer per database. Let any gateway accept a WebSocket.
Each gateway holds the rows, read sets and sockets for its active queries.
The writer can sleep while gateways serve cached results.

SqLive supplies the [read sets and commit events](../README.md#send-commits-to-independent-gateways).
Your deployment supplies a private snapshot store, ordered fanout and a way
to wake the writer. The [cached chat demo](../packages/example/cache/README.md)
uses a single gateway. In this design, only the writer publishes snapshots,
so gateways cannot overwrite one another's results.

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

Open `db.changes()` before accepting writes. Publish `event.serialize()` for
**every version**, including empty commits. Route by tenant, database and
generation. Every interested gateway needs its own copy in version order.
Consumers competing for one queue would split the updates between gateways.
Different databases can progress independently.

```mermaid
sequenceDiagram
    accTitle: Only the gateway watching room 7 needs new rows
    accDescr: Both gateways receive commit 42. Gateway B skips it. Gateway A obtains a refreshed snapshot from the writer and updates its subscribers.
    participant A as Gateway A, room 7
    participant W as SQLite writer
    participant F as Ordered fanout
    participant B as Gateway B, room 8
    participant S as Snapshot store
    A->>W: Post to room 7
    W->>W: Commit version 42
    W->>F: Publish serialized commit 42
    par Each gateway checks its own index
        F-->>B: Commit 42
        B->>B: No matches, advance to 42
    and
        F-->>A: Commit 42
        A->>A: Room 7 matches
    end
    A->>W: Refresh room 7 through at least 42
    W->>W: Evaluate room 7 once
    W->>S: PUT rows, read sets and version
    S-->>W: Saved
    W-->>A: Updated snapshot
    A->>A: Replace read sets and push public rows
```

A match means the result *might* have changed. If a snapshot covering
version 42 is already published, use it. Otherwise coalesce concurrent
refreshes for the same key at the writer. Use `app.evaluate(name, args, request)`
to get the rows, version and read sets together. Return the saved snapshot
directly to waiting gateways to avoid a second trip to storage.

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
