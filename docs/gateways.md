# Scaling WebSocket gateways

Keep one SQLite writer per database. Let any gateway accept a WebSocket
and serve cached results while the writer sleeps. **A mutation returns
after its SQLite commit.** Ordered publication and snapshot refreshes
can run independently of the HTTP response.

## Trusted gateways with encrypted snapshots

Start with [cached chat](../packages/example/cache/README.md) for a shared
store. The normal client API works unchanged. A gateway keeps rows,
read sets and sockets in memory and matches the commit stream locally.
Only the [storage adapter](../packages/example/cache/store.ts) handles
encryption. It runs in the trusted gateway process. The hypervisor calls
its write method once per refresh, even when many gateways need the rows.

Give each tenant, database generation and authorization group a separate
key pair. Keep keys outside storage and authorize every cache access.
Use one key for opaque names and the other for authenticated encryption
of the entire snapshot. A storage reader can observe object sizes, access
patterns and repeated requests. Check versions against an independent
stream since a valid older object can still be stale.

This design trusts the gateway with plaintext. Bound the cache, keep
customer data out of logs and restrict [process dumps](https://man7.org/linux/man-pages/man5/core.5.html).
Commit events contain raw rows. Protect the fanout stream and any retained
log separately. For a gateway that only handles ciphertext, see
[tenant-side matching](#when-only-the-tenant-and-client-can-read-results).

SqLive supplies the [read sets and commit events](../README.md#send-commits-to-independent-gateways).
As in [cached chat](../packages/example/cache/README.md), the hypervisor
starts the SQLite worker and owns snapshot uploads. With multiple gateways,
give each gateway read access to encrypted snapshots and a subscription
to ordered commit notifications. Give write access only to the publisher.
It can start without downloading snapshots or knowing which queries are
active. The demo uses an [in-process topic](../packages/example/cache/fanout.ts)
and [tests two independent gateway indexes](../packages/test/cache.test.mjs).

## Subscribe while the writer sleeps

Authorize each subscription. Scope the object prefix to the tenant, database,
generation and authorization scope. A generation identifies one history of
the database. Change it after restoring a backup.

Within that prefix, the [chat example](../packages/example/cache/key.ts)
hashes a versioned JSON array of the operation name, exact SQL text and
validated arguments in binding order. Applying defaults before hashing
makes equivalent calls share a result. The adapter computes an HMAC over
that identity for the object name. Changing the projection or ordering
changes the key even when the parameters stay the same. A read set alone
cannot identify the result. Two queries can read the same columns and
produce different rows.

For a handler with multiple statements, include all the SQL and any other
inputs that affect the result. Include a handler revision for transformations
outside SQL. Keep this definition available to the gateway so a cache hit
can be identified without starting SQLite. Use the same scoped identity
for local results, refresh requests and storage.

On a local miss, start buffering live notifications **before** loading the
snapshot. Decrypt and authenticate it before reading the rows, read sets and last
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
    G->>S: GET by opaque name
    F-->>G: Commit 41 arrives during GET
    S-->>G: Encrypted snapshot
    G->>G: Decrypt and verify through 39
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

## Acknowledge the mutation and fan out the commit

Record pending work durably before starting the mutation. The worker opens
`db.changes()` before taking writes and returns the committed result and
`event.serialize()` to the hypervisor. Return the result immediately and
publish **every version**, including empty commits, in the background.
Route by tenant, database and generation. Every interested gateway needs
its own copy in version order.
Consumers competing for one queue would split the updates between gateways.
Different databases can progress independently.

```mermaid
sequenceDiagram
    accTitle: Only the gateway watching room 7 needs new rows
    accDescr: Gateway A can acknowledge the commit while publication is pending. Both gateways receive the event, only A needs new rows, and snapshot upload runs independently.
    participant C as Client
    participant A as Gateway A, room 7
    participant H as Hypervisor
    participant W as SQLite worker
    participant F as Ordered fanout
    participant B as Gateway B, room 8
    participant S as Snapshot store
    C->>A: Post to room 7
    A->>H: Forward post
    H->>H: Record pending work
    H->>W: Run mutation
    W-->>H: Result and commit 42
    par Confirm the write
        H-->>A: Committed at 42
        A-->>C: HTTP success
    and Publish in version order
        H-)F: Commit 42
        F-->>H: Accepted
    end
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
    par Deliver the refresh
        H-->>A: Updated snapshot
        A->>A: Replace read sets
        A-->>C: WebSocket update
    and Persist the cache
        H-)A: Request one background upload
        A-)S: Encrypt and PUT snapshot
    end
```

A match means the result *might* have changed. If a snapshot covering
version 42 is already published, use it. Otherwise the hypervisor can combine
concurrent refresh requests for the same key. The worker uses
`app.evaluate(name, args, request)` to get rows, version and read sets together.
Return the snapshot directly to waiting gateways and upload it independently.
Serialize PUTs for the same key or use conditional writes to prevent older
uploads from replacing newer versions.

The HTTP response and WebSocket update can arrive in either order. An
optimistic UI can show a pending message until the subscription includes
it. For reconciliation across retries, include a client-generated mutation
ID in the write and the returned rows. A successful response confirms the
write, while an immediate cached read can still return the earlier result.

## Match events locally

The [demo gateway](../packages/example/cache/gateway.ts) keeps a separate
entry per validated query. For the chat query with its default limit, one
SQL read produces one read set per room. The simplified loop below handles
one authorized scope in one database.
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
  notification leaves no later gap to detect. Keep a durable pending marker
  until the broker accepts every outstanding commit. One marker can cover
  a whole burst if the worker has gone idle and the last version has been
  published before the marker is cleared. Schedule recovery even
  if there is no further traffic. Compare SQLite's version with the last
  published version. Replay available events or publish a reset through
  the current version. The demo's [local checkpoint](../packages/example/cache/hypervisor.ts)
  lets a restarted process establish that version with one SQLite wake.
- **Background failure.** Retry publication with the same database generation
  and version. Retrying the mutation SQL could duplicate a successful write.
  If a request itself has an unknown outcome, deduplicate by mutation ID
  inside its transaction. A lost PUT is recoverable from SQLite because
  each gateway checks a snapshot against the stream before using it.
- **Gateway restart.** Clients reconnect to any gateway. Rebuild its local
  index from snapshots and replay. Keep each page's last checked version
  separate from its read set's original query version.

## When only the tenant and client can read results

Use [confidential chat](../packages/example/confidential/README.md).
The trusted worker uses a [private index](../README.md#keep-a-private-index-between-wakes)
to match each commit locally. The gateway only needs a mapping from
opaque IDs to encrypted pages, encrypted requests and listeners.

The example has one gateway and a volatile cache. To distribute it across
gateways, scope IDs and keys by tenant, database generation and authorization
group. Use one durable ordered stream per database. Publish affected IDs
and versions, including an empty list for unrelated commits. Keep raw
events and read sets in the tenant. Combine interested gateways' requests
by ID so the worker can refresh each active query once. Gateways drop stale
pages and accept only updates that cover the required version.

Record pending work durably before acknowledging a mutation. Before sleep,
flush the private index and hand off publication to a durable retry mechanism.
On reconnect, replay from the page version through the live stream. A gap,
lost registration or uncertain handoff requires invalidating the affected
cache generation and resubscribing. A durable page cache is optional.
