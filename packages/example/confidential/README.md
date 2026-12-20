# Confidential chat

This is the third [chat demo](../README.md). Choose it when the tenant's
SQLite worker can read application data but the shared gateway should only
handle ciphertext and routing metadata. The [same chat app](../app.ts)
still defines the SQL and validates the inputs. SqLive itself is unchanged.

## Run it

After [setup](../README.md#setup), use Node.js 22.13 or newer and run from
the repository root.

```sh
npm --prefix packages run example:confidential
```

The [client](client.ts) opens a WebSocket, posts to two rooms and decrypts
one update. The [gateway](gateway.ts) reports three worker starts, two
evaluations of the room query and one cache hit.

| Step | Total wakes | What happens |
| --- | ---: | --- |
| Read room 7 | 1 | The worker saves the read set privately and returns an encrypted result. |
| Subscribe to room 7 | 1 | The gateway already has the encrypted page. |
| Post to room 8 | 2 | No room 7 read set needs checking. |
| Post to room 7 | 3 | The worker that committed the post refreshes the active query before exiting. |

## Request sequence

```mermaid
sequenceDiagram
    accTitle: Confidential subscriptions with three worker starts
    accDescr: The gateway caches ciphertext. On a post the tenant worker checks its own SQLite index, asks which affected IDs have listeners and refreshes those queries in the same wake.
    participant C as Authorized client
    participant G as Shared gateway
    participant W as Tenant worker
    participant D as Private SQLite files
    C->>G: Opaque ID and encrypted read
    G->>+W: Cache miss
    W->>D: Query messages and save read set
    W-->>-G: ID, version and encrypted page
    G-->>C: Encrypted page
    C->>G: Subscribe to ID
    G-->>C: Cached page
    Note over W: Asleep
    C->>G: Encrypted post to room 8
    G->>+W: Forward post
    W->>D: Commit
    W-->>G: Encrypted receipt
    G-->>C: Encrypted receipt
    W->>D: Check room 8
    W-->>-G: No matches
    C->>G: Encrypted post to room 7
    G->>+W: Forward post
    W->>D: Commit
    W-->>G: Encrypted receipt
    G-->>C: Encrypted receipt
    W->>D: Check room 7 and test saved read sets
    W->>G: Affected opaque IDs
    G->>W: IDs with listeners
    W->>D: Refresh active queries and replace read sets
    W-->>-G: Encrypted pages
    G-->>C: Encrypted WebSocket update
    C->>C: Decrypt
```

## What stays private

The [worker](worker.ts) uses two files on the tenant's private volume.
`chat.db` holds the messages. The [catalog](catalog.ts) in `queries.db`
holds one registration per cached query, including its arguments and
serialized read set. The primary key starts with `room` so a normal write
reads only registrations in the old and new rooms. SqLive's
`ReadSet.intersects` checks each candidate, including the boundary of a
full `LIMIT` window. Schema changes and whole-table events can require
checking every registration. The room index depends on this particular
query. A different SQL predicate needs a suitable candidate index or a
conservative scan.

The [channel](channel.ts) uses separate keys for HMAC-SHA-256 query IDs
and [AES-256-GCM encryption](https://nodejs.org/docs/latest-v22.x/api/crypto.html#cryptocreatecipherivalgorithm-key-iv-options). Query IDs cover the operation, exact SQL and
validated positional bindings. Each encrypted message uses a fresh random
IV and authenticates its purpose, ID and version. The gateway sees IDs,
versions, packet sizes, timing, repeated requests and which IDs change
together. It receives no key, plaintext arguments, results, read sets or
raw commit events.

**Trust boundary.** This local demo uses one authorized group and fresh
keys for one database generation. The client provisions a temporary key
file to simulate out-of-band key delivery. All processes run as the same
OS user, so a privileged host can read the files. A deployment must isolate
the tenant volume and keys from the gateway. The example demonstrates the
data flow without hardware attestation, membership management or protection
against a malicious relay replaying or withholding messages. Never reuse
this demo's key sharing model across different access scopes.

## Cache lifetime and recovery

The gateway serializes requests per database. A mutation returns its
receipt after commit while matching continues. Later requests wait for
that work to finish. The gateway evicts every
affected page and asks the still-running worker to refresh only IDs with
listeners. Inactive matches lose their registrations. Subscribing to an
existing page and disconnecting both cost zero worker starts.

This example uses a single in-memory cache. A gateway restart loses it.
If a worker fails during a write, the gateway drops the cache and closes
sockets so clients can resubscribe. Keep the private catalog for the
lifetime of the cached pages. On loss of the catalog, discard the cache.
A long-running service also needs a retention policy for idle queries.
Multiple gateways would need [ordered fanout and recovery](../../../docs/gateways.md)
for the opaque invalidations and a way to combine their active IDs.

## Benchmark

Run [the benchmark](bench.ts) with a registration count. The default is
10,000. Set `SQLIVE_BENCH_DIR` to select a filesystem. The script creates
and removes a temporary directory there.

```sh
mkdir -p target/bench
SQLIVE_BENCH_DIR="$PWD/target/bench" npm --prefix packages run bench:confidential -- 1000000
```

The following measurements used Node 24.18.0, a release build of the
binding and an Intel Core Ultra 9 285 on Linux with NVMe storage (ext4).

### A single subscription

Medians of five runs with in-process transport, real child processes
and in-memory snapshot stores. The reply time ends when the HTTP response
is ready. The other timings include all background work and worker exit.

| Workload | [Cached chat](../cache/README.md) | Confidential chat |
| --- | ---: | ---: |
| First read on a fresh database | 116.6 ms | 143.9 ms |
| Unrelated post | 101.9 ms | 93.9 ms |
| Matching post, reply | 90.8 ms | 84.1 ms |
| Matching post, through refresh | 182.6 ms | 102.9 ms |
| Total worker starts | 4 | 3 |

The confidential path saves one process launch by keeping the writer
awake for matching and refresh. The cached demo uses a separate query
worker and a publication checkpoint. These timings compare those choices
together. They do not isolate encryption overhead.

### Matching as the catalog grows

Each room has one distinct registration. The benchmark checks the same
101 native insert events against the in-memory gateway index and the
private SQLite catalog. It verifies each expected ID and checks that an
edit outside the latest 50 messages misses both indexes.

| Queries | Gateway in memory | SQLite open | Reopen, match and close | Catalog file |
| ---: | ---: | ---: | ---: | ---: |
| 10,000 | 2.34 µs | 15.46 µs | 73.01 µs | 1.42 MB |
| 100,000 | 3.88 µs | 19.77 µs | 81.57 µs | 14.15 MB |
| 1,000,000 | 3.49 µs | 18.22 µs | 85.41 µs | 141.42 MB |

These are medians with warm filesystem caches. The reopen column includes
opening SQLite and preparing statements. It excludes process startup and
SQL re-evaluation. Rebuilding the entire in-memory index from one million
saved registrations took 4.74 seconds. Normal worker startup skips that
rebuild. The raw read sets occupied 66 MB before IDs and indexing.
Rewriting one registration in its own SQLite transaction took a median
4.2 ms with WAL and full synchronization. The worker batches refreshes
into one catalog transaction.

The catalog is separate from the shared cache. The benchmark also measures
the JSON value stored there, excluding the external key. An empty page
used 228 bytes in cached chat and 113 bytes in confidential chat because
the read set stayed private. With 50 short messages the figures were
1,551 and 1,845 bytes respectively. Encoding encrypted rows as base64url
adds overhead as results grow.

### Cold catalog reads from NVMe

On Linux with Python 3, add `--cold` and choose a directory on the drive
to measure. The optional test needs no root privileges.

```sh
mkdir -p target/bench
SQLIVE_BENCH_DIR="$PWD/target/bench" npm --prefix packages run bench:confidential -- 1000000 --cold
```

Before each of 101 probes, a single [helper](evict.py) requests eviction
of **only the benchmark catalog** with [`POSIX_FADV_DONTNEED`](https://man7.org/linux/man-pages/man2/posix_fadvise.2.html).
It checks with [`mincore`](https://man7.org/linux/man-pages/man2/mincore.2.html)
that no file pages remain resident. The timer covers opening the catalog,
matching one room and closing it. The benchmark then immediately repeats
the same lookup with the catalog pages warm. It verifies the matching ID
both times and checks for positive [storage reads](https://man7.org/linux/man-pages/man5/proc_pid_io.5.html)
on every cold probe.

Two runs on the same machine gave the following ranges for each statistic.

| Queries | Cold p50 | Cold p95 | Warm repeat p50 | Median storage read |
| ---: | ---: | ---: | ---: | ---: |
| 10,000 | 260–266 µs | 296–365 µs | 111–115 µs | 56 KiB |
| 100,000 | 276–298 µs | 440–571 µs | 112–119 µs | 60 KiB |
| 1,000,000 | 354–393 µs | 417–740 µs | 128–132 µs | 64 KiB |

These are measurements on a local Micron NVMe drive. The million-query
lookup read a median 64 KiB from the 141 MB catalog. The immediate repeat
read a median zero bytes from storage. This test leaves the drive's own
cache, the worker runtime and filesystem metadata warm. Restoring an
entire volume from object storage would add separate costs.

Keep the gateway index when the shared tier can see dependencies and
commit rows. Choose the private catalog when keeping those values inside
the tenant justifies the additional storage, writes and worker coordination.
