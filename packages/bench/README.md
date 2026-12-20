# Gateway benchmarks

After [setup](../example/README.md#setup), run from the repository root.
The default compares both gateway examples and 10,000 registrations.

```sh
npm --prefix packages run bench:confidential
```

For the full run below, choose a directory on local disk. Only `--cold`
requires Linux and Python 3. The runner removes its temporary files.

```sh
mkdir -p target/bench
SQLIVE_BENCH_DIR="$PWD/target/bench" npm --prefix packages run bench:confidential -- 1000000 --burst --history --ranges --cold
```

These results are from Node 24.18, a release build of the native binding,
an Intel Core Ultra 9 285 and a local Micron NVMe drive on Linux.
The [benchmark](worker.mjs) uses real worker processes and SQLite files.
HTTP, WebSockets and object storage run in process, excluding network latency.

## Worker reuse

| 100 sequential posts | Worker per post | One per burst | Speedup |
| --- | ---: | ---: | ---: |
| [Cached chat](../example/cache/README.md), gateway encrypts snapshots | 9.23 s | 0.70 s | 13.3× |
| [Confidential chat](../example/confidential/README.md), clients decrypt | 10.47 s | 0.70 s | 14.9× |

`--burst` varies only when the worker sleeps. Each trial begins with one
cached subscription and the worker asleep. The timer includes launch,
every commit, delivery, background publication, the final flush and exit.
Every receipt and the latest 50 rows are checked after each post. The
numbers are medians of three trials. In cached chat the median receipt
fell from 84.14 ms to 5.10 ms. One recovery marker covers the burst.
Each application write still commits before its receipt.

### Isolated requests

A lone request still pays for startup. These are medians of five trials
with one subscription, a fresh database and forced sleep after each request.

| Operation | Cached chat | Confidential chat |
| --- | ---: | ---: |
| First read through exit | 115 ms | 147 ms |
| Unrelated post through exit | 103 ms | 94 ms |
| Matching post to receipt | 85 ms | 85 ms |
| Matching post through refresh and exit | 93 ms | 108 ms |

Both paths start the worker three times in this test. The interactive demos
share one wake between the two posts for two starts total.

## Query execution

`--history` runs the [same SQL](../example/app.ts) for 51 different rooms
in a million messages spread across 10,000 rooms. It checks identical
results before and after dropping `messages_by_room`. The median query
took **51 µs with the index and 6.72 ms without it**. SQLite can walk one
room in reverse rowid order and stop after 50 messages. This benefits
all three examples.

## Encrypted storage

[The storage benchmark](confidential.mjs) verifies each encrypted round
trip. A 50-row snapshot of short messages was 1,579 bytes, including
28 bytes for the nonce and tag. Median in-memory PUT and GET took 26 and
22 µs over 101 trials, including keyed lookup and JSON conversion.
A warm gateway hit skips both operations. The confidential example's
client-facing page was 1,845 bytes for the same rows. It carries base64url
ciphertext and keeps the read set on the tenant.

## Matching a million subscriptions

The benchmark registers a distinct ID for each room and probes 101 commits
prepared outside the timer. It verifies the exact matching IDs and checks
a change outside a full `LIMIT` window.

| Operation | Median |
| --- | ---: |
| Trusted gateway, in-memory index | 3.78 µs |
| Tenant worker, open private index | 27.59 µs |
| Reopen, match and close with warm filesystem caches | 130 µs |
| One registration with its own durable flush | 4.32 ms |

The optional private index used **139.7 MB** on disk. The worker batches
index changes between flushes. `--ranges` builds a separate million half-open
integer windows. Median matching took 31 µs. Each probe lands on a boundary
and must select exactly one window. Overlapping ranges, common prefixes
and whole-table changes can require checking many more candidates.

### Cold catalog reads from NVMe

The [helper](evict.py) requests eviction of only the benchmark catalog
with [POSIX_FADV_DONTNEED](https://man7.org/linux/man-pages/man2/posix_fadvise.2.html).
It verifies zero resident pages using [mincore](https://man7.org/linux/man-pages/man2/mincore.2.html)
before every probe. The timer covers open, match and close. Each cold probe
must record positive [storage reads](https://man7.org/linux/man-pages/man5/proc_pid_io.5.html).
The same lookup repeats immediately with warm pages.

At one million registrations cold latency was **0.52 ms p50 and 0.59 ms
p95**, with a median 88 KiB read. The immediate repeat took 0.18 ms at
p50 and read a median zero bytes from storage. Runtime, filesystem metadata
and drive caches stay warm. Worker startup and remote volume restoration
are separate costs.
