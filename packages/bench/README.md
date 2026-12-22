# Gateway benchmarks

After [setup](../example/README.md#setup), run from the repository root.
The default measures encrypted storage and matching for 10,000 rooms.
The second command reproduces the larger workloads below.

```sh
npm --prefix packages run bench:gateway
mkdir -p target/bench
SQLIVE_BENCH_DIR="$PWD/target/bench" npm --prefix packages run bench:gateway -- 1000000 --burst --history
```

These local results used Node 24.18, a release build of the native binding,
an Intel Core Ultra 9 285 and a Micron NVMe drive on Linux. The benchmarks
use in-process transports and exclude network and remote storage latency.

## Worker reuse

The [burst benchmark](worker.mjs) starts with one active subscription and
a sleeping SQLite worker. Both runs use [gateway encryption](../example/encrypted/README.md).
Each post waits for its receipt, WebSocket update and background upload
before the next post. The benchmark verifies all 100 receipts and the
latest 50 rows after each update. The times are medians of three runs.

| Worker lifetime | Starts | 100 posts | Median time to receipt |
| --- | ---: | ---: | ---: |
| Force sleep after every update | 100 | 9.13 s | 83.94 ms |
| Reuse until idle for 250 ms | 1 | 0.70 s | 5.23 ms |

Worker reuse made this burst **13× faster**. An isolated request after
the idle timeout still pays the startup cost.

## Many viewers of one query

The [fan-out benchmark](fanout.mjs) subscribes every viewer to the latest
50 messages of one room, commits 101 messages and checks each update against
a fresh query. Times run from the commit's return to the last viewer's update
and are medians of three runs.

```sh
npm --prefix packages run bench:fanout
```

| Viewers | Handler ignores the request | Handler reads the request |
| ---: | ---: | ---: |
| 1 | 0.04 ms | 0.06 ms |
| 100 | 0.09 ms | 2.26 ms |
| 1,000 | 0.54 ms | 21.61 ms |
| 5,000 | 2.89 ms | 113.82 ms |

A handler that ignores the request runs once per commit for all its viewers.
One that reads it, as a permission check does, runs for each viewer, with its
own copy of the request.

## Encrypted snapshots

The [storage benchmark](gateway.mjs) verifies 101 round trips per page.
Each PUT includes encoding and encryption. Each GET includes authentication,
decryption and JSON parsing. Sizes exclude the opaque object name.

| Result | Stored bytes | Median PUT | Median GET |
| --- | ---: | ---: | ---: |
| Empty | 256 | 19.86 µs | 18.05 µs |
| 50 short messages | 1,579 | 26.34 µs | 21.19 µs |

A hit in gateway memory skips both operations.

## Querying and matching

- With one million messages across 10,000 rooms, the median time to query
  the latest 50 messages was **49.56 µs** with the [room index](../example/app.ts)
  and **6.75 ms** after dropping it. The benchmark compares all 51 results.
- Building a native `ReadSetIndex` for one million distinct room queries
  took **4.91 s**, including query execution and key generation. The median
  time to match one prebuilt commit was **3.42 µs** across 101 probes.
  Each matched exactly one key. A change outside the full LIMIT window
  matched none. This measures matching alone, before refreshing any rows.
