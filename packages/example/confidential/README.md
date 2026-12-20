# Confidential chat

Use this variant if even the gateway must not see plaintext. Only the
client and tenant worker decrypt data. The gateway keeps WebSockets open
and serves encrypted pages while SQLite sleeps. If you trust the gateway,
[cached chat](../cache/README.md) protects shared storage with the regular
client API. Both run the [same typed app](../app.ts).

After [setup](../README.md#setup), run from the repository root.

```sh
npm --prefix packages run example:confidential
```

Expect **two worker starts, two query evaluations and one cache hit**.
Only the client prints the message.

## Request sequence

```mermaid
sequenceDiagram
    accTitle: Confidential chat in two worker starts
    accDescr: The cached subscription works during sleep. Two posts share a worker, and only the second refreshes the listener.
    participant C as Client
    participant G as Shared gateway
    participant W as Tenant worker
    C->>G: Read room 7 (opaque ID + ciphertext)
    G->>W: Wake 1 · cache miss
    W->>W: Evaluate and save read sets
    W-->>G: Encrypted page
    G-->>C: Encrypted page
    W->>W: Flush private index and sleep
    C->>G: Subscribe to the same ID
    G-->>C: Cached page over WebSocket
    C->>G: Encrypted post to room 8
    G->>W: Wake 2 · forward post
    W-->>G: Commit receipt
    G-->>C: Encrypted receipt
    W->>W: No matching subscriptions
    C->>G: Encrypted post to room 7
    G->>W: Reuse worker
    W-->>G: Commit receipt
    G-->>C: Encrypted receipt
    W->>G: Affected IDs
    G-->>W: Encrypted requests with listeners
    W-->>G: One fresh page for room 7
    G-->>C: Push page to each listener
    C->>C: Decrypt and display
    W->>W: Flush private index and sleep
```

## How it works

- The [client](client.ts) uses a [keyed ID](channel.ts) over the operation,
  exact SQL and validated parameters. Requests and replies use AES-256-GCM.
- The [worker](worker.ts) passes every read set from `app.evaluate` to
  `ReadSetStore` in a private `queries.db`. After `app.mutate` commits, it
  sends the receipt first, then matches the commit and refreshes each
  active ID once. Read sets and changed rows stay in the worker.
- The [gateway](gateway.ts) evicts affected idle pages and retains up to
  128 other idle pages. The [launcher](../launch.ts) lets the worker sleep
  after 250 ms of inactivity. Only index writes are batched, every 64 jobs
  and before sleep. A lost worker or publication drops the volatile cache
  and makes clients resubscribe. Committed messages remain in `chat.db`.

This demo uses one authorized group and fresh keys. The gateway observes
IDs, versions, sizes, timing and which requests match. All processes run
under one OS user. Production needs tenant isolation, authorization, key
provisioning and replay protection. See [scaling to multiple gateways](../../../docs/gateways.md)
and the [benchmark results](../../bench/README.md).
