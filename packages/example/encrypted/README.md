# Gateway encryption across a restart

A client subscribes through a fresh gateway and gets the saved messages
**without waking SQLite**. Both gateways use the [same typed chat API](../app.ts).
The client needs no storage credentials or encryption keys.

After [setup](../README.md#setup), run this [standalone example](main.ts)
from the repository root.

```sh
npm --prefix packages run example:encrypted
```

The demo runs two gateways in sequence in one Node process. A shared
`Map` stands in for a KV store. Gateway A saves an encrypted snapshot and
shuts down. Gateway B starts with an empty cache and the same keys.
Watch the same object name appear on both the initial GET miss and the
later GET hit.

| What gateway B does | Worker starts | SQL evaluations | Cache hits |
| --- | ---: | ---: | ---: |
| Restore the subscription | 0 | 0 | 1 |
| Handle the next post and push both messages | 1 | 1 | 1 |

## Where encryption happens

The [gateway adapter](../cache/store.ts) wraps the store with
`encryptedSnapshots(secret).wrap(store)`. Its `put` encrypts the rows,
read set, query key, generation and version together with AES-256-GCM.
Its `get` authenticates the object and its name before parsing it.
The gateway checks for intervening commits before serving the rows.

A separate HMAC key gives each [query](../cache/key.ts) a stable opaque
name based on its operation, exact SQL and validated arguments. Each PUT
uses a fresh nonce. The store can see repeated names, sizes and timing.
Gateways can read plaintext. Give authorized gateways separate key pairs
per tenant, database generation and authorization scope.

## Request sequence

```mermaid
sequenceDiagram
    accTitle: Restoring encrypted chat messages without starting SQLite
    accDescr: Gateway A saves a snapshot and shuts down. Gateway B decrypts it on subscription. The next post wakes SQLite and refreshes the live result.
    participant C as Chat client
    participant G as Trusted gateway
    participant K as Shared KV store
    participant W as SQLite worker
    Note over G: Gateway A
    C->>G: Post first message
    G->>W: Commit
    G-->>C: Success
    C->>G: Query room 7
    G->>K: GET by opaque name
    K-->>G: Miss
    G->>W: Read room 7
    W-->>G: Rows, read set and version
    G-->>C: First message
    G-)K: Encrypt and PUT
    Note over G,W: A shuts down and the worker exits
    Note over G: Gateway B · empty cache
    C->>G: Subscribe to room 7
    G->>K: GET by the same name
    K-->>G: Ciphertext
    G->>G: Authenticate, decrypt and check for missed commits
    G-->>C: First message over WebSocket
    C->>G: Post another message
    G->>W: Wake and commit
    G-->>C: Success
    G->>W: Refresh the matching query
    W-->>G: Updated snapshot
    G-->>C: Both messages over WebSocket
    G-)K: Encrypt and replace the object
```

[Cached chat](../cache/README.md) uses this same adapter with files or S3.
See [gateway recovery](../../../docs/gateways.md#recovery) for stale snapshots and replay gaps.
