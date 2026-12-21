# Three chat examples

Run any demo on its own. Each starts its own server and client, uses a fresh
temporary SQLite database and cleans up when it exits.

| Demo | Entry point | What to watch |
| --- | --- | --- |
| [Live chat](#live-chat) | [`main.ts`](main.ts) | SQLite stays open while the server pushes new messages. |
| [Cached chat](cache/README.md) | [`cache/main.ts`](cache/main.ts) | The gateway serves a subscription from memory and encrypts snapshots for files or S3. |
| [Gateway encryption](encrypted/README.md) | [`encrypted/main.ts`](encrypted/main.ts) | A fresh gateway decrypts a shared KV snapshot and restores a subscription while SQLite sleeps. |

All three use [`app.ts`](app.ts) for the `recent` query, the `post` mutation
and the shared TypeScript types. The import `../app.js` points to the
compiled version of that file. The two gateway demos share the
[server](cache/serve.ts), [worker](cache/launch.ts) and
[encryption adapter](cache/store.ts).

## Setup

Use Node.js 22.12 or later, npm, the [Rust toolchain](../../rust-toolchain.toml),
a C compiler and libclang. Run these commands once from the repository root.

```sh
npm --prefix crates/node ci
npm --prefix crates/node run build
npm --prefix packages ci
npm --prefix packages run build
```

## Live chat

```sh
npm --prefix packages run example
```

The [client](client.ts) reads room 7, subscribes, then posts a message.
The server reruns the query and sends the new row over the WebSocket.

```text
Before []
Received Hello SqLive
```

### Request sequence

The server keeps SQLite open for the entire demo. Subscribing runs a fresh
query so the server can track which changes affect room 7.

```mermaid
sequenceDiagram
    accTitle: Live chat with one open database
    accDescr: The client reads room 7, subscribes and posts a message. The server matches the commit to the subscription, reruns the query and sends the updated rows over the WebSocket.
    participant C as Chat client
    participant S as SqLive server
    participant D as LiveDb (SQLite)

    S->>+D: Open chat.db
    C->>S: HTTP query for room 7
    S->>D: Read recent messages
    D-->>S: Rows and read set
    S-->>C: Empty list

    C->>S: Subscribe to room 7 over WebSocket
    S->>D: Read a fresh snapshot
    D-->>S: Rows, version and read set
    Note over S: Index the read set
    S-->>C: Initial snapshot over WebSocket

    C->>S: HTTP post to room 7
    S->>D: Insert Hello SqLive and commit
    par Confirm the write
        S-->>C: HTTP response
    and Refresh the subscription
        D-->>S: Commit event
        Note over S: Room 7 matches
        S->>D: Rerun the query
        D-->>S: Updated rows and read set
        S-->>C: Hello SqLive over WebSocket
    end
    C->>S: Close WebSocket
    S->>D: Close chat.db
    deactivate D
```

## Cached chat

```sh
npm --prefix packages run example:cache
```

Watch `wakes` stay at 1 when the client subscribes. See the
[cached chat sequence diagram](cache/README.md#request-sequence) for the
two worker starts and [S3 setup](cache/README.md#use-s3-or-minio) to
replace the temporary file store.

## Gateway encryption

```sh
npm --prefix packages run example:encrypted
```

Watch gateway B restore the subscription with `wakes: 0`. The next post
starts SQLite once and updates the same WebSocket. See the
[sequence diagram](encrypted/README.md#request-sequence) and
[benchmarks](../bench/README.md).
