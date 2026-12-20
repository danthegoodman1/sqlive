# Three ways to run the same chat app

These are **three independent demos**. Each starts its own server and client,
uses a fresh temporary SQLite database, and cleans up when it exits. Run
any one on its own. For a shared snapshot store, start with
**[cached chat](cache/README.md)**.

| Demo | Entry point | What stays online between requests |
| --- | --- | --- |
| [Live chat](#live-chat) | [`main.ts`](main.ts) | One process holds SQLite and the WebSocket connections. |
| [Cached chat](cache/README.md) | [`cache/main.ts`](cache/main.ts) | A trusted gateway keeps hot results in memory and encrypts snapshots for shared storage. |
| [Confidential chat](confidential/README.md) | [`confidential/main.ts`](confidential/main.ts) | A gateway holds sockets and ciphertext. The tenant's SQLite worker keeps a private, persistent index and matches changes when it wakes. |

All three use [`app.ts`](app.ts) for the `recent` query, the `post` mutation and
the shared TypeScript types. The import `../app.js` points to the compiled
version of that file. Both gateways reuse [HTTP and WebSocket handling](transport.ts)
and [worker startup and idle shutdown](launch.ts).
Each demo has its own `main.ts`.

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

## Confidential chat

```sh
npm --prefix packages run example:confidential
```

The cold read starts the worker once. The subscription hits the encrypted
cache while the worker sleeps. Both posts and the refresh share the second
wake. See the [sequence diagram](confidential/README.md#request-sequence)
and [benchmark guide](../bench/README.md).
