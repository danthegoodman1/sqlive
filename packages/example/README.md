# Two ways to run the same chat app

These are **two independent demos**. Each starts its own server and client,
uses a fresh temporary SQLite database, and cleans up when it exits. Run
either one first.

| Demo | Entry point | What stays online between requests |
| --- | --- | --- |
| [Live chat](#live-chat) | [`main.ts`](main.ts) | One process holds SQLite and the WebSocket connections. |
| [Cached chat](cache/README.md) | [`cache/main.ts`](cache/main.ts) | The gateway holds WebSockets. The hypervisor starts a SQLite worker on a miss or write and saves its snapshot. |

Both use [`app.ts`](app.ts) for the `recent` query, the `post` mutation and
the shared TypeScript types. Inside `cache/`, the import `../app.js` points
to the compiled version of that file. Each demo has its own `main.ts`.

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
three worker starts and [S3 setup](cache/README.md#use-s3-or-minio) to
replace the temporary file store.
