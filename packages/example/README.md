# Two ways to run the same chat app

These are **two independent demos**. Each starts its own server and client,
uses a fresh temporary SQLite database, and cleans up when it exits. Run
either one first.

| Demo | Entry point | What stays online between requests |
| --- | --- | --- |
| [Live chat](#live-chat) | [`main.ts`](main.ts) | One process holds SQLite and the WebSocket connections. |
| [Cached chat](cache/README.md) | [`cache/main.ts`](cache/main.ts) | The gateway holds the WebSockets. A separate SQLite worker starts on a cache miss or write, then exits. |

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

## Cached chat

```sh
npm --prefix packages run example:cache
```

Watch `wakes` stay at 1 when the client subscribes. The
[cached chat walkthrough](cache/README.md) explains the counters, the
temporary file store and the optional S3 setup.
