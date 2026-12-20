# SqLive TypeScript SDK

Register named, validated queries and mutations once. A browser client can then
call them over HTTP and subscribe over a shared WebSocket. The server tracks
reads and reruns affected queries after SQLite commits.

| Package | Role |
| --- | --- |
| [`@danthegoodman/sqlive-server`](server) | Defines the app, exposes a Fetch handler and offers a Node HTTP/WebSocket adapter |
| [`@danthegoodman/sqlive-client`](client) | Browser client with type-checked calls, subscriptions and reconnects |
| [`@danthegoodman/sqlive-protocol`](protocol) | Transport types, JSON validation and the shared API contract |

## Try it locally

Use Node 22.12 or later, npm and the repository's Rust build prerequisites.
From the repository root, build the native binding and run the SDK tests.

```sh
(cd crates/node && npm ci && npm run build)
cd packages
npm ci
npm test
```

The tests run [live chat](example/README.md#live-chat), strict TypeScript
checks, HTTP and WebSocket integration tests and seeded subscription tests.
See [three ways to run chat](example/README.md) to try each example on its own.

## Cached chat with SQLite offline

For a shared store, start with the [second demo](example/cache/README.md).
The trusted gateway matches commits in memory, encrypts snapshots for
storage and decrypts them on demand. The client API stays the same.
The SQLite worker serves a burst and sleeps. After setup, run it from
`packages/`.

```sh
npm run example:cache
```

See [Scaling WebSocket gateways](../docs/gateways.md) for a design with
one SQLite writer and independent subscription indexes across processes.

## Confidential chat

Use the [third demo](example/confidential/README.md) when the gateway
must also be unable to read results. Only the tenant worker matches
changes. It feeds the read sets from
`app.evaluate` to a private `ReadSetStore` and acknowledges `app.mutate`
as soon as SQLite commits. The gateway routes encrypted pages by opaque ID
and serves hits during sleep. Run from `packages/` after setup.

```sh
npm run example:confidential
npm run bench:confidential -- 10000
```

See the [benchmark guide](bench/README.md) for burst, history, range and cold storage tests.

## Infer a client from Zod schemas and server handlers

The [chat server](example/app.ts) uses Zod 4 to validate arguments. Install
`zod` in your server app to use this example. The SDK itself has no Zod
dependency. Pass schemas directly to `args` and let TypeScript infer the
handler parameters and the client API.

```ts
import { LiveDb } from '@danthegoodman/sqlive'
import { defineApp, query, mutation, type ApiOf } from '@danthegoodman/sqlive-server'
import { createServer } from '@danthegoodman/sqlive-server/node'
import { z } from 'zod'

const db = new LiveDb('chat.db')
db.writeSync(tx => tx.exec(
  'CREATE TABLE IF NOT EXISTS messages (id INTEGER PRIMARY KEY, room INTEGER, body TEXT)',
))

const room = z.object({ room: z.number().int().positive() })
const recent = query({
  args: room.extend({ limit: z.number().int().min(1).max(50).default(50) }),
  handler: ({ db }, { room, limit }) => db.query<{ id: number, body: string }>(
    'SELECT id, body FROM messages WHERE room = ? ORDER BY id DESC LIMIT ?', [room, limit],
  ),
})

const post = mutation({
  args: room.extend({ body: z.string().trim().min(1) }),
  handler({ tx }, { room, body }) {
    tx.run('INSERT INTO messages (room, body) VALUES (?, ?)', [room, body])
    return { posted: true }
  },
})

const app = defineApp({ db, queries: { recent }, mutations: { post } })
export type ChatApi = ApiOf<typeof app>
createServer(app).listen(3000, '127.0.0.1')
```

In the browser, a type-only import disappears from the JavaScript output.
The client can omit `limit`. The handler always gets a number.

```ts
import { createClient } from '@danthegoodman/sqlive-client'
import type { ChatApi } from './app.js'

const client = createClient<ChatApi>({ url: location.origin })
const messages = await client.query('recent', { room: 7, limit: 10 })
const stop = client.subscribe('recent', { room: 7 }, (rows, version) => {
  console.log(version, rows.map(row => row.body))
}, console.error)
const { posted } = await client.mutate('post', { room: 7, body: 'Hello' })
stop()
client.close()
```

TypeScript checks operation names, argument shapes, results and subscription
callbacks. An attempt to subscribe to `post`, pass a string limit or access a
missing row field fails at compile time. The SQL row generic describes what
you expect SQLite to return. SqLive does not infer column types from SQL.

### Defaults and transforms

Queries, mutations and subscriptions take `z.input<typeof schema>` on the
client. Handlers receive `z.output<typeof schema>` after synchronous parsing.
For example, a room ID from a URL can arrive as a string and become a number.

```ts
const roomFromUrl = z.object({
  room: z.string().regex(/^\d+$/).transform(Number).pipe(z.number().int().positive()),
})
```

With this schema, `{ room: '7' }` reaches the handler as `{ room: 7 }`.
Validation failures return `invalid_args` before a query runs or a write begins.
Use JSON values for client arguments and handler results.

You can also supply a synchronous parser function or an object with
`parse(value: unknown)`. Throw to reject invalid input. SqLive reads the
input type from Standard Schema metadata when available. Otherwise it uses
the parser's return type on both sides.

## Share an explicit contract instead

For separate projects, put plain types in a shared file with no Node dependencies.

```ts
import type { Operation } from '@danthegoodman/sqlive-protocol'

export type ChatApi = {
  queries: { recent: Operation<{ room: number, limit?: number | undefined }, { id: number, body: string }[]> }
  mutations: { post: Operation<{ room: number, body: string }, { posted: boolean }> }
}
```

Use the same `createClient<ChatApi>` in the browser. Check server implementations
against the shared types with TypeScript's `satisfies` operator.

```ts
import type { Handlers } from '@danthegoodman/sqlive-server'
import type { ChatApi } from './shared.js'

const handlers = { queries: { recent }, mutations: { post } } satisfies Handlers<ChatApi>
const app = defineApp({ db, ...handlers })
```

See [the Zod checks](test/schemas.ts), [parser checks](test/contracts.ts) and
[browser-only project](test/browser) for examples including expected type errors.

## Release setup

The SDKs start at `0.1.0`. npm requires each package to exist before assigning
a trusted publisher. Until the first SDK tag exists, CI builds and tests the SDK
and continues publishing the native packages independently.

A maintainer with publish access to the npm scope can run the following from
`packages/` after building the binding and installing the workspace. The first
command performs a dry run. The second publishes all three packages from a clean
checkout of the tip of `main`, configures npm trust for `release.yml` and pushes
the shared starting tag `sdk-v0.1.0`. It requires an authenticated npm CLI with
`npm trust` support.

```sh
npm run bootstrap
npm run bootstrap -- --publish
```

Later releases use independent `protocol-v*`, `client-v*` and `server-v*` tags.
Changing the protocol updates both dependents' version ranges and publishes
the protocol first.
