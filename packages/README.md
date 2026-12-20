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

The test command includes the [chat example](example/main.ts), strict TypeScript
checks, an HTTP/WebSocket round trip and seeded subscription tests. The example
starts a loopback server on a free port, posts a message and receives it over a
subscription. It removes its temporary database when it exits.

## Infer a client from the server

The [server example](example/app.ts) uses a parser to validate each argument
and infer its type. A schema with a synchronous `parse` method works too.
Each query declares its row type and returns the JSON data the client will see.

```ts
import { LiveDb } from '@danthegoodman/sqlive'
import { defineApp, query, mutation, type ApiOf } from '@danthegoodman/sqlive-server'
import { createServer } from '@danthegoodman/sqlive-server/node'

const db = new LiveDb('chat.db')
db.writeSync(tx => tx.exec(
  'CREATE TABLE IF NOT EXISTS messages (id INTEGER PRIMARY KEY, body TEXT)',
))

const recent = query({
  args(value: unknown) {
    if (typeof value !== 'number' || !Number.isInteger(value) || value < 1 || value > 50) {
      throw new Error('Expected a limit between 1 and 50')
    }
    return value
  },
  handler: ({ db }, limit) =>
    db.query<{ id: number, body: string }>('SELECT id, body FROM messages ORDER BY id DESC LIMIT ?', [limit]),
})

const post = mutation({
  args(value: unknown) {
    if (typeof value !== 'string' || !value.trim()) throw new Error('Expected text')
    return value
  },
  handler: ({ tx }, body) => tx.run('INSERT INTO messages (body) VALUES (?)', [body]).changes,
})

const app = defineApp({ db, queries: { recent }, mutations: { post } })
export type ChatApi = ApiOf<typeof app>
createServer(app).listen(3000, '127.0.0.1')
```

In the browser, a type-only import disappears from the JavaScript output.

```ts
import { createClient } from '@danthegoodman/sqlive-client'
import type { ChatApi } from './app.js'

const client = createClient<ChatApi>({ url: location.origin })
const messages = await client.query('recent', 10)
const stop = client.subscribe('recent', 10, (rows, version) => {
  console.log(version, rows.map(row => row.body))
}, console.error)
const count = await client.mutate('post', 'Hello')
stop()
client.close()
```

TypeScript checks operation names, argument shapes, results and subscription
callbacks. An attempt to subscribe to `post`, pass a string limit or access a
missing row field fails at compile time. The SQL row generic describes what
you expect SQLite to return. SqLive does not infer column types from SQL.

## Share an explicit contract instead

For separate projects, put plain types in a shared file with no Node dependencies.

```ts
import type { Operation } from '@danthegoodman/sqlive-protocol'

export type ChatApi = {
  queries: { recent: Operation<number, { id: number, body: string }[]> }
  mutations: { post: Operation<string, number> }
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

See [the server checks](test/contracts.ts) and [the browser-only project](test/browser)
for examples including expected type errors.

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
