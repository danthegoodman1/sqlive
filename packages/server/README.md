# @danthegoodman/sqlive-server

Expose named SQLite queries and mutations to a [typed browser client](https://github.com/danthegoodman1/sqlive/tree/main/packages/client).
Use Node 22.12 or later and install `@danthegoodman/sqlive` alongside this package.
This example uses Zod 4. Add `zod` to the server app to follow along.

```ts
import { LiveDb } from '@danthegoodman/sqlive'
import { defineApp, query, type ApiOf } from '@danthegoodman/sqlive-server'
import { createServer } from '@danthegoodman/sqlive-server/node'
import { z } from 'zod'

const db = new LiveDb('app.db')
const greet = query({
  args: z.object({ name: z.string().trim().min(1).default('world') }),
  handler: ({ db }, { name }) => db.query<{ greeting: string }>(
    "SELECT 'Hello, ' || ? AS greeting", [name],
  ),
})
const app = defineApp({ db, queries: { greet }, mutations: {} })
export type Api = ApiOf<typeof app>
createServer(app).listen(3000, '127.0.0.1')
```

See [the complete example](https://github.com/danthegoodman1/sqlive/tree/main/packages)
for mutations and sharing a contract with the client.

## Execution

- Pass a Zod schema to `args` for synchronous validation. The client supplies
  the schema's input type and the handler receives its output after defaults
  and transforms. In this example `client.query('greet', {})` uses `'world'`.
  Zod is optional. A synchronous parser function or object with `parse(value)`
  can validate arguments by throwing on invalid input.
- Only JSON values can cross the wire. Convert blobs,
  bigints and dates explicitly and return `null` for an empty result.
- A synchronous query receives `{ db, request }`. Each `db.query<Row>(sql, params)`
  returns rows and records its dependencies on the same SQLite snapshot. Keep
  queries deterministic and use this reader for every database dependency.
- A mutation receives `{ tx, request }` in a write transaction. It may be async.
  A thrown error or invalid result rolls back. Return only after your writes finish.
- The app indexes all reads on one change stream. It refreshes dependencies
  even if the data stays equal. Lag causes a fresh evaluation of every live query.
- After a commit, subscriptions with the same operation and arguments share one
  run of the handler and its JSON. A handler that reads `request`, as a permission
  check does, runs for each subscription. Take everything that varies by caller
  from `request` or the arguments. Subscribe messages over 1,024 characters
  each run alone.
- Each run gets its own copy of the arguments and of what the parser returns, so a
  parser or handler may change them in place. A copy covers plain objects, arrays,
  `Map`, `Set` and `Date`, and their getters run on the copy. Every run shares class
  instances and what a getter keeps outside its object, as in a variable.
- Handlers get the `request` your host passed. Once a query's result is encoded, SqLive
  undoes what the run did to the request's headers and its own string-named properties,
  so `request.user ??= load()` loads again on the next run. A mutation's changes stay,
  so it can save a session.
- Prepare a request, as by verifying its token, in your host before the first query. A
  query that prepares it once must keep both the result and the mark that it is done in
  string-named properties. With the mark in a `WeakSet`, the undo clears what the query
  stored but keeps the mark, so the next run finds no user, or the header the client sent.
- A query that defines a property on its request without `configurable: true` fails, as
  do later queries that read that request, since nothing can remove the property. Define
  it before the first query.
- In a query, leave unchanged what a request's properties hold, such as a session, since
  every run shares it. Load what depends on the database in each run. A value cached by
  request in a `WeakMap`, a private field, a setter's store or a symbol outlasts the
  run, and a run that finds it reads no rows, so no commit refreshes it.
- A handler that catches a failed query and returns a result runs again after any
  commit, since SQLite does not say which rows would mend the query.
- Trusted workers can call the same typed operations locally.
  `app.evaluate(name, args, request)` returns `{ data, version, readSets }`
  synchronously. Keep these native read sets private as they can contain bound
  parameters. `await app.mutate(name, args, request)` returns `{ data, version }`
  after commit. Both run the usual parsers and handlers and propagate errors
  to the caller. A getter in `data` runs when you read it, after the undo above.
  Supply the authenticated request and keep private errors local.
- The app owns its subscriptions. Call `app.close()` on shutdown and close the
  HTTP server and database separately.

## HTTP and WebSockets

Only named operations are exposed. Validate permissions in every handler using
`request`. Subscriptions receive the original upgrade request on each evaluation.
Throw `new PublicError(code, message, status)` to expose a controlled error.
Unexpected errors reach `onError` and return a generic error to the client.

Use `app.fetch(request)` with a Fetch-compatible host. Supply a separate `fetch`
option to `defineApp` for other paths, for example a Hono app's `fetch` handler.
The Node adapter handles WebSocket upgrades and checks browser origins.
Set `createServer(app, { origin: 'https://chat.example.com' })` behind a TLS proxy.
A custom host must authenticate upgrades, check origins, and pass text messages
and disconnects to the peer returned by `app.openSocket(request, { send, close })`.
The Node adapter limits inbound calls and messages to 1 MiB. The app limits each
subscribe message to 65,536 characters and each socket to 256 active subscriptions.

This runtime keeps subscriptions in the process hosting the database. Restarted
clients resubscribe for a fresh result. Durable cache publication and tenant
routing belong to the deployment layer.
