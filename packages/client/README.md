# @danthegoodman/sqlive-client

A typed SqLive client for browsers and Node with Fetch and WebSocket support.

```ts
import { createClient } from '@danthegoodman/sqlive-client'
import type { ChatApi } from './app.js'

const client = createClient<ChatApi>({ url: location.origin })
const room = { room: 7 }
const rows = await client.query('recent', room)
const stop = client.subscribe('recent', room, (messages, version) => {
  console.log(messages, version)
}, console.error)
await client.mutate('post', { ...room, body: 'Hello' })
stop()
client.close()
```

Use a type-only import of the app's inferred API or a plain shared contract.
See the [working example](https://github.com/danthegoodman1/sqlive/tree/main/packages/example).

- `query` and `mutate` return the handler's JSON result. Both take an optional
  third `AbortSignal` argument. A failed request is never retried automatically.
- Subscriptions share one connection. Each receives a current result, then
  changes. A disconnect triggers backoff and a fresh snapshot for each live
  subscription. A snapshot can repeat after a reconnect.
- A server error rejects an HTTP call or ends that subscription with a
  `ClientError` carrying a `code`. Unsubscribe with the returned function.
  `client.close()` ends every subscription and cancels pending reconnects.
- Supply `fetch` and `webSocket` factories in the client options for custom
  transports. The URL specifies the origin. All SDK paths start at `/_sqlive/`.
  Same-origin browser requests can use session cookies.
