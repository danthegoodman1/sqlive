// This project deliberately has no Node types.
import { createClient } from '@danthegoodman/sqlive-client'
import type { Chat } from './shared.js'

const client = createClient<Chat>({ url: 'https://example.com' })
client.subscribe('recent', { room: 1 }, (messages, version) => {
  messages[0]?.body.toUpperCase()
  version.toFixed()
  // @ts-expect-error row shape comes from the shared contract
  messages[0]?.title
}, error => error.code)
const id: number = await client.mutate('post', { room: 1, body: 'hi' })
// @ts-expect-error body is required
client.mutate('post', { room: id })
