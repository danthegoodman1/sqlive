import { createClient } from '@danthegoodman/sqlive-client'
import type { ChatApi } from './app.js'

// Only the client and protocol packages are imported at runtime.
export async function sendAndWatch(url: string) {
  const client = createClient<ChatApi>({ url })
  try {
    const room = 7
    const before = await client.query('recent', { room })
    console.log('Before', before)
    await new Promise<void>((resolve, reject) => {
      client.subscribe('recent', { room }, messages => {
        const message = messages[0]
        if (message) {
          console.log('Received', message.body)
          resolve()
        } else {
          client.mutate('post', { room, body: 'Hello SqLive' }).catch(reject)
        }
      }, reject)
    })
  } finally {
    client.close()
  }
}
