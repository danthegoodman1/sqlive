import { once } from 'node:events'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createClient } from '@danthegoodman/sqlive-client'
import { createServer } from '@danthegoodman/sqlive-server/node'
import type { ChatApi, Message } from '../app.js'
import { gateway } from './gateway.js'
import { hypervisor } from './hypervisor.js'
import { recentQuery } from './key.js'
import { fileStore, objectName, s3Store } from './store.js'

const args = { room: 7 }
const { key } = recentQuery(args)!
if (process.argv.includes('--key')) {
  console.log(objectName(key))
  process.exit(0)
}
const { SQLIVE_CACHE_GET_URL: getUrl, SQLIVE_CACHE_PUT_URL: putUrl } = process.env
if (Boolean(getUrl) !== Boolean(putUrl)) throw new Error('Provide both cache URLs or neither')
const s3 = getUrl && putUrl ? s3Store(key, getUrl, putUrl) : undefined
const dir = mkdtempSync(join(tmpdir(), 'sqlive-cache-'))
const store = s3 ?? fileStore(dir)
let server: ReturnType<typeof createServer> | undefined
try {
  const host = await hypervisor(join(dir, 'chat.db'), store.put)
  const app = gateway(host, store.get)
  server = createServer(app)
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  const address = server.address()
  if (!address || typeof address === 'string') throw new Error('Expected a TCP port')
  const client = createClient<ChatApi>({ url: 'http://127.0.0.1:' + address.port })
  try {
    await client.query('recent', args)
    console.log('Cold query, SQLite worker exited', app.stats)
    const updates = new ReadableStream<Message[]>({
      start(stream) {
        client.subscribe('recent', args, rows => stream.enqueue(rows), error => stream.error(error))
      },
    }).getReader()
    console.log('Subscribed from memory, SQLite still offline', (await updates.read()).value, app.stats)
    await client.mutate('post', { room: 8, body: 'Other room' })
    console.log('Room 8 committed', app.stats)
    const reply = await client.mutate('post', { ...args, body: 'Hello SqLive' })
    console.log('Room 7 committed', reply)
    console.log('Live update', (await updates.read()).value, app.stats)
    console.log('Read back from memory', await client.query('recent', args), app.stats)
  } finally {
    client.close()
    await app.drain()
  }
} finally {
  server?.close()
  rmSync(dir, { recursive: true, force: true })
}
