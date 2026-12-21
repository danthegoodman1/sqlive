import { once } from 'node:events'
import { createClient, type Client } from '@danthegoodman/sqlive-client'
import { createServer } from '@danthegoodman/sqlive-server/node'
import type { ChatApi, Message } from '../app.js'
import { gateway } from './gateway.js'
import { hypervisor } from './hypervisor.js'
import type { Snapshots } from './store.js'

// Each call starts with empty gateway memory. Only the trusted side gets
// the snapshot adapter. The client receives the ordinary chat URL.
export async function withGateway(database: string, snapshots: Snapshots,
  run: (client: Client<ChatApi>, app: ReturnType<typeof gateway>) => Promise<void>) {
  const host = await hypervisor(database, snapshots.put)
  const app = gateway(host, snapshots.get)
  const server = createServer(app).listen(0, '127.0.0.1')
  try {
    await once(server, 'listening')
    const address = server.address()
    if (!address || typeof address === 'string') throw new Error('Expected a TCP port')
    const client = createClient<ChatApi>({ url: 'http://127.0.0.1:' + address.port })
    try { await run(client, app) }
    finally { client.close() }
  } finally {
    await new Promise<void>(resolve => server.close(() => resolve()))
    try { await app.drain() } finally { await app.sleep() }
  }
}

export function watchRoom(client: Client<ChatApi>, room: number) {
  return new ReadableStream<Message[]>({
    start(stream) {
      client.subscribe('recent', { room }, rows => stream.enqueue(rows), error => stream.error(error))
    },
  }).getReader()
}
