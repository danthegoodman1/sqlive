// Stand-in for a client provisioned out of band with the singleton's keys.
import { randomBytes } from 'node:crypto'
import { once } from 'node:events'
import { writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { createClient } from '@danthegoodman/sqlive-client'
import type { Message } from '../app.js'
import { channel, type WireApi } from './channel.js'

const secret = randomBytes(64)
writeFileSync(join(process.argv[3]!, 'keys'), secret, { flag: 'wx', mode: 0o600 })
const keys = channel(secret)
const client = createClient<WireApi>({ url: process.argv[2]! })
const request = keys.read({ room: 7 })

async function post(room: number, body: string) {
  const write = keys.write({ room, body })
  const receipt = keys.receipt(write, await client.mutate('write', write))
  console.log('Committed', receipt)
}

try {
  console.log('Cold read', keys.rows(request, await client.query('read', request)))
  process.send!('idle')
  await once(process, 'message')
  const updates = new ReadableStream<Message[]>({
    start(stream) {
      client.subscribe('read', request, page => stream.enqueue(keys.rows(request, page)), error => stream.error(error))
    },
  }).getReader()
  console.log('Subscribed while SQLite sleeps', (await updates.read()).value)
  await post(8, 'Other room')
  await post(7, 'Hello SqLive')
  console.log('Decrypted update', (await updates.read()).value)
} finally {
  client.close()
}
