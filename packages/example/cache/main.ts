import { randomBytes } from 'node:crypto'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { recentQuery } from './key.js'
import { watchRoom, withGateway } from './serve.js'
import { encryptedSnapshots, fileStore, s3Store } from './store.js'

const args = { room: 7 }
const { key } = recentQuery(args)!
const { SQLIVE_CACHE_GET_URL: getUrl, SQLIVE_CACHE_PUT_URL: putUrl, SQLIVE_CACHE_KEY: secret } = process.env
if (Boolean(getUrl) !== Boolean(putUrl)) throw new Error('Provide both cache URLs or neither')
if ((getUrl || process.argv.includes('--key')) && !secret) throw new Error('Set SQLIVE_CACHE_KEY for S3')
if (secret && !/^[a-f0-9]{128}$/i.test(secret)) throw new Error('Expected a 64-byte hex SQLIVE_CACHE_KEY')
const snapshots = encryptedSnapshots(secret ? Buffer.from(secret, 'hex') : randomBytes(64))
const name = snapshots.name(key)
if (process.argv.includes('--key')) {
  console.log(name)
  process.exit(0)
}
const dir = mkdtempSync(join(tmpdir(), 'sqlive-cache-'))
const store = snapshots.wrap(getUrl && putUrl ? s3Store(name, getUrl, putUrl) : fileStore(dir))
try {
  await withGateway(join(dir, 'chat.db'), store, async (client, app) => {
    await client.query('recent', args)
    await app.sleep() // Simulate a quiet period before the subscription.
    console.log('Cold query, SQLite worker exited', app.stats)
    const updates = watchRoom(client, args.room)
    console.log('Subscribed from memory, SQLite still offline', (await updates.read()).value, app.stats)
    await client.mutate('post', { room: 8, body: 'Other room' })
    console.log('Room 8 committed', app.stats)
    const reply = await client.mutate('post', { ...args, body: 'Hello SqLive' })
    console.log('Room 7 committed', reply)
    console.log('Live update', (await updates.read()).value, app.stats)
    console.log('Read back from memory', await client.query('recent', args), app.stats)
  })
} finally {
  rmSync(dir, { recursive: true, force: true })
}
