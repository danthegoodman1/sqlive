import { randomBytes } from 'node:crypto'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { watchRoom, withGateway } from '../cache/serve.js'
import { encryptedSnapshots, type ObjectStore } from '../cache/store.js'

// Stand-in for shared storage. Only opaque names and ciphertext cross this boundary.
const objects = new Map<string, Buffer>()
const store: ObjectStore = {
  async get(name) {
    const bytes = objects.get(name)
    console.log('GET', name, bytes ? 'hit' : 'miss')
    return bytes
  },
  async put(name, bytes) {
    objects.set(name, bytes)
    console.log('Encrypted PUT', name, bytes.length, 'bytes')
  },
}

const dir = mkdtempSync(join(tmpdir(), 'sqlive-encrypted-'))
const database = join(dir, 'chat.db')
const secret = randomBytes(64) // Both gateways get the same keys for this tenant.
const snapshots = () => encryptedSnapshots(secret).wrap(store)

try {
  await withGateway(database, snapshots(), async client => {
    await client.mutate('post', { room: 7, body: 'First message' })
    console.log('Gateway A queried SQLite', await client.query('recent', { room: 7 }))
  })

  // Gateway A shut down and its worker exited. Gateway B starts with an empty index.
  await withGateway(database, snapshots(), async (client, app) => {
    const updates = watchRoom(client, 7)
    console.log('Gateway B restored the subscription', (await updates.read()).value, app.stats)
    await client.mutate('post', { room: 7, body: 'Live update' })
    console.log('Gateway B pushed fresh rows', (await updates.read()).value, app.stats)
  })
} finally {
  rmSync(dir, { recursive: true, force: true })
}
