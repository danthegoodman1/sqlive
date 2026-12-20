import { fork } from 'node:child_process'
import { once } from 'node:events'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createServer } from '@danthegoodman/sqlive-server/node'
import { gateway } from './gateway.js'
import { launcher } from './launch.js'

const dir = mkdtempSync(join(tmpdir(), 'sqlive-confidential-'))
const relay = gateway(launcher(dir))
const server = createServer(relay)
try {
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  const address = server.address()
  if (!address || typeof address === 'string') throw new Error('Expected a TCP port')
  const url = 'http://127.0.0.1:' + address.port
  const peer = fork(new URL('client.js', import.meta.url), [url, dir], { timeout: 15_000 })
  // Simulate a quiet period without making the demo wait for a timer.
  peer.once('message', async () => {
    await relay.sleep()
    console.log('Worker asleep', relay.stats)
    peer.send('asleep')
  })
  const [code] = await once(peer, 'close')
  if (code !== 0) throw new Error('Client failed')
  console.log('Gateway', relay.stats)
} finally {
  relay.close()
  server.close()
  await relay.drain()
  rmSync(dir, { recursive: true, force: true })
}
