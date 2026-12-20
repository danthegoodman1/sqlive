import { once } from 'node:events'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { LiveDb } from '@danthegoodman/sqlive'
import { createServer } from '@danthegoodman/sqlive-server/node'
import { chat } from './app.js'
import { sendAndWatch } from './client.js'

const dir = mkdtempSync(join(tmpdir(), 'sqlive-chat-'))
const db = new LiveDb(join(dir, 'chat.db'))
db.writeSync(tx => tx.exec('CREATE TABLE messages (id INTEGER PRIMARY KEY, room INTEGER, body TEXT)'))
const app = chat(db)
const server = createServer(app)
try {
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  const address = server.address()
  if (!address || typeof address === 'string') throw new Error('Expected a TCP port')
  await sendAndWatch('http://127.0.0.1:' + address.port)
} finally {
  app.close()
  server.close()
  db.close()
  rmSync(dir, { recursive: true, force: true })
}
