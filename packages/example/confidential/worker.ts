// One tenant, one wake. The only process that opens the two SQLite files.
import { once } from 'node:events'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { LiveDb } from '@danthegoodman/sqlive'
import { isReply, paths } from '@danthegoodman/sqlive-protocol'
import { chat } from '../app.js'
import { catalog } from './catalog.js'
import { channel, type Envelope, type Page } from './channel.js'

export type Job = { kind: 'read' | 'write', request: Envelope }
export type Output = { ack: Page } | { affected: string[] } | { pages: Page[] }

function send(value: Output) { process.send!(value) }

const dir = process.argv[2]!
const [{ kind, request }] = await once(process, 'message') as [Job]
const keys = channel(readFileSync(join(dir, 'keys')))
const db = new LiveDb(join(dir, 'chat.db'))
if (!db.version) db.writeSync(tx => tx.exec('CREATE TABLE messages (id INTEGER PRIMARY KEY, room INTEGER, body TEXT)'))
const registrations = catalog(join(dir, 'queries.db'))
const app = chat(db)

function evaluate(id: string, args: { room: number, limit: number }) {
  const { data, version, readSets } = app.evaluate('recent', args, new Request('http://localhost'))
  registrations.save(id, args, readSets[0]!)
  return keys.snapshot(id, version, data)
}

async function post() {
  const changes = db.changes()
  try {
    const response = await app.fetch(new Request('http://localhost' + paths.mutate, {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ name: 'post', args: keys.writeArgs(request) }),
    }))
    const reply: unknown = await response.json()
    if (!isReply(reply) || 'error' in reply) throw new Error('Rejected mutation')
    send({ ack: keys.ack(request.id, reply.version, reply.data) })

    // Match after acknowledging commit. Raw row changes never cross the IPC boundary.
    const event = changes.tryNext()
    if (event?.version !== reply.version) throw new Error('Missing commit')
    const hits = registrations.affected(event)
    if (!hits.length) return []
    const answer = once(process, 'message')
    send({ affected: hits.map(row => row.id) })
    const [active] = await answer as [string[]]
    const wanted = new Set(active)
    const pages: Page[] = []
    registrations.batch(() => {
      for (const { id, room, count } of hits) {
        if (wanted.has(id)) pages.push(evaluate(id, { room, limit: count }))
        else registrations.remove(room, id)
      }
    })
    return pages
  } finally {
    changes.close()
  }
}

try {
  const pages = kind === 'read' ? [evaluate(request.id, keys.readArgs(request))] : await post()
  send({ pages })
} finally {
  app.close()
  db.close()
  registrations.close()
  process.disconnect!()
}
