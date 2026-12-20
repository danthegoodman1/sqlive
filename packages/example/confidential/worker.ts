// Only the tenant worker opens SQLite. Read sets and commit rows stay here.
import { on } from 'node:events'
import { readFileSync, statSync } from 'node:fs'
import { join } from 'node:path'
import { LiveDb, ReadSetStore } from '@danthegoodman/sqlive'
import { chat, schema } from '../app.js'
import { channel, type Envelope, type Page } from './channel.js'

export type Job = { kind: 'read' | 'write', request: Envelope, forget?: string[] }
export type Notice = { ack: Page } | { affected: string[] }
type Output = Notice | { result: Page[] | null } | { reset: true }

const dir = process.argv[2]!
const inbox = on(process, 'message', { close: ['disconnect'] })
const send = (message: Output) => process.send!(message)
const keys = channel(readFileSync(join(dir, 'keys')))
const db = new LiveDb(join(dir, 'chat.db'))
if (!db.version) db.writeSync(tx => tx.exec(schema))
const catalog = join(dir, 'queries.db')
if (!statSync(catalog, { throwIfNoEntry: false })?.size) send({ reset: true })
const store = new ReadSetStore(catalog)
const app = chat(db)
const changes = db.changes()
const local = new Request('http://localhost')

function read(request: Envelope, args = keys.readArgs(request)) {
  const { data, version, readSets } = app.evaluate('recent', args, local)
  store.set(request.id, readSets)
  return keys.snapshot(request.id, version, data)
}

async function write(request: Envelope, args: ReturnType<typeof keys.writeArgs>) {
  const reply = await app.mutate('post', args, local)
  send({ ack: keys.ack(request.id, reply.version, reply.data) })

  const event = changes.tryNext()
  if (event?.version !== reply.version) throw new Error('Missing commit')
  const affected = store.affected(event)
  if (!affected.length) return []
  send({ affected })
  // The relay returns the original encrypted queries with live listeners.
  const [active] = (await inbox.next()).value as [Envelope[]]
  const idle = new Set(affected)
  for (const { id } of active) {
    if (!idle.delete(id)) throw new Error('Unexpected refresh')
  }
  for (const id of idle) store.set(id, [])
  return active.map(request => read(request))
}

function decode({ kind, request }: Job) {
  if (kind === 'read') return { kind, args: keys.readArgs(request) }
  return { kind, args: keys.writeArgs(request) }
}

try {
  let jobs = 0
  for await (const [job] of inbox) {
    if (job === 'sleep') break
    const { request, forget } = job as Job
    for (const id of forget ?? []) store.set(id, [])
    let input
    try { input = decode(job) } catch { send({ result: null }); continue }
    const pages = input.kind === 'read' ? [read(request, input.args)] : await write(request, input.args)
    // Only cache metadata is batched. Each mutation has already committed.
    if (++jobs % 64 === 0) store.flush()
    send({ result: pages })
  }
  store.flush()
} finally {
  changes.close()
  store.close()
  app.close()
  db.close()
  if (process.connected) process.disconnect!()
}
