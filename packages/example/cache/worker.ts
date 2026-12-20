// One invocation per cache miss or mutation. Only this process opens SQLite.
import { existsSync, readFileSync } from 'node:fs'
import { LiveDb, ReadSet } from '@danthegoodman/sqlive'
import { paths, type Call, type Failure, type Result } from '@danthegoodman/sqlive-protocol'
import { PublicError } from '@danthegoodman/sqlive-server'
import { chat, type Message } from '../app.js'

type Page = { data: Message[], readSets: string[] }
export type Cache = { version: number, pages: Record<string, Page> }
export type WorkerReply = { cache: Cache, updated: string[], reply?: Result | Failure }

const { cache, call }: { cache: Cache, call: Call } = JSON.parse(readFileSync(0, 'utf8'))
const path = process.argv[2]!
const fresh = !existsSync(path)
const db = new LiveDb(path)
if (fresh) db.writeSync(tx => tx.exec('CREATE TABLE messages (id INTEGER PRIMARY KEY, room INTEGER, body TEXT)'))
const app = chat(db)
const before = db.version
const changes = db.changes()
const result: WorkerReply = { cache, updated: [] }
try {
  const keys = new Set(Object.keys(cache.pages))
  if (call.name === 'recent') {
    keys.add(JSON.stringify(call.args))
  } else {
    const response = await app.fetch(new Request('http://localhost' + paths.mutate, {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(call),
    }))
    result.reply = await response.json()
  }

  // This app commits at most once per wake. The event log lives in memory,
  // so refresh all pages if the last stored version missed a commit.
  const event = changes.tryNext()
  function needsQuery(page?: Page) {
    if (!page || fresh || cache.version !== before) return true
    if (!event) return db.version !== before
    return page.readSets.some(bytes => ReadSet.deserialize(Buffer.from(bytes, 'base64')).intersects(event))
  }

  for (const key of keys) {
    if (!needsQuery(cache.pages[key])) continue
    const { data, readSets } = app.evaluate('recent', JSON.parse(key), new Request('http://localhost'))
    cache.pages[key] = { data, readSets: readSets.map(set => set.serialize().toString('base64')) }
    result.updated.push(key)
  }
  cache.version = db.version
} catch (error) {
  if (!(error instanceof PublicError)) throw error
  result.reply = { error: { code: error.code, message: error.message } }
} finally {
  changes.close()
  app.close()
  db.close()
}
process.stdout.write(JSON.stringify(result))
