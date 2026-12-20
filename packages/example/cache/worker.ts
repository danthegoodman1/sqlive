// One invocation for a mutation, a query, or recovery. Only this process opens SQLite.
import { existsSync, readFileSync } from 'node:fs'
import { LiveDb } from '@danthegoodman/sqlive'
import { paths, type Failure, type Result } from '@danthegoodman/sqlive-protocol'
import { chat, type ChatApi, type Message } from '../app.js'

export type Page = Result<Message[]> & { readSet: string }
export type Mutation = { reply: Result | Failure, event?: string }

type Job = { name: 'recent', args: ChatApi['queries']['recent']['args'] } | { name: 'post', args: unknown }
const call: Job | null = JSON.parse(readFileSync(0, 'utf8'))
const path = process.argv[2]!
const fresh = !existsSync(path)
const db = new LiveDb(path)
if (fresh) db.writeSync(tx => tx.exec('CREATE TABLE messages (id INTEGER PRIMARY KEY, room INTEGER, body TEXT)'))
const app = chat(db)

async function run(): Promise<Page | Mutation | number> {
  if (!call) return db.version
  if (call.name === 'recent') {
    const { data, version, readSets } = app.evaluate('recent', call.args, new Request('http://localhost'))
    // The chat handler issues exactly one SELECT.
    return { data, version, readSet: readSets[0]!.serialize().toString('base64') }
  }

  const changes = db.changes()
  try {
    const response = await app.fetch(new Request('http://localhost' + paths.mutate, {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(call),
    }))
    const reply: Result | Failure = await response.json()
    if ('error' in reply) return { reply }
    // Lag after a successful commit calls for a reset through the committed version.
    try {
      return { reply, event: changes.tryNext()?.serialize().toString('base64') }
    } catch (error) {
      if ((error as { code?: string }).code === 'ERR_SQLIVE_LAGGED') return { reply }
      throw error
    }
  } finally {
    changes.close()
  }
}

try {
  process.stdout.write(JSON.stringify(await run()))
} finally {
  app.close()
  db.close()
}
