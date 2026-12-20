// Only this process opens SQLite. It receives neither storage URLs nor keys.
import { on } from 'node:events'
import { LiveDb } from '@danthegoodman/sqlive'
import type { Failure, Result } from '@danthegoodman/sqlive-protocol'
import { PublicError } from '@danthegoodman/sqlive-server'
import { chat, schema, type ChatApi, type Message } from '../app.js'

export type Page = Result<Message[]> & { readSet: string }
export type Mutation = { reply: Result | Failure, event?: string }
type Job = 'version' | { name: 'recent', args: ChatApi['queries']['recent']['args'] }
  | { name: 'post', args: ChatApi['mutations']['post']['args'] }

const inbox = on(process, 'message', { close: ['disconnect'] })
const db = new LiveDb(process.argv[2]!)
if (!db.version) db.writeSync(tx => tx.exec(schema))
const app = chat(db)
const changes = db.changes()
const local = new Request('http://localhost')

async function run(call: Job): Promise<Page | Mutation | number> {
  if (call === 'version') return db.version
  if (call.name === 'recent') {
    const { data, version, readSets } = app.evaluate('recent', call.args, local)
    // The chat handler issues exactly one SELECT.
    return { data, version, readSet: readSets[0]!.serialize().toString('base64') }
  }

  let reply
  try { reply = await app.mutate('post', call.args, local) }
  catch (error) {
    if (!(error instanceof PublicError)) throw error
    return { reply: { error: { code: error.code, message: error.message } } }
  }
  // Lag after a successful commit calls for a reset through the committed version.
  try { return { reply, event: changes.tryNext()?.serialize().toString('base64') } }
  catch (error) {
    if ((error as { code?: string }).code === 'ERR_SQLIVE_LAGGED') return { reply }
    throw error
  }
}

try {
  for await (const [call] of inbox) {
    if (call === 'sleep') break
    process.send!({ result: await run(call) })
  }
} finally {
  changes.close()
  app.close()
  db.close()
  if (process.connected) process.disconnect!()
}
