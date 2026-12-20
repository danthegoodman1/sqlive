import type { LiveDb } from '@danthegoodman/sqlive'
import { defineApp, query, mutation, type ApiOf, type Handlers } from '@danthegoodman/sqlive-server'
import { createClient } from '@danthegoodman/sqlive-client'
import type { Chat, Message } from './browser/shared.js'

declare const db: LiveDb
declare const room: { parse(input: unknown): { room: number } }
declare const postArgs: (input: unknown) => { room: number, body: string }

const recent = query({
  args: room,
  handler: ({ db }, args) => {
    // @ts-expect-error inferred validator output has no body
    args.body
    // @ts-expect-error no writes available inside a query
    db.write
    return db.query<Message>('SELECT id, body FROM messages WHERE room = ?', [args.room])
  },
})

const post = mutation({
  args: postArgs,
  handler: async ({ tx }, args) =>
    Number(tx.run('INSERT INTO messages(room,body) VALUES (?,?)', [args.room, args.body]).lastInsertRowid),
})

const ops = { queries: { recent }, mutations: { post } } satisfies Handlers<Chat>
const app = defineApp({ db, ...ops })
type AppApi = ApiOf<typeof app>
const client = createClient<AppApi>({ url: 'http://localhost' })
const messages: Message[] = await client.query('recent', { room: 1 })
const id: number = await client.mutate('post', { room: 1, body: 'hi' })
client.subscribe('recent', { room: id }, rows => {
  rows[0]?.body.toUpperCase()
  // @ts-expect-error invalid result property
  rows[0]?.other
}, error => console.error(error.code))

// @ts-expect-error typos must fail
client.query('recnet', { room: 1 })
// @ts-expect-error a mutation cannot be subscribed to
client.subscribe('post', { room: 1, body: 'hi' }, () => {}, () => {})
// @ts-expect-error wrong argument type
client.query('recent', { room: '1' })
// @ts-expect-error wrong mutation argument
client.mutate('post', { room: 1, text: 'hi' })
// @ts-expect-error result type cannot drift
const bad: string = await client.mutate('post', { room: 1, body: 'hi' })
// @ts-expect-error a mutation cannot be registered as a query
defineApp({ db, queries: { post }, mutations: {} })
// @ts-expect-error shared result signature excludes strings
const wrong: Handlers<Chat>['queries']['recent'] = query({ args: room, handler: () => 'wrong' })
const needsBody = query({ args: postArgs, handler: () => [] as Message[] })
// @ts-expect-error the client calling recent only promises to send a room
const incompatible: Handlers<Chat>['queries']['recent'] = needsBody
const stricter = mutation({ args: () => ({ room: 1, body: 'hi', userId: 1 }), handler: () => 1 })
// @ts-expect-error the shared mutation contract has no required userId
const incompatibleMutation: Handlers<Chat>['mutations']['post'] = stricter
// @ts-expect-error argument validation must finish before the handler starts
mutation({ args: async () => 1, handler: () => 1 })
// @ts-expect-error queries have a synchronous snapshot
query({ args: room, handler: async () => 1 })
