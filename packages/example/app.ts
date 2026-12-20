import type { LiveDb } from '@danthegoodman/sqlive'
import { defineApp, mutation, query, type ApiOf } from '@danthegoodman/sqlive-server'

export interface Message {
  id: number
  body: string
}

function room(value: unknown) {
  if (!value || typeof value !== 'object' || !('room' in value) || typeof value.room !== 'number' ||
      !Number.isSafeInteger(value.room)) throw new Error('Expected a room number')
  return { room: value.room }
}

const recent = query({
  args: room,
  handler: ({ db }, { room }) => db.query<Message>(
    'SELECT id, body FROM messages WHERE room = ? ORDER BY id DESC LIMIT 50', [room],
  ),
})

const post = mutation({
  args(value: unknown) {
    if (!value || typeof value !== 'object' || !('body' in value) || typeof value.body !== 'string') {
      throw new Error('Expected a message body')
    }
    return { ...room(value), body: value.body }
  },
  handler({ tx }, { room, body }) {
    tx.run('INSERT INTO messages (room, body) VALUES (?, ?)', [room, body])
    return { posted: true }
  },
})

export function chat(db: LiveDb) {
  return defineApp({ db, queries: { recent }, mutations: { post } })
}

export type ChatApi = ApiOf<ReturnType<typeof chat>>
