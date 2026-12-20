import type { LiveDb } from '@danthegoodman/sqlive'
import { defineApp, mutation, query, type ApiOf } from '@danthegoodman/sqlive-server'
import { z } from 'zod'

export interface Message {
  id: number
  body: string
}

const room = z.object({ room: z.number().int().positive() })
export const recentArgs = room.extend({ limit: z.number().int().min(1).max(50).default(50) })
export const postArgs = room.extend({ body: z.string().trim().min(1) })

// Within a room, rowid order is message order. Stop after the latest LIMIT rows.
export const schema = `
  CREATE TABLE messages (id INTEGER PRIMARY KEY, room INTEGER, body TEXT);
  CREATE INDEX messages_by_room ON messages(room);
`

// Both SQLite and the snapshot cache use this exact statement and binding order.
export const recentSql = 'SELECT id, body FROM messages WHERE room = ? ORDER BY id DESC LIMIT ?'
export function recentParams({ room, limit }: z.output<typeof recentArgs>) {
  return [room, limit]
}

const recent = query({
  args: recentArgs,
  handler: ({ db }, args) => db.query<Message>(recentSql, recentParams(args)),
})

const post = mutation({
  args: postArgs,
  handler({ tx }, { room, body }) {
    tx.run('INSERT INTO messages (room, body) VALUES (?, ?)', [room, body])
    return { posted: true }
  },
})

export function chat(db: LiveDb) {
  return defineApp({ db, queries: { recent }, mutations: { post } })
}

export type ChatApi = ApiOf<ReturnType<typeof chat>>
