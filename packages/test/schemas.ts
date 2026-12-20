import type { LiveDb } from '@danthegoodman/sqlive'
import { createClient } from '@danthegoodman/sqlive-client'
import { defineApp, mutation, query, type ApiOf, type Handlers, type Operation } from '@danthegoodman/sqlive-server'
import { z } from 'zod'

declare const db: LiveDb
declare const request: Request
const room = z.object({ room: z.string().regex(/^\d+$/).transform(Number) })
const page = room.extend({ limit: z.number().int().default(10) })
const message = room.extend({ body: z.string().trim().min(1) })

const recent = query({
  args: page,
  handler: (_, args) => {
    const parsed: z.output<typeof page> = args
    // @ts-expect-error handlers see the parsed number
    args.room.toUpperCase()
    return `Room ${parsed.room}, last ${args.limit.toFixed()} messages`
  },
})
const post = mutation({
  args: message,
  handler: async (_, { room, body }) => {
    // @ts-expect-error the mutation also receives a number
    room.trim()
    return room + body.length
  },
})

type Shared = {
  queries: { recent: Operation<z.input<typeof page>, string> }
  mutations: { post: Operation<{ room: string, body: string }, number> }
}

const handlers = { queries: { recent }, mutations: { post } } satisfies Handlers<Shared>
const app = defineApp({ db, ...handlers })
const client = createClient<ApiOf<typeof app>>({ url: 'http://localhost' })
const result: string = await client.query('recent', { room: '1' })
client.subscribe('recent', { room: '2', limit: 5 }, value => value.toUpperCase(), console.error)
const id: number = await client.mutate('post', { room: '1', body: result })
const snapshot: string = app.evaluate('recent', { room: '2' }, request).data

// @ts-expect-error clients send schema inputs, before the transform
client.query('recent', { room: 1 })
// @ts-expect-error a subscription requires the same input as a query
client.subscribe('recent', { room: id }, () => {}, console.error)
// @ts-expect-error a mutation requires the original room string
client.mutate('post', { room: 1, body: snapshot })
// @ts-expect-error the trusted evaluator also parses incoming arguments
app.evaluate('recent', { room: 1, limit: 3 }, request)
// @ts-expect-error the shared contract must describe the wire input
const wrong: Handlers<Shared>['queries']['recent'] = query({ args: z.object({ room: z.number() }), handler: () => '' })

const requiresExtra = query({
  args: page.extend({ token: z.string() }).transform(({ room, limit }) => ({ room, limit })),
  handler: () => '',
})
// @ts-expect-error the server cannot require a token missing from the shared input
const mismatch: Handlers<Shared>['queries']['recent'] = requiresExtra
