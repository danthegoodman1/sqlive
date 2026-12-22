import assert from 'node:assert/strict'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { LiveDb } from '@danthegoodman/sqlive'
import { defineApp, mutation, PublicError, query } from '@danthegoodman/sqlive-server'
import { z } from 'zod'
import { copy } from '../server/dist/isolate.js'

const any = x => x
const tick = () => new Promise(resolve => setImmediate(resolve))

// Handlers and parsers that change whatever they are given.
const queries = {
  window: query({
    args: any,
    handler: ({ db }, args) => db.query('SELECT id, body FROM messages WHERE room = ? ORDER BY id DESC LIMIT ?', [args.room, args.n++]).reverse(),
  }),
  next: query({
    args(input) {
      input.room = (input.room + 1) % 4
      return input
    },
    handler: ({ db }, { room }) => db.query('SELECT count(*) n FROM messages WHERE room = ?', [room])[0].n,
  }),
  defaults: query({
    args: z.object({ room: z.number(), filter: z.object({ rooms: z.array(z.number()) }).default({ rooms: [] }) }),
    handler({ db }, { room, filter }) {
      filter.rooms.push(room)
      const [{ n }] = db.query('SELECT count(*) n FROM messages WHERE room IN (SELECT value FROM json_each(?))', [JSON.stringify(filter.rooms)])
      return [filter.rooms, n]
    },
  }),
  remembered: query({
    args: any,
    handler: ({ db, request }) => request.rooms ??= db.query('SELECT count(*) n FROM rooms WHERE owner = ?', [request.headers.get('x-user')])[0].n,
  }),
  header: query({
    args: any,
    handler({ db, request }) {
      const id = Number(request.headers.get('x-id')) + 1
      request.headers.set('x-id', String(id))
      return db.query('SELECT body FROM messages WHERE id = ?', [id])[0]?.body ?? null
    },
  }),
  late: query({
    args: any,
    handler(context, { room }) {
      const { n } = context.db.query('SELECT count(*) n FROM messages WHERE room = ?', [room])[0]
      return { n, get user() { return n % 2 ? context.request.headers.get('x-user') : 'all' } }
    },
  }),
  owned: query({
    args: any,
    handler(context, { room }) {
      const { owner } = context.db.query('SELECT owner FROM rooms WHERE id = ?', [room])[0] ?? {}
      return owner ? context.request.headers.get('x-user') === owner : 'public'
    },
  }),
  denied: query({
    args: any,
    handler({ db, request }, { room }) {
      const { owner } = db.query('SELECT owner FROM rooms WHERE id = ?', [room])[0] ?? {}
      if (owner && owner !== request.headers.get('x-user')) throw new PublicError('denied', 'Access denied', 403)
      return room
    },
  }),
  caught: query({
    args: any,
    handler({ db }) {
      try { return db.query('SELECT v FROM extra') } catch { return 'missing' }
    },
  }),
}

function setup(t, settings) {
  const dir = mkdtempSync(join(tmpdir(), 'sqlive-isolation-'))
  const db = new LiveDb(join(dir, 'app.db'), settings)
  db.writeSync(tx => tx.exec(`
    CREATE TABLE messages(id INTEGER PRIMARY KEY, room, body TEXT);
    CREATE TABLE rooms(id INTEGER PRIMARY KEY, owner);
    INSERT INTO messages VALUES (1, 1, 'one'), (2, 1, 'two'), (3, 2, 'three');
    INSERT INTO rooms VALUES (1, 'ann');
  `))
  const app = defineApp({
    db, queries,
    mutations: {
      post: mutation({
        args(input) {
          input.room += 1
          return input
        },
        handler: ({ tx }, { room }) => Number(tx.run('INSERT INTO messages(room, body) VALUES (?, ?)', [room, 'post']).changes) && room,
      }),
    },
  })
  t.after(() => { app.close(); db.close(); rmSync(dir, { recursive: true, force: true }) })
  return { app, db }
}

const requestFor = user => new Request('http://localhost/_sqlive/subscribe', { headers: { 'x-user': user } })

function open(app, request) {
  const updates = new Map()
  const peer = app.openSocket(request, {
    send(text) {
      const update = JSON.parse(text)
      updates.get(update.id).push(update)
    },
    close() {},
  })
  return {
    peer, updates,
    subscribe(id, name, args) {
      updates.set(id, [])
      peer.message(JSON.stringify({ type: 'subscribe', id, name, args }))
    },
    last: id => updates.get(id).at(-1),
  }
}

test('what a handler changes on the request reaches neither its next run nor its socket’s other subscriptions', async t => {
  const { app, db } = setup(t)
  const request = requestFor('ann')
  request.rooms = undefined
  request.session = { ids: [1] }
  const socket = open(app, request)
  socket.subscribe(1, 'remembered', {})
  socket.subscribe(2, 'header', {})
  socket.subscribe(3, 'header', {})
  db.writeSync(tx => tx.exec("DELETE FROM rooms; UPDATE messages SET body = body || '!'"))
  await tick()
  assert.equal(socket.last(1).data, 0)
  assert.equal(socket.last(2).data, 'one!')
  assert.equal(socket.last(3).data, 'one!')
  assert.equal(request.headers.get('x-id'), null)
})

test('a run’s request carries its URL, method, headers and the properties its host set', t => {
  const { db } = setup(t)
  const session = { roles: ['admin'] }
  const request = Object.assign(new Request('http://localhost/path?q=1', { headers: { cookie: 'a=b' } }), { session })
  const app = defineApp({
    db, mutations: {},
    queries: {
      seen: query({
        args: any,
        handler({ request }) {
          request.session.roles.push('extra')
          return [request instanceof Request, request.url, request.method, request.headers.get('cookie'), request.session.roles.length]
        },
      }),
    },
  })
  for (let run = 0; run < 2; run++) {
    assert.deepEqual(app.evaluate('seen', {}, request).data, [true, 'http://localhost/path?q=1', 'GET', 'a=b', 2])
  }
  assert.deepEqual(session, { roles: ['admin'] })
})

test('a query that fails runs again after any commit', async t => {
  const { app, db } = setup(t)
  const socket = open(app, requestFor('ann'))
  socket.subscribe(1, 'caught', {})
  assert.equal(socket.last(1).data, 'missing')
  db.writeSync(tx => tx.exec('CREATE TABLE extra(v); INSERT INTO extra VALUES (1)'))
  await tick()
  assert.deepEqual(socket.last(1).data, [{ v: 1 }])
  assert.equal(app.evaluate('caught', {}, requestFor('ann')).readSets.length, 1)
  db.writeSync(tx => tx.exec('DROP TABLE extra'))
  await tick()
  assert.equal(socket.last(1).data, 'missing')
  assert.equal(app.evaluate('caught', {}, requestFor('ann')).readSets.length, 1)
})

test('local calls leave the caller’s arguments as they were', async t => {
  const { app, db } = setup(t)
  const args = { room: 0 }
  for (let run = 0; run < 2; run++) assert.equal(app.evaluate('next', args, requestFor('ann')).data, 2)
  for (let run = 0; run < 2; run++) assert.equal((await app.mutate('post', args, requestFor('ann'))).data, 1)
  assert.deepEqual(args, { room: 0 })
  assert.equal(db.query('SELECT count(*) n FROM messages WHERE room = 1').rows[0].n, 4)
})

test('copies are deep, keep cycles and leave class instances alone', () => {
  class Point { x = 1 }
  const point = new Point()
  const value = { list: [{ a: 1 }], map: new Map([['k', [1]]]), set: new Set([point]), date: new Date(5), point }
  value.self = value
  value.again = value.list
  Object.defineProperty(value, '__proto__', { value: [2], enumerable: true })
  const made = copy(Object.freeze(value))
  assert.deepEqual(made, value)
  assert.equal(made.self, made)
  assert.equal(made.again, made.list)
  assert.equal(made.point, point)
  made.list[0].a = 2
  made.map.get('k').push(2)
  made.date.setTime(6)
  assert.deepEqual([value.list[0].a, value.map.get('k'), value.date.getTime()], [1, [1], 5])
  let deep = []
  for (let depth = 0; depth < 100_000; depth++) deep = [deep]
  assert.ok(Array.isArray(copy(deep)))
})

test('seeded viewers of handlers that change what they are given each hold what a fresh run returns', async t => {
  for (let seed = 0; seed < 12; seed++) {
    let state = seed * 7919 + 1
    const random = n => {
      state = (Math.imul(state, 1664525) + 1013904223) >>> 0
      return (state >>> 16) % n
    }
    const { app, db } = setup(t, random(2) ? { logCapacity: 1 + random(3) } : {})
    const users = ['ann', 'bo']
    const write = tx => {
      for (let i = random(3); i >= 0; i--) {
        const choice = random(10)
        if (choice < 4) tx.run('INSERT INTO messages(room, body) VALUES (?, ?)', [random(4), 'b' + random(9)])
        else if (choice < 6) tx.run('UPDATE messages SET body = ?, room = ? WHERE id = ?', ['b' + random(9), random(4), 1 + random(12)])
        else if (choice < 7) tx.run('DELETE FROM messages WHERE id = ?', [1 + random(12)])
        else if (choice < 8) tx.run('INSERT OR REPLACE INTO rooms VALUES (?, ?)', [random(4), users[random(2)]])
        else if (choice < 9) tx.run('DELETE FROM rooms WHERE id = ?', [random(4)])
        else tx.exec(random(2) ? 'DROP TABLE IF EXISTS extra' : 'CREATE TABLE IF NOT EXISTS extra(v); INSERT INTO extra VALUES (1)')
      }
    }
    const sockets = []
    for (let step = 0; step < 40; step++) {
      if (sockets.length < 4 && random(3) === 0) {
        const user = users[random(2)]
        sockets.push({ user, viewers: new Map(), ...open(app, requestFor(user)) })
      } else if (sockets.length && random(12) === 0) {
        sockets.splice(random(sockets.length), 1)[0].peer.close()
      }
      if (sockets.length) {
        const { viewers, subscribe } = sockets[random(sockets.length)]
        const names = Object.keys(queries)
        const viewer = { name: names[random(names.length)], args: { room: random(4), n: random(4), pad: 'p'.repeat(2_000 * random(2)) } }
        viewers.set(step, viewer)
        subscribe(step, viewer.name, viewer.args)
      }
      if (random(2)) for (let i = random(4); i >= 0; i--) db.writeSync(write)
      else {
        await Promise.all(Array.from({ length: 1 + random(4) }, () => db.write(async tx => {
          write(tx)
          await null
          write(tx)
        })))
      }
      await tick()
      for (const { user, viewers, last } of sockets) {
        for (const [id, { name, args }] of viewers) {
          const { data, error } = last(id)
          const label = `seed ${seed}, step ${step}, ${name}`
          if (error) {
            assert.deepEqual([name, error.code], ['denied', 'denied'], label)
            viewers.delete(id)
          } else {
            assert.deepEqual(data, JSON.parse(JSON.stringify(app.evaluate(name, args, requestFor(user)).data)), label)
          }
        }
      }
    }
  }
})
