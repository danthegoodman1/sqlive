import assert from 'node:assert/strict'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { runInNewContext } from 'node:vm'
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

// Calls a query, twice, whose handler is `read`.
function seen(t, request, read) {
  const { db } = setup(t)
  const app = defineApp({ db, mutations: {}, queries: { seen: query({ args: any, handler: ({ request }) => read(request) }) } })
  app.evaluate('seen', {}, request)
  return app.evaluate('seen', {}, request).data
}

test('a run’s request keeps hidden properties, symbols and references its host set', t => {
  const user = { name: 'ann', roles: ['reader'] }
  const principal = Symbol('principal')
  const request = Object.assign(requestFor('ann'), { user, allowed: new Set([user]), [principal]: user })
  request.context = { request, headers: request.headers }
  Object.defineProperty(request, 'hidden', { value: user })
  Object.defineProperty(request, 'session', { get() { return { user, id: this.headers.get('x-user') } } })
  Object.defineProperty(request, 'private', { get() { throw new Error('signed out') } })
  assert.deepEqual(seen(t, request, own => {
    own.user.roles.push('admin')
    own.headers.set('x-user', 'bo')
    assert.throws(() => own.private, /signed out/)
    return [own.allowed.has(own.user), own[principal] === own.user, own.hidden === own.user, own.session.user === own.user,
      own.session.id, own.user.roles.length, own.context.request === own, own.context.headers === own.headers, Object.keys(own)]
  }), [true, true, true, true, 'bo', 2, true, true, ['user', 'allowed', 'context']])
  assert.equal(request.headers.get('x-user'), 'ann')
  const quiet = new Request('http://localhost/', { mode: 'no-cors' })
  assert.equal(seen(t, quiet, own => own.mode), 'no-cors')
  assert.deepEqual(user.roles, ['reader'])
})

test('a session its host loads or replaces through accessors stays apart from what a run changes', t => {
  const { db } = setup(t)
  const app = defineApp({
    db, mutations: {},
    queries: {
      load: query({ args: any, handler: () => ({ user: 'ann', roles: [] }) }),
      visit: query({
        args: any,
        handler({ request }) {
          const { user, roles } = request.session
          roles.push('admin')
          request.session = { user: 'bo', roles }
          return [user, request.session.user, roles.length]
        },
      }),
    },
  })
  const request = requestFor('ann')
  let session
  Object.defineProperty(request, 'session', {
    get: () => session ??= app.evaluate('load', {}, requestFor('ann')).data,
    set(value) { session = value },
  })
  for (let run = 0; run < 3; run++) assert.deepEqual(app.evaluate('visit', {}, request).data, ['ann', 'bo', 1])
  assert.deepEqual(session, { user: 'ann', roles: [] })
})

test('a run’s request keeps what a class extending Request adds', t => {
  class Authenticated extends Request {
    #user = { roles: ['reader'] }
    get user() { return this.#user }
    allows(role) { return this.#user.roles.includes(role) }
  }
  const request = new Authenticated('http://localhost/', { headers: { 'x-id': '1' } })
  assert.deepEqual(seen(t, request, own => {
    own.user.roles.push('admin')
    own.headers.set('x-id', own.headers.get('x-id') + '!')
    return [own.user.roles, own.allows('reader'), own.allows('admin'), own.headers.get('x-id')]
  }), [['reader', 'admin'], true, false, '1!'])
})

test('requests that share a session object keep their HTTP calls apart', async t => {
  const { db } = setup(t)
  const visit = ({ request }) => [request.session.visits.push(1), request.bodyUsed]
  const app = defineApp({
    db,
    queries: { visit: query({ args: any, handler: visit }) },
    mutations: { visit: mutation({ args: any, handler: visit }) },
  })
  const session = { visits: [] }
  for (const path of ['query', 'mutate', 'query', 'mutate']) {
    const request = new Request('http://localhost/_sqlive/' + path, {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ name: 'visit', args: {} }),
    })
    const response = await app.fetch(Object.assign(request, { session }))
    assert.deepEqual((await response.json()).data, [1, true])
  }
  assert.deepEqual(session, { visits: [] })
})

test('a copied request forwards, clones and aborts like the original', async t => {
  const { db } = setup(t)
  const abort = new AbortController()
  let listeners = 0
  const { addEventListener, removeEventListener } = EventTarget.prototype
  const app = defineApp({
    db,
    queries: { aborted: query({ args: any, handler: ({ request }) => request.signal.aborted }) },
    mutations: {
      forward: mutation({
        args: any,
        async handler({ request }) {
          request.headers.delete('authorization')
          const clone = request.clone()
          const sent = new Request(request)
          return [sent.redirect, sent.credentials, sent.headers.get('authorization'), await sent.text(),
            clone.headers.get('authorization'), await clone.text()]
        },
      }),
      reread: mutation({ args: any, handler: ({ request }) => request.text().catch(error => error.name) }),
      wait: mutation({
        args: any,
        async handler({ tx, request }) {
          tx.exec('DELETE FROM messages')
          abort.abort(new Error('gone'))
          request.signal.throwIfAborted()
          return null
        },
      }),
    },
  })
  const post = (body = 'hello') => new Request('http://localhost/', {
    method: 'POST', body, headers: { authorization: 'token' }, redirect: 'manual', credentials: 'include', signal: abort.signal,
  })
  assert.deepEqual((await app.mutate('forward', {}, post())).data, ['manual', 'include', null, 'hello', null, 'hello'])
  const used = post()
  await used.text()
  assert.equal((await app.mutate('reread', {}, used)).data, 'TypeError')
  const request = post()
  t.mock.method(request.signal, 'addEventListener', function (...args) { listeners++; return addEventListener.apply(this, args) })
  t.mock.method(request.signal, 'removeEventListener', function (...args) { listeners--; return removeEventListener.apply(this, args) })
  assert.equal(app.evaluate('aborted', {}, request).data, false)
  await assert.rejects(app.mutate('wait', {}, request), /gone/)
  assert.equal(listeners, 0)
  assert.equal(app.evaluate('aborted', {}, request).data, true)
  assert.equal(db.query('SELECT count(*) n FROM messages').rows[0].n, 3)
})

test('local mutations get their own request, and read its body', async t => {
  const { db } = setup(t)
  const app = defineApp({
    db, queries: {},
    mutations: {
      visit: mutation({
        args: any,
        async handler({ request }) {
          request.headers.set('x-visits', Number(request.headers.get('x-visits')) + 1)
          request.session.visits++
          return [request.headers.get('x-visits'), request.session.visits, request.body && await request.text()]
        },
      }),
    },
  })
  const plain = Object.assign(requestFor('ann'), { session: { visits: 0 } })
  for (let run = 0; run < 2; run++) assert.deepEqual((await app.mutate('visit', {}, plain)).data, ['1', 1, null])
  const posted = Object.assign(new Request('http://localhost/', { method: 'POST', body: 'hello' }), { session: { visits: 0 } })
  assert.deepEqual((await app.mutate('visit', {}, posted)).data, ['1', 1, 'hello'])
  assert.equal(posted.bodyUsed, true)
  assert.equal(posted.headers.get('x-visits'), null)
  assert.deepEqual([plain.session, posted.session], [{ visits: 0 }, { visits: 0 }])
})

test('a query that fails runs again after a commit that changes only rows', async t => {
  const { db } = setup(t)
  // A table by this name hides the pragma function.
  db.writeSync(tx => tx.exec("CREATE TABLE pragma_database_list(x); CREATE TABLE extra(j); INSERT INTO extra VALUES ('{')"))
  const mended = defineApp({
    db, mutations: {},
    queries: {
      parsed: query({
        args: any,
        handler({ db }) {
          try { return db.query("SELECT j ->> 'a' AS a FROM extra") } catch { return 'malformed' }
        },
      }),
    },
  })
  t.after(() => mended.close())
  const socket = open(mended, requestFor('ann'))
  socket.subscribe(1, 'parsed', {})
  assert.equal(socket.last(1).data, 'malformed')
  db.writeSync(tx => tx.exec(`UPDATE extra SET j = '{"a":1}'`))
  await tick()
  assert.deepEqual(socket.last(1).data, [{ a: 1 }])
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
  const match = /(?<word>b)c/.exec('abc')
  const sparse = [1, , [3]]
  sparse.note = sparse[2]
  const list = [1]
  const lazy = { list, get same() { return list } }
  const copies = copy({ match, sparse, lazy })
  assert.deepEqual([copies.match.groups.word, copies.match.index, copies.match.input], ['b', 1, 'abc'])
  assert.deepEqual([copies.sparse.length, 1 in copies.sparse, copies.sparse.note === copies.sparse[2]], [3, false, true])
  assert.equal(copies.lazy.same, copies.lazy.list)
  const derived = { room: 1, get key() { return this.room }, get own() { return this.rooms }, rooms: [1], get next() { return ++this.room } }
  const other = copy(derived)
  other.room = 2
  assert.deepEqual([other.key, other.next, other.key, derived.room, other.own === other.rooms], [2, 3, 3, 1, true])
  const twice = copy(copy({ items: [], get alias() { return this.items }, get closed() { return list }, list }))
  twice.alias.push(1)
  twice.closed.push(3)
  assert.deepEqual([twice.items, twice.closed === twice.list, list], [[1], true, [1]])
  const user = { name: 'ann' }
  const parsed = copy({ user, get session() { return { user, get again() { return { user } } } } })
  parsed.user.name = 'bo'
  const { session, user: renamed } = copy(copy(parsed))
  assert.deepEqual([session.user === renamed, session.again.user === renamed, renamed.name, user.name], [true, true, 'bo', 'ann'])
  let cached
  const lazily = { get user() { return cached ??= copy({ roles: [] }) } }
  for (let run = 0; run < 3; run++) assert.equal(copy(copy(lazily)).user.roles.push('admin'), 1)
  const foreign = runInNewContext('({ roles: [], map: new Map([[1, []]]), set: new Set([[]]), date: new Date(5) })')
  const local = copy(foreign)
  local.roles.push('admin')
  local.map.get(1).push(1)
  local.set.add(1)
  local.date.setTime(6)
  assert.deepEqual([foreign.roles.length, foreign.map.get(1).length, foreign.set.size, foreign.date.getTime()], [0, 0, 1, 5])
  class Tagged extends Map {}
  const tagged = new Tagged()
  assert.equal(copy({ tagged }).tagged, tagged)
  copies.lazy.same.push(2)
  copies.sparse[2].push(4)
  assert.deepEqual([list, sparse[2]], [[1], [3]])
  let deep = []
  for (let depth = 0; depth < 100_000; depth++) deep = [deep]
  assert.ok(Array.isArray(copy(deep)))
})

// Every object reachable from `root`, through getters too, and a string of how they connect.
function outline(root) {
  const ids = new Map()
  const shape = []
  const walk = value => {
    if (value === null || typeof value !== 'object') return String(value)
    if (ids.has(value)) return '#' + ids.get(value)
    const id = ids.size
    ids.set(value, id)
    const inner = value instanceof Map ? [...value].flat() : value instanceof Set ? [...value] : value instanceof Date ? [+value] : []
    const parts = [...inner.map(walk), ...Object.keys(value).map(key => key + ':' + walk(value[key]))]
    shape[id] = value.constructor.name + '(' + parts.join() + ')'
    return '#' + id
  }
  walk(root)
  return { shape: shape.join(' '), objects: [...ids.keys()] }
}

test('seeded copies, and copies of those, keep every shared reference and share nothing', () => {
  class Instance { x = 1 }
  for (let seed = 0; seed < 2_000; seed++) {
    let state = seed * 7919 + 1
    const random = n => {
      state = (Math.imul(state, 1664525) + 1013904223) >>> 0
      return (state >>> 16) % n
    }
    const make = [() => ({}), () => ({}), () => ({}), () => [], () => new Map(), () => new Set(), () => new Date(random(9)), () => new Instance()]
    const pool = Array.from({ length: 2 + random(6) }, (_, i) => i ? make[random(make.length)]() : {})
    const any = () => random(4) ? pool[random(pool.length)] : random(9)
    const getters = [
      kept => ({ get: () => kept }),
      kept => ({ get: () => ({ kept, again: [kept] }) }),
      kept => ({ get: () => ({ get inner() { return [kept] } }) }),
      () => ({ get() { return this.k0 } }),
      kept => ({ get() { return [this.k0, kept] } }),
      kept => ({ get() { const { k0 } = this; return { kept, get inner() { return [k0, kept] } } } }),
    ]
    for (const item of pool) {
      if (item instanceof Instance) continue
      for (let i = random(4); i >= 0; i--) {
        if (item instanceof Map) item.set(any(), any())
        else if (item instanceof Set) item.add(any())
        else if (Array.isArray(item)) item.push(any())
        else if (random(3)) item['k' + i] = any()
        else Object.defineProperty(item, 'g' + i, { ...getters[random(getters.length)](any()), enumerable: true, configurable: true })
      }
    }
    const change = objects => {
      for (const item of objects) if (!(item instanceof Instance) && !random(3)) item.changed = random(9)
    }
    // Neither of two copies sees a change to the other, whichever is read first.
    const first = copy(pool[0])
    const second = copy(first)
    change(outline(second).objects)
    const held = outline(second).shape
    const { shape, objects } = outline(first)
    assert.equal(shape, outline(pool[0]).shape, `seed ${seed}, read late`)
    change(objects)
    assert.equal(outline(second).shape, held, `seed ${seed}, copied before`)
    const pair = [copy(pool[0]), copy(pool[0])]
    const pairs = copy(pair)
    change(outline(pairs[0]).objects)
    assert.equal(outline(pairs[1]).shape, outline(pair[1]).shape, `seed ${seed}, pair`)
    // A result can go into other arguments, with parts of it in new places.
    let parts = outline(pool[0]).objects
    for (let depth = 0; depth < 3; depth++) {
      const chosen = parts.filter(() => !random(3))
      const made = copy(chosen)
      assert.equal(outline(made).shape, outline(chosen).shape, `seed ${seed}, parts ${depth}`)
      parts = outline(made).objects
      change(parts)
    }
    let from = pool[0]
    for (let depth = 0; depth < 3; depth++) {
      const before = outline(from)
      const made = copy(from)
      const after = outline(made)
      assert.equal(after.shape, before.shape, `seed ${seed}, copy ${depth}`)
      const shared = after.objects.filter(item => before.objects.includes(item) && !(item instanceof Instance))
      assert.deepEqual(shared, [], `seed ${seed}, copy ${depth}`)
      change(after.objects)
      assert.equal(outline(from).shape, before.shape, `seed ${seed}, copy ${depth} changed`)
      from = made
    }
  }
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
