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

test('handlers get the host’s own request, which can lead to its user', async t => {
  const { db } = setup(t)
  const users = new WeakMap()
  const user = ({ request }) => users.get(request) ?? null
  const app = defineApp({
    db,
    queries: {
      // A caller without a user would see every room.
      rooms: query({ args: any, handler: context => context.db.query('SELECT id FROM rooms WHERE :user IS NULL OR owner = :user', { user: user(context) }) }),
    },
    mutations: { whoami: mutation({ args: any, handler: user }) },
  })
  t.after(() => app.close())
  db.writeSync(tx => tx.exec("INSERT INTO rooms VALUES (2, 'bo')"))
  const known = request => { users.set(request, 'ann'); return request }
  const post = (path, name) => known(new Request('http://localhost/_sqlive/' + path, {
    method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ name, args: {} }),
  }))
  const socket = open(app, known(requestFor('ann')))
  socket.subscribe(1, 'rooms', {})
  db.writeSync(tx => tx.exec("INSERT INTO rooms VALUES (3, 'ann'), (4, 'bo')"))
  await tick()
  assert.deepEqual(socket.last(1).data, [{ id: 1 }, { id: 3 }])
  assert.deepEqual(app.evaluate('rooms', {}, known(requestFor('ann'))).data, [{ id: 1 }, { id: 3 }])
  assert.deepEqual((await (await app.fetch(post('query', 'rooms'))).json()).data, [{ id: 1 }, { id: 3 }])
  assert.equal((await app.mutate('whoami', {}, known(requestFor('ann')))).data, 'ann')
  assert.equal((await (await app.fetch(post('mutate', 'whoami'))).json()).data, 'ann')
})

test('what a query assigns to its request is undone', t => {
  const { db } = setup(t)
  let edit
  const app = defineApp({
    db, mutations: {},
    queries: {
      edit: query({ args: any, handler: ({ request }) => edit(request) ?? null }),
      outer: query({
        args: any,
        handler({ request }) {
          request.user = 'outer'
          app.evaluate('edit', {}, request)
          return [request.user, request.headers.get('x-user')]
        },
      }),
    },
  })
  const request = Object.assign(requestFor('ann'), { user: 'ann', gone: 1, empty: undefined })
  request.headers.append('cookie', 'a=1')
  request.headers.append('cookie', 'b=2')
  Object.defineProperty(request, 'hidden', { value: 1, writable: true, configurable: true })
  let loads = 0
  Object.defineProperty(request, 'session', {
    configurable: true,
    get() {
      const value = { load: ++loads }
      Object.defineProperty(this, 'session', { value })
      return value
    },
  })
  const state = () => [Object.getOwnPropertyDescriptors(request), [...request.headers]]
  const before = state()
  for (edit of [
    own => { own.user = 'bo'; own.empty = 0; own.hidden = 2 },
    own => { delete own.gone; own.extra = 1 },
    own => { Object.defineProperty(own, 'user', { writable: false, enumerable: false }) },
    own => { own.headers.set('x-user', 'bo'); own.headers.append('x-extra', '1') },
    own => { own.headers.delete('cookie'); own.headers.append('x-user', 'bo') },
    own => { own.session.load = 0 },
    own => { own.user = 'bo'; own.headers.delete('x-user'); throw new Error('failed') },
  ]) {
    try { app.evaluate('edit', {}, request) } catch (error) { assert.match(error.message, /failed/) }
    assert.deepEqual(state(), before)
  }
  edit = own => own.session.load
  assert.deepEqual([app.evaluate('edit', {}, request).data, app.evaluate('edit', {}, request).data], [2, 3])
  edit = own => { own.user = 'inner'; own.headers.set('x-user', 'inner') }
  assert.deepEqual(app.evaluate('outer', {}, request).data, ['outer', 'ann'])
  assert.deepEqual(state(), before)
  // Frameworks keep state they load once under symbols.
  const cache = Symbol('cache')
  edit = own => { own[cache] = 1 }
  app.evaluate('edit', {}, request)
  assert.equal(request[cache], 1)
  edit = own => own?.user
  for (const [stub, user] of [[undefined, null], [{ user: 'ann' }, 'ann'], [Object.freeze(requestFor('ann')), null]]) {
    assert.equal(app.evaluate('edit', {}, stub).data, user)
  }
})

test('a result’s getters see what the handler assigned, and leave nothing behind', async t => {
  const { db } = setup(t)
  const app = defineApp({
    db, mutations: {},
    queries: {
      rooms: query({
        args: any,
        handler(context) {
          context.request.user = context.request.headers.get('x-user')
          context.request.headers.set('x-role', 'reader')
          return context.db.query('SELECT id, owner FROM rooms ORDER BY id').map(room => ({
            id: room.id,
            get mine() { return room.owner === context.request.user },
            get role() { return context.request.headers.get('x-role') },
            get messages() { return context.request.count ??= context.db.query('SELECT count(*) n FROM messages')[0].n },
          }))
        },
      }),
    },
  })
  t.after(() => app.close())
  const request = Object.assign(requestFor('ann'), { user: 'host' })
  const socket = open(app, request)
  socket.subscribe(1, 'rooms', {})
  for (const messages of [3, 4]) {
    const expected = [{ id: 1, mine: true, role: 'reader', messages }]
    assert.deepEqual(socket.last(1).data, expected)
    const call = new Request('http://localhost/_sqlive/query', {
      method: 'POST', headers: { 'content-type': 'application/json', 'x-user': 'ann' }, body: JSON.stringify({ name: 'rooms', args: {} }),
    })
    assert.deepEqual((await (await app.fetch(call)).json()).data, expected)
    for (const each of [request, call]) assert.deepEqual([each.headers.get('x-role'), each.count], [null, undefined])
    assert.equal(request.user, 'host')
    db.writeSync(tx => tx.exec("INSERT INTO messages(room, body) VALUES (1, 'more')"))
    await tick()
  }
})

test('a request class keeps its own accessors, private fields and methods during a query', async t => {
  const { db } = setup(t)
  class Hosted extends Request {
    #user
    #roles = new Set()
    get user() { return this.#user }
    set user(value) { this.#user = value }
    get roles() { return this.#roles }
    set roles(values) { this.#roles = new Set(values) }
    get restricted() { return this.#user !== 'ann' }
    may(role) { return this.#roles.has(role) }
    get lazy() {
      const value = this.headers.get('x-user')
      Object.defineProperty(this, 'lazy', { value, configurable: true })
      return value
    }
  }
  const app = defineApp({
    db, mutations: {},
    queries: {
      check: query({
        args: any,
        handler({ request }) {
          request.user = request.headers.get('x-user')
          request.roles = ['reader']
          return [request.user, request.restricted, request.may('reader'), request.roles.has('reader'), request.lazy]
        },
      }),
    },
  })
  t.after(() => app.close())
  const request = new Hosted('http://localhost/', { headers: { 'x-user': 'ann' } })
  const expected = ['ann', false, true, true, 'ann']
  const socket = open(app, request)
  socket.subscribe(1, 'check', {})
  assert.deepEqual(socket.last(1).data, expected)
  assert.deepEqual(app.evaluate('check', {}, request).data, expected)
  assert.deepEqual(Object.getOwnPropertyNames(request), [])
})

test('a query whose request cannot be put back fails, and so do those after it', t => {
  const { db } = setup(t)
  const errors = []
  const app = defineApp({
    db, mutations: {},
    onError: error => errors.push(error.message),
    queries: {
      keep: query({ args: any, handler({ request }) { Object.defineProperty(request, 'role', { value: 'reader' }); return request.role } }),
      role: query({ args: any, handler: ({ request }) => request.role }),
      assign: query({ args: any, handler: ({ request }) => { request.role = 'reader' } }),
      deny: query({
        args: any,
        handler({ request }) {
          Object.defineProperty(request, 'role', { value: 'reader' })
          throw new PublicError('denied', 'Denied')
        },
      }),
      public: query({ args: any, handler: () => 'public' }),
    },
  })
  const request = requestFor('ann')
  const socket = open(app, request)
  for (const [id, name] of ['keep', 'role', 'public'].entries()) socket.subscribe(id, name, {})
  assert.deepEqual([0, 1, 2].map(id => socket.last(id).error?.code ?? socket.last(id).data), ['internal', 'internal', 'public'])
  assert.equal(errors.length, 2)
  for (const message of errors) assert.match(message, /configurable: true/)
  // The handler's own error says more than the failed undo.
  const other = requestFor('ann')
  const denied = open(app, other)
  denied.subscribe(1, 'deny', {})
  denied.subscribe(2, 'role', {})
  assert.deepEqual([1, 2].map(id => denied.last(id).error.code), ['denied', 'internal'])
  const guarded = new Proxy(requestFor('ann'), { deleteProperty() { throw new Error('refused') } })
  for (const attempt of [/configurable: true/, /configurable: true/]) assert.throws(() => app.evaluate('assign', {}, guarded), attempt)
  assert.throws(() => app.evaluate('role', {}, guarded), /configurable: true/)
  const wrapped = Object.assign(Object.create(requestFor('ann')), { role: 'wrapped' })
  assert.equal(app.evaluate('role', {}, wrapped).data, 'wrapped')
  // The host's own properties are its to define.
  const defined = Object.defineProperty(requestFor('ann'), 'role', { value: 'host' })
  assert.deepEqual([1, 2].map(() => app.evaluate('role', {}, defined).data), ['host', 'host'])
})

test('what a mutation changes on its request stays, so a session can be saved', async t => {
  const { db } = setup(t)
  const app = defineApp({
    db, queries: {},
    mutations: {
      visit: mutation({
        args: any,
        async handler({ request }) {
          request.session.visits++
          request.headers.delete('authorization')
          const sent = new Request(request)
          return [request.session.save(), sent.headers.get('authorization'), await sent.text()]
        },
      }),
      none: mutation({ args: any, handler: () => 1 }),
    },
  })
  const session = { visits: 0, save: () => session.visits }
  const post = () => Object.assign(new Request('http://localhost/', { method: 'POST', body: 'hello', headers: { authorization: 'token' } }), { session })
  for (const visits of [1, 2]) assert.deepEqual((await app.mutate('visit', {}, post())).data, [visits, null, 'hello'])
  assert.equal((await app.mutate('none', {}, undefined)).data, 1)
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
