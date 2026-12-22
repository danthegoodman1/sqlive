import assert from 'node:assert/strict'
import { once } from 'node:events'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { setImmediate as tick } from 'node:timers/promises'
import { LiveDb, ReadSet } from '@danthegoodman/sqlive'
import { ClientError, createClient } from '@danthegoodman/sqlive-client'
import { defineApp, mutation, PublicError, query } from '@danthegoodman/sqlive-server'
import { createServer } from '@danthegoodman/sqlive-server/node'
import { WebSocket as TestSocket } from 'ws'
import { z } from 'zod'

function setup(t, settings = {}) {
  const dir = mkdtempSync(join(tmpdir(), 'sqlive-sdk-'))
  const db = new LiveDb(join(dir, 'app.db'), settings)
  db.writeSync(tx => tx.exec(`
    CREATE TABLE selector(room INTEGER);
    INSERT INTO selector VALUES(1);
    CREATE TABLE messages(id INTEGER PRIMARY KEY, body TEXT);
    INSERT INTO messages VALUES (1, 'same'), (2, 'same');
    CREATE TABLE other(id INTEGER PRIMARY KEY);
  `))
  const runs = []
  const errors = []
  const room = z.object({ room: z.number().int().positive() })
  const any = x => x
  const app = defineApp({
    db,
    queries: {
      message: query({
        args: room,
        handler({ db }, { room }) {
          runs.push(room)
          return db.query('SELECT body FROM messages WHERE id = ?', [room])[0]?.body ?? null
        },
      }),
      current: query({
        args: any,
        handler({ db }) {
          const [{ room }] = db.query('SELECT room FROM selector')
          return db.query('SELECT body FROM messages WHERE id = ?', [room])[0].body
        },
      }),
      selected: query({
        args: any,
        handler({ db }) {
          const [{ room }] = db.query('SELECT room FROM selector')
          return room ? db.query('SELECT body FROM messages WHERE id = ?', [room])[0].body : null
        },
      }),
      mine: query({
        args: room,
        handler({ db, request }, { room }) {
          runs.push(room)
          const body = db.query('SELECT body FROM messages WHERE id = ?', [room])[0]?.body ?? null
          return [request.headers.get('x-user'), body]
        },
      }),
      lazy: query({
        args: room,
        handler(context, { room }) {
          const { body } = context.db.query('SELECT body FROM messages WHERE id = ?', [room])[0]
          return { body, get user() { return context.request.headers.get('x-user') } }
        },
      }),
      renamed: query({
        args: room,
        handler(context, { room }) {
          context.request = new Request(context.request, { headers: { 'x-user': 'renamed' } })
          const { body } = context.db.query('SELECT body FROM messages WHERE id = ?', [room])[0]
          return [context.request.headers.get('x-user'), body]
        },
      }),
      remembered: query({
        args: any,
        handler(context, args) {
          args.user ??= context.request.headers.get('x-user')
          return [args.user, context.db.query('SELECT body FROM messages WHERE id = 1')[0].body]
        },
      }),
      derived: query({
        args: room,
        handler(context, { room }) {
          const child = Object.create(context)
          child.request = new Request('http://localhost/', { headers: { 'x-user': 'child' } })
          const { body } = context.db.query('SELECT body FROM messages WHERE id = ?', [room])[0]
          return [child.request.headers.get('x-user'), context.request.headers.get('x-user'), body]
        },
      }),
      // Its parser changes the arguments in place, and again each time it sees them.
      following: query({
        args(input) {
          input.room += 1
          return input
        },
        handler: ({ db }, { room }) => db.query('SELECT body FROM messages WHERE id = ?', [room])[0]?.body ?? null,
      }),
      // Its parser changes the arguments in place, to a Set that JSON writes as {}.
      ids: query({
        args(input) {
          input.ids = new Set(input.ids)
          return input
        },
        handler: ({ db }, { ids }) => [...ids].map(id => db.query('SELECT id, body FROM messages WHERE id = ?', [id])[0]),
      }),
      zero: query({
        args: any,
        handler: ({ db }, { n }) => [Object.is(n, -0) ? 'negative' : String(n), db.query('SELECT body FROM messages WHERE id = 1')[0].body],
      }),
      malformed: query({
        args: any,
        handler({ db }) {
          const { body } = db.query('SELECT body FROM messages WHERE id = 1')[0]
          if (body !== 'same') throw new PublicError(undefined, 'No code')
          return body
        },
      }),
      restricted: query({
        args: any,
        handler({ request }) {
          if (request.headers.get('authorization') !== 'ok') throw new PublicError('denied', 'Access denied', 403)
          return 1
        },
      }),
    },
    mutations: {
      badParser: mutation({
        args: async () => { throw new Error('rejected parser') },
        handler({ tx }) {
          tx.exec('DELETE FROM messages')
          return null
        },
      }),
      edit: mutation({
        args: room.extend({ body: z.string().trim().min(1) })
          .transform(({ room: id, body }) => ({ id, body })),
        async handler({ tx }, { id, body }) {
          await Promise.resolve()
          return tx.run('UPDATE messages SET body = ? WHERE id = ?', [body, id]).changes
        },
      }),
      fail: mutation({
        args: any,
        handler({ tx }, arg) {
          tx.exec('DELETE FROM messages')
          if (arg) throw new Error('secret SQL details')
          return 2n
        },
      }),
    },
    fetch: req => new Response(new URL(req.url).pathname),
    onError: error => errors.push(error),
  })
  t.after(() => { app.close(); db.close(); rmSync(dir, { recursive: true, force: true }) })
  return { app, db, runs, errors }
}

function http(app, path, body) {
  return app.fetch(new Request('http://example.org/_sqlive/' + path, {
    method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body),
  }))
}

function subscribe(app, name, args, id = 1, headers = {}) {
  const updates = []
  const peer = app.openSocket(new Request('http://localhost/_sqlive/subscribe', { headers }), {
    send: text => updates.push(JSON.parse(text)), close: () => {},
  })
  peer.message(JSON.stringify({ type: 'subscribe', id, name, args }))
  return { peer, updates }
}

test('only registered operations are public and the host retains its own routes', async t => {
  const { app, db } = setup(t)
  assert.equal(await (await app.fetch(new Request('http://example.org/webhook'))).text(), '/webhook')
  const response = await http(app, 'query', { name: 'current', args: null })
  assert.deepEqual(await response.json(), { data: 'same', version: db.version })
  assert.equal(response.headers.get('cache-control'), 'no-store')
  const evaluation = app.evaluate('current', null, new Request('http://example.org/'))
  assert.equal(evaluation.readSets.length, 2)
  for (const set of evaluation.readSets) assert.equal(ReadSet.deserialize(set.serialize()).version, evaluation.version)
  for (const name of ['toString', '__proto__', 'edit', 'SELECT 1']) {
    assert.equal((await http(app, 'query', { name, args: null })).status, 404)
  }
  assert.equal((await http(app, 'query', { name: 'restricted', args: null })).status, 403)
  assert.equal((await http(app, 'mutate', { name: 'edit', args: { room: 1 } })).status, 400)
  assert.equal((await http(app, 'query', { name: 'message', args: { room: '1' } })).status, 400)
  assert.equal((await http(app, 'query', null)).status, 400)
  assert.equal((await http(app, 'query', 'x'.repeat(1024 * 1024))).status, 413)
  assert.equal((await app.fetch(new Request('http://example.org/_sqlive/query'))).status, 405)
  assert.equal((await app.fetch(new Request('http://example.org/_sqlive/mutate', { method: 'POST', body: '{}' }))).status, 415)
})

test('invalid parsers, thrown errors and non-JSON results never commit or expose details', async t => {
  const { app, db, errors } = setup(t)
  const before = db.version
  for (const [name, args] of [['fail', true], ['fail', false], ['badParser', null]]) {
    const response = await http(app, 'mutate', { name, args })
    assert.equal(response.status, 500)
    assert.deepEqual(await response.json(), { error: { code: 'internal', message: 'Operation failed' } })
    assert.equal(db.version, before)
    assert.equal(db.query('SELECT * FROM messages').rows.length, 2)
  }
  assert.match(errors[0].message, /secret/)
  assert.ok(errors[1] instanceof TypeError)
  assert.match(errors[2].message, /synchronous/)
})

test('Zod validates socket arguments and transforms mutation arguments before a write', async t => {
  const { app, db, runs } = setup(t)
  const before = db.version
  const invalid = { code: 'invalid_args', message: 'Invalid arguments' }
  const rejected = subscribe(app, 'message', { room: -1 })
  assert.deepEqual(rejected.updates, [{ id: 1, error: invalid }])
  assert.deepEqual(runs, [])
  const edit = body => http(app, 'mutate', { name: 'edit', args: { room: 1, body } })
  const failed = await edit('   ')
  assert.equal(failed.status, 400)
  assert.deepEqual(await failed.json(), { error: invalid })
  assert.equal(db.version, before)
  const { updates } = subscribe(app, 'message', { room: 1 })
  assert.equal((await edit('  Hello  ')).status, 200)
  await tick()
  assert.deepEqual(updates.map(update => update.data), ['same', 'Hello'])
})

test('equal outputs replace dependencies and follow the newly selected row', async t => {
  const { app, db } = setup(t)
  const { peer, updates } = subscribe(app, 'current', null)
  assert.deepEqual(updates.map(x => x.data), ['same'])
  db.writeSync(tx => tx.exec('UPDATE selector SET room = 2'))
  await tick()
  assert.equal(updates.length, 1)
  db.writeSync(tx => tx.exec("UPDATE messages SET body = 'next' WHERE id = 2"))
  await tick()
  assert.deepEqual(updates.map(x => x.data), ['same', 'next'])
  assert.equal(updates[1].version, db.version)
  peer.message(JSON.stringify({ type: 'unsubscribe', id: 1 }))
  db.writeSync(tx => tx.exec("UPDATE messages SET body = 'ignored'"))
  await tick()
  assert.equal(updates.length, 2)
})

test('a watch can grow and shrink its read count without taking another watch’s keys', async t => {
  const { app, db } = setup(t)
  db.writeSync(tx => tx.exec('UPDATE selector SET room = 0'))
  const selected = subscribe(app, 'selected', null)
  const fixed = subscribe(app, 'message', { room: 2 })
  for (const sql of [
    'UPDATE selector SET room = 1',
    "UPDATE messages SET body = 'first' WHERE id = 1",
    'UPDATE selector SET room = 0',
    "UPDATE messages SET body = 'second' WHERE id = 2",
    'UPDATE selector SET room = 2',
  ]) {
    db.writeSync(tx => tx.exec(sql))
    await tick()
  }
  selected.peer.close()
  db.writeSync(tx => tx.exec("UPDATE messages SET body = 'third' WHERE id = 2"))
  await tick()
  assert.deepEqual(selected.updates.map(m => m.data), [null, 'same', 'first', null, 'second'])
  assert.deepEqual(fixed.updates.map(m => m.data), ['same', 'second', 'third'])
})

test('unrelated commits skip reruns, lag catches up, and close stops all work', async t => {
  const { app, db, runs } = setup(t, { logCapacity: 1 })
  const { updates } = subscribe(app, 'message', { room: 1 })
  db.writeSync(tx => tx.exec('INSERT INTO other DEFAULT VALUES'))
  await tick()
  assert.deepEqual(runs, [1])
  for (let i = 0; i < 8; i++) db.writeSync(tx => tx.run('UPDATE messages SET body = ? WHERE id = 1', [String(i)]))
  await tick()
  assert.equal(updates.at(-1).data, '7')
  assert.equal(updates.at(-1).version, db.version)
  app.close()
  const count = runs.length
  db.writeSync(tx => tx.exec("UPDATE messages SET body = 'ignored'"))
  await tick()
  assert.equal(runs.length, count)
})

test('seeded live results agree with fresh SQL after each committed transaction', async t => {
  const { app, db } = setup(t)
  const { updates } = subscribe(app, 'current', null)
  let seed = 17
  for (let i = 0; i < 80; i++) {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
    db.writeSync(tx => {
      tx.run('UPDATE selector SET room = ?', [1 + (seed % 2)])
      tx.run('UPDATE messages SET body = ? WHERE id = ?', [String(seed % 5), 1 + ((seed >> 3) & 1)])
    })
    await tick()
    const expected = db.query('SELECT body FROM messages JOIN selector ON messages.id = selector.room').rows[0].body
    assert.equal(updates.at(-1).data, expected)
  }
})

test('viewers with the same arguments share one run per commit and keep their own ids', async t => {
  const { app, db, runs } = setup(t)
  const first = [7, 8, 9].map(id => subscribe(app, 'message', { room: 1 }, id))
  const second = subscribe(app, 'message', { room: 2 })
  runs.length = 0
  for (const body of ['a', 'b']) {
    db.writeSync(tx => tx.run('UPDATE messages SET body = ? || id', [body]))
    await tick()
  }
  assert.deepEqual(runs.sort(), [1, 1, 2, 2])
  for (const [i, { updates }] of first.entries()) {
    assert.deepEqual(updates.map(x => x.data), ['same', 'a1', 'b1'])
    assert.deepEqual(updates.at(-1), { id: 7 + i, version: db.version, data: 'b1' })
  }
  assert.deepEqual(second.updates.map(x => x.data), ['same', 'a2', 'b2'])
  first[0].peer.close()
  db.writeSync(tx => tx.exec("UPDATE messages SET body = 'c'"))
  await tick()
  assert.deepEqual(first.map(x => x.updates.at(-1).data), ['b1', 'c', 'c'])
})

test('a handler that reads the request runs for each viewer', async t => {
  const { app, db, runs } = setup(t)
  const viewers = ['ann', 'bo'].map(user => subscribe(app, 'mine', { room: 1 }, 1, { 'x-user': user }))
  runs.length = 0
  db.writeSync(tx => tx.exec("UPDATE messages SET body = 'next'"))
  await tick()
  assert.deepEqual(runs, [1, 1])
  assert.deepEqual(viewers.map(x => x.updates.at(-1).data), [['ann', 'next'], ['bo', 'next']])
})

test('a result that reads the request late, or replaces it, stays with its viewer', async t => {
  const { app, db } = setup(t)
  const lazy = ['ann', 'bo'].map(user => subscribe(app, 'lazy', { room: 1 }, 1, { 'x-user': user }))
  const renamed = subscribe(app, 'renamed', { room: 1 }, 1, { 'x-user': 'ann' })
  const derived = subscribe(app, 'derived', { room: 1 }, 1, { 'x-user': 'ann' })
  const remembered = ['ann', 'bo'].map(user => subscribe(app, 'remembered', {}, 1, { 'x-user': user }))
  db.writeSync(tx => tx.exec("UPDATE messages SET body = 'next'"))
  await tick()
  assert.deepEqual(remembered.map(x => x.updates.at(-1).data), [['ann', 'next'], ['bo', 'next']])
  assert.deepEqual(lazy.map(x => x.updates.at(-1).data), [{ body: 'next', user: 'ann' }, { body: 'next', user: 'bo' }])
  assert.deepEqual(renamed.updates.at(-1).data, ['renamed', 'next'])
  assert.deepEqual(derived.updates.at(-1).data, ['child', 'ann', 'next'])
})

test('viewers share only when their original arguments match exactly', async t => {
  const { app, db } = setup(t)
  const ids = [[1], [2]].map(ids => subscribe(app, 'ids', { ids }))
  const zeros = ['0', '-0', 'null', '1e400'].map(n => {
    const updates = []
    app.openSocket(new Request('http://localhost/_sqlive/subscribe'), {
      send: text => updates.push(JSON.parse(text)), close: () => {},
    }).message(`{"type":"subscribe","id":1,"name":"zero","args":{"n":${n}}}`)
    return updates
  })
  db.writeSync(tx => tx.exec("UPDATE messages SET body = 'next'"))
  await tick()
  assert.deepEqual(ids.map(x => x.updates.at(-1).data), [[{ id: 1, body: 'next' }], [{ id: 2, body: 'next' }]])
  assert.deepEqual(zeros.map(x => x.at(-1).data), ['0', 'negative', 'null', 'Infinity'].map(n => [n, 'next']))
})

test('subscriptions share runs only for messages up to 1,024 characters', async t => {
  const { app, db, runs } = setup(t)
  const command = pad => ({ type: 'subscribe', id: 1, name: 'message', args: { room: 1, pad } })
  const spare = 1024 - JSON.stringify(command('')).length
  for (const [length, expected] of [[spare, [1]], [spare + 1, [1, 1]]]) {
    const viewers = [1, 2].map(() => subscribe(app, 'message', command('p'.repeat(length)).args))
    runs.length = 0
    db.writeSync(tx => tx.run('UPDATE messages SET body = ?', [String(length)]))
    await tick()
    assert.deepEqual(runs, expected)
    for (const { peer, updates } of viewers) {
      assert.equal(updates.at(-1).data, String(length))
      peer.close()
    }
  }
})

test('a parser that changes its input reads the same row after every commit', async t => {
  const { app, db } = setup(t)
  const viewers = [0, 2_000, 65_000].map(length => subscribe(app, 'following', { room: 0, pad: 'p'.repeat(length) }))
  for (const body of ['a', 'b', 'c']) {
    db.writeSync(tx => tx.run('UPDATE messages SET body = ? || id', [body]))
    await tick()
  }
  for (const { updates } of viewers) assert.deepEqual(updates.map(x => x.data), ['same', 'a1', 'b1', 'c1'])
})

test('a subscribe message over 65,536 characters fails alone', async t => {
  const { app, db } = setup(t)
  const updates = []
  const peer = app.openSocket(new Request('http://localhost/_sqlive/subscribe'), {
    send: text => updates.push(JSON.parse(text)), close: () => {},
  })
  const command = (id, pad) => JSON.stringify({ type: 'subscribe', id, name: 'message', args: { room: 1, pad } })
  const spare = 65_536 - command(1, '').length
  peer.message(command(1, 'p'.repeat(spare)))
  peer.message(command(2, 'p'.repeat(spare + 1)))
  assert.deepEqual(updates.map(x => [x.id, x.data ?? x.error.code]), [[1, 'same'], [2, 'too_large']])
  db.writeSync(tx => tx.exec("UPDATE messages SET body = 'next'"))
  await tick()
  assert.deepEqual(updates.slice(2).map(x => [x.id, x.data]), [[1, 'next']])
})

test('deeply nested arguments subscribe', async t => {
  const { app, db } = setup(t)
  const updates = []
  const depth = 30_000
  for (const id of [1, 2]) {
    app.openSocket(new Request('http://localhost/_sqlive/subscribe'), {
      send: text => updates.push(JSON.parse(text)), close: () => {},
    }).message(`{"type":"subscribe","id":${id},"name":"current","args":${'['.repeat(depth)}${']'.repeat(depth)}}`)
  }
  db.writeSync(tx => tx.exec("UPDATE messages SET body = 'next'"))
  await tick()
  assert.deepEqual(updates.map(x => [x.id, x.data]), [[1, 'same'], [2, 'same'], [1, 'next'], [2, 'next']])
})

test('an error that cannot be encoded closes its own socket and leaves the others live', async t => {
  const { app, db } = setup(t)
  let closed = 0
  const broken = app.openSocket(new Request('http://localhost/_sqlive/subscribe'), { send() {}, close: () => { closed++ } })
  broken.message(JSON.stringify({ type: 'subscribe', id: 1, name: 'malformed', args: null }))
  const { updates } = subscribe(app, 'message', { room: 1 })
  for (const body of ['first', 'second']) {
    db.writeSync(tx => tx.run('UPDATE messages SET body = ?', [body]))
    await tick()
  }
  assert.equal(closed, 1)
  assert.deepEqual(updates.map(x => x.data), ['same', 'first', 'second'])
})

test('after a lag, viewers share the runs that catch them up', async t => {
  const { app, db, runs } = setup(t, { logCapacity: 1 })
  const viewers = [1, 2, 3].map(id => subscribe(app, 'message', { room: 1 }, id))
  runs.length = 0
  for (let i = 0; i < 8; i++) db.writeSync(tx => tx.run('UPDATE messages SET body = ? WHERE id = 1', [String(i)]))
  await tick()
  // One run for the event the stream already held, one after the lag.
  assert.deepEqual(runs, [1, 1])
  for (const { updates } of viewers) assert.equal(updates.at(-1).data, '7')
  db.writeSync(tx => tx.exec("UPDATE messages SET body = 'after' WHERE id = 1"))
  await tick()
  for (const { updates } of viewers) assert.equal(updates.at(-1).data, 'after')
})

test('seeded viewers who come and go each hold what fresh SQL returns', async t => {
  const { app, db } = setup(t)
  let seed = 23
  const random = n => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
    return (seed >>> 16) % n
  }
  const viewers = []
  for (let step = 0; step < 300; step++) {
    if (viewers.length < 12 && random(3) === 0) {
      const name = ['message', 'mine', 'following'][random(3)]
      const [room, user] = [1 + random(2), 'user' + random(3)]
      const args = { room: name === 'following' ? room - 1 : room, pad: 'p'.repeat(2_000 * random(2)) }
      viewers.push({ name, room, user, ...subscribe(app, name, args, step, { 'x-user': user }) })
    } else if (viewers.length && random(8) === 0) {
      viewers.splice(random(viewers.length), 1)[0].peer.close()
    }
    db.writeSync(tx => {
      for (let i = random(3); i >= 0; i--) {
        tx.run('UPDATE messages SET body = ? WHERE id = ?', [String(random(5)), 1 + random(2)])
      }
    })
    await tick()
    for (const { name, room, user, updates } of viewers) {
      const { body } = db.query('SELECT body FROM messages WHERE id = ?', [room]).rows[0]
      assert.deepEqual(updates.at(-1).data, name === 'mine' ? [user, body] : body)
    }
  }
})

test('real HTTP and one WebSocket multiplex queries, resubscribe on disconnect and isolate errors', async t => {
  const { app, db } = setup(t)
  const server = createServer(app)
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  const sockets = []
  const url = 'http://127.0.0.1:' + server.address().port
  const client = createClient({ url, webSocket(url) {
    const socket = new WebSocket(url)
    sockets.push(socket)
    return socket
  } })
  t.after(() => { client.close(); server.close() })
  assert.equal(await client.query('message', { room: 1 }), 'same')
  await assert.rejects(client.query('restricted', null), e => e instanceof ClientError && e.code === 'denied')
  await assert.rejects(client.query('message', { room: NaN }), /JSON/)
  const updates = []
  const first = Promise.withResolvers()
  const second = Promise.withResolvers()
  const restored = Promise.withResolvers()
  const args = { room: 1 }
  const stop = client.subscribe('message', args, (data, version) => {
    updates.push({ data, version })
    if (data === 'same') first.resolve()
    if (data === 'edited') second.resolve()
    if (data === 'restored') restored.resolve()
  }, first.reject)
  args.room = 2
  const denied = new Promise(resolve => client.subscribe('restricted', null, () => assert.fail(), resolve))
  await first.promise
  assert.equal((await denied).code, 'denied')
  assert.equal(sockets.length, 1)
  assert.equal(await client.mutate('edit', { room: 1, body: 'edited' }), 1)
  await second.promise
  assert.equal(updates.at(-1).version, db.version)
  const closed = once(sockets[0], 'close')
  sockets[0].close()
  await closed
  await client.mutate('edit', { room: 1, body: 'restored' })
  await restored.promise
  assert.equal(sockets.length, 2)
  assert.deepEqual(updates.map(x => x.data), ['same', 'edited', 'restored'])
  const done = once(sockets[1], 'close')
  stop()
  await done
  const crossSite = new TestSocket(url.replace('http:', 'ws:') + '/_sqlive/subscribe', { origin: 'https://example.org' })
  const [error] = await once(crossSite, 'error')
  assert.match(error.message, /403/)
})

test('a subscription outlives a webSocket option that throws on reconnect', async t => {
  const { app } = setup(t)
  const server = createServer(app).listen(0, '127.0.0.1')
  await once(server, 'listening')
  const sockets = []
  let attempts = 0
  const client = createClient({ url: 'http://127.0.0.1:' + server.address().port, webSocket(url) {
    if (++attempts === 2) throw new Error('No token yet')
    sockets.push(new WebSocket(url))
    return sockets.at(-1)
  } })
  t.after(() => { client.close(); server.close() })
  const first = Promise.withResolvers()
  const restored = Promise.withResolvers()
  client.subscribe('message', { room: 1 }, data => (data === 'edited' ? restored : first).resolve(), first.reject)
  await first.promise
  sockets[0].close()
  await client.mutate('edit', { room: 1, body: 'edited' })
  await restored.promise
  assert.equal(attempts, 3)
})

test('trusted local mutations share validation and rollback with HTTP', async t => {
  const { app, db } = setup(t)
  const request = new Request('http://localhost')
  assert.deepEqual(await app.mutate('edit', { room: 1, body: ' new ' }, request), { data: 1, version: 2 })
  await assert.rejects(app.mutate('edit', { room: 1, body: '' }, request), { code: 'invalid_args' })
  await assert.rejects(app.mutate('fail', true, request), /secret SQL details/)
  await assert.rejects(app.mutate('fail', false, request), /JSON/)
  assert.equal(db.version, 2)
  assert.equal(app.evaluate('message', { room: 1 }, request).data, 'new')
  app.close()
  await assert.rejects(app.mutate('edit', { room: 1, body: 'closed' }, request), { code: 'closed' })
})
