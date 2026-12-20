import assert from 'node:assert/strict'
import { fork } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { once } from 'node:events'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { LiveDb, ReadSetStore } from '@danthegoodman/sqlive'
import { createClient } from '@danthegoodman/sqlive-client'
import { createServer } from '@danthegoodman/sqlive-server/node'
import { recentParams, recentSql } from '../example/dist/app.js'
import { channel } from '../example/dist/confidential/channel.js'
import { gateway } from '../example/dist/confidential/gateway.js'
import { launcher } from '../example/dist/confidential/launch.js'

function directory(t) {
  const path = mkdtempSync(join(tmpdir(), 'sqlive-confidential-test-'))
  t.after(() => rmSync(path, { recursive: true, force: true }))
  return path
}

test('opaque IDs use validated arguments, and encrypted pages are scoped to a request, purpose and version', () => {
  const keys = channel(randomBytes(64))
  const other = channel(randomBytes(64))
  const a = keys.read({ room: 7 })
  const b = keys.read({ limit: 50, room: 7 })
  assert.equal(a.id, b.id)
  assert.notEqual(a.box, b.box)
  assert.notEqual(a.id, keys.read({ room: 7, limit: 49 }).id)
  assert.notEqual(a.id, other.read({ room: 7 }).id)
  assert.deepEqual(keys.readArgs(a), { room: 7, limit: 50 })
  assert.throws(() => keys.writeArgs(a))
  const result = [{ id: 2, body: 'private' }]
  const page = keys.snapshot(a.id, 2, result)
  assert.deepEqual(keys.rows(b, page), result)
  assert.throws(() => keys.rows(keys.read({ room: 8 }), page))
  assert.throws(() => keys.rows(a, { ...page, version: 3 }))
  assert.throws(() => other.rows(a, page))
  assert.throws(() => keys.receipt(a, page))
  const bytes = Buffer.from(page.box, 'base64url')
  bytes[12] ^= 1
  assert.throws(() => keys.rows(a, { ...page, box: bytes.toString('base64url') }))
})

test('persisted queries agree with every read set and fresh SQL across moves, windows and resets', t => {
  const dir = directory(t)
  const path = join(dir, 'queries.db')
  const db = new LiveDb(join(dir, 'chat.db'), { tableChanges: 4 })
  db.writeSync(tx => tx.exec(`
    CREATE TABLE messages(id INTEGER PRIMARY KEY, room INTEGER, body TEXT);
    INSERT INTO messages VALUES(1, 1, 'one'), (2, 1, 'two'), (3, 2, 'three'), (4, 1, 'four');
  `))
  const rooms = [1, 2, 3].flatMap(room => [1, 2, 50].map(limit => ({ room, limit })))
  const query = args => db.query(recentSql, recentParams(args))
  const held = rooms.map(query)
  const changes = db.changes()
  let store = new ReadSetStore(path)
  t.after(() => { store.close(); changes.close(); db.close() })
  held.forEach(({ readSet }, i) => store.set(String(i), [readSet]))
  let seed = 73
  function draw(n) {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
    return 1 + (seed % n)
  }
  const writes = [
    "UPDATE messages SET body = 'outside top two' WHERE id = 1",
    'UPDATE messages SET room = 3 WHERE id = 4',
    'DELETE FROM messages WHERE id = 2',
    "INSERT INTO messages(room,body) VALUES (2,'a'), (3,'b'), (1,'c')",
    "UPDATE messages SET body = 'whole table'",
    'CREATE INDEX by_room ON messages(room)',
    ...Array.from({ length: 30 }, () => 'UPDATE messages SET room = ' + draw(3) + ' WHERE id = ' + draw(7)),
  ]
  for (const sql of writes) {
    store.flush()
    store.close()
    db.writeSync(tx => tx.exec(sql))
    const event = changes.tryNext()
    store = new ReadSetStore(path)
    const ids = store.affected(event)
    assert.deepEqual(ids, held.flatMap((h, i) => h.readSet.intersects(event) ? [String(i)] : []), sql)
    rooms.forEach((args, i) => {
      const fresh = query(args)
      if (ids.includes(String(i))) {
        held[i] = fresh
        store.set(String(i), [fresh.readSet])
      }
      assert.deepEqual(held[i].rows, fresh.rows, sql)
    })
  }
})

async function setup(t, wrap = run => run, idleMs = 10_000) {
  const dir = directory(t)
  const secret = randomBytes(64)
  writeFileSync(join(dir, 'keys'), secret, { mode: 0o600 })
  let child
  const worker = launcher(dir, idleMs, (...args) => child = fork(...args))
  worker.run = wrap(worker.run)
  const relay = gateway(worker)
  const server = createServer(relay).listen(0, '127.0.0.1')
  await once(server, 'listening')
  const url = 'http://127.0.0.1:' + server.address().port
  const clients = [createClient({ url }), createClient({ url })]
  t.after(async () => {
    clients.forEach(client => client.close())
    relay.close()
    await relay.drain()
    await new Promise(resolve => server.close(resolve))
  })
  return { relay, clients, keys: channel(secret), dir, child: () => child }
}

test('only opaque packets cross the relay and a matching post refreshes both sockets in one wake', async t => {
  const traffic = []
  const interests = []
  const { relay, clients, keys } = await setup(t, launch => async (job, ack, select) => {
    traffic.push(job)
    const pages = await launch(job, page => { traffic.push(page); ack(page) }, ids => {
      const active = select(ids)
      traffic.push(...active)
      interests.push({ ids, active: active.map(a => a.id) })
      return active
    })
    traffic.push(...pages)
    return pages
  })
  const seven = keys.read({ room: 7 })
  const eight = keys.read({ room: 8 })
  assert.deepEqual(keys.rows(seven, await clients[0].query('read', seven)), [])
  assert.deepEqual(keys.rows(eight, await clients[0].query('read', eight)), [])
  await relay.sleep()
  assert.equal(relay.stats.wakes, 1)
  const streams = clients.map(client => new ReadableStream({
    start(stream) {
      client.subscribe('read', keys.read({ room: 7 }), page => stream.enqueue(keys.rows(seven, page)), e => stream.error(e))
    },
  }).getReader())
  for (const stream of streams) assert.deepEqual((await stream.read()).value, [])
  assert.deepEqual(relay.stats, { wakes: 1, evaluations: 2, hits: 2 })
  for (const room of [8, 7]) {
    const request = keys.write({ room, body: 'secret message ' + room })
    const reply = await clients[0].mutate('write', request)
    assert.deepEqual(keys.receipt(request, reply), { posted: true })
    await relay.drain()
  }
  for (const stream of streams) assert.deepEqual((await stream.read()).value, [{ id: 2, body: 'secret message 7' }])
  assert.deepEqual(interests, [
    { ids: [eight.id], active: [] },
    { ids: [seven.id], active: [seven.id] },
  ])
  assert.deepEqual(relay.stats, { wakes: 2, evaluations: 3, hits: 2 })
  assert.deepEqual(keys.rows(eight, await clients[1].query('read', eight)), [{ id: 1, body: 'secret message 8' }])
  assert.doesNotMatch(JSON.stringify(traffic), /secret message|"room"|"body"|"readSet"|"changes"|SELECT /)
})

test('commit reply bypasses publication and a lost refresh invalidates the cache', async t => {
  const release = Promise.withResolvers()
  const { relay, clients: [client], keys } = await setup(t, launch => async (job, ack, select) => {
    // Drop even the list of affected IDs. The relay still holds the old page.
    const pages = await launch(job, ack, job.kind === 'write' ? () => [] : select)
    if (job.kind === 'write') {
      await release.promise
      throw new Error('Lost publication')
    }
    return pages
  })
  const read = keys.read({ room: 7 })
  assert.deepEqual(keys.rows(read, await client.query('read', read)), [])
  const post = keys.write({ room: 7, body: 'durable' })
  try {
    assert.deepEqual(keys.receipt(post, await client.mutate('write', post)), { posted: true })
  } finally {
    release.resolve()
  }
  await relay.drain()
  assert.deepEqual(keys.rows(read, await client.query('read', read)), [{ id: 1, body: 'durable' }])
})

test('losing an idle worker before a flush discards the encrypted cache', async t => {
  const { child, clients: [client], relay, keys } = await setup(t)
  const read = keys.read({ room: 7 })
  await client.query('read', read)
  const worker = child()
  const exit = once(worker, 'exit')
  worker.kill('SIGKILL')
  await exit
  assert.deepEqual(keys.rows(read, await client.query('read', read)), [])
  assert.equal(relay.stats.wakes, 2)
  assert.equal(relay.stats.hits, 0)
})

test('a fresh catalog after sleep also starts with a fresh cache', async t => {
  const { dir, clients: [client], relay, keys } = await setup(t)
  const read = keys.read({ room: 7 })
  await client.query('read', read)
  await relay.sleep()
  rmSync(join(dir, 'queries.db'))
  await client.mutate('write', keys.write({ room: 7, body: 'new' }))
  assert.deepEqual(keys.rows(read, await client.query('read', read)), [{ id: 1, body: 'new' }])
  assert.deepEqual(relay.stats, { wakes: 2, evaluations: 2, hits: 0 })
})

test('bad requests leave other subscriptions and the worker intact', async t => {
  const { clients: [watcher, sender], relay, keys } = await setup(t)
  const read = keys.read({ room: 7 })
  const stream = new ReadableStream({
    start(stream) {
      watcher.subscribe('read', read, page => stream.enqueue(keys.rows(read, page)), e => stream.error(e))
    },
  }).getReader()
  assert.deepEqual((await stream.read()).value, [])
  await assert.rejects(sender.query('read', { ...keys.read({ room: 8 }), box: 'invalid' }), { code: 'invalid_args' })
  await assert.rejects(sender.mutate('write', keys.write({ room: 7, body: '  ' })), { code: 'invalid_args' })
  await sender.mutate('write', keys.write({ room: 7, body: 'ok' }))
  assert.deepEqual((await stream.read()).value, [{ id: 1, body: 'ok' }])
  assert.deepEqual(relay.stats, { wakes: 1, evaluations: 2, hits: 0 })
})

test('a burst shares one worker, then the idle timeout lets it sleep through cache hits', async t => {
  const { child, clients: [client], relay, keys } = await setup(t, undefined, 100)
  const request = keys.read({ room: 7 })
  await Promise.all([7, 8, 9, 10].map(room => client.query('read', keys.read({ room }))))
  assert.equal(relay.stats.wakes, 1)
  const worker = child()
  if (worker.exitCode === null) await once(worker, 'exit')
  assert.equal(worker.exitCode, 0)
  assert.deepEqual(keys.rows(request, await client.query('read', request)), [])
  assert.equal(relay.stats.wakes, 1)
  await client.mutate('write', keys.write({ room: 7, body: 'after sleep' }))
  assert.deepEqual(keys.rows(request, await client.query('read', request)), [{ id: 1, body: 'after sleep' }])
  assert.equal(relay.stats.wakes, 2)
})

test('retiring a page forgets its dependencies on the next job without a cleanup wake', async t => {
  const { dir, clients: [client], relay, keys } = await setup(t)
  for (let room = 1; room <= 130; room++) await client.query('read', keys.read({ room }))
  await relay.sleep()
  assert.equal(relay.stats.wakes, 1)
  // The 130th job forgot room 1. Room 2 is queued for the next job.
  const db = new LiveDb(join(dir, 'chat.db'))
  const changes = db.changes()
  const store = new ReadSetStore(join(dir, 'queries.db'))
  try {
    db.writeSync(tx => tx.exec("INSERT INTO messages(room,body) VALUES (1,'a'),(3,'b')"))
    assert.deepEqual(store.affected(changes.tryNext()), [keys.queryId({ room: 3 })])
  } finally {
    store.close()
    changes.close()
    db.close()
  }
})
