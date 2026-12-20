import assert from 'node:assert/strict'
import { once } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { LiveDb } from '@danthegoodman/sqlive'
import { createClient } from '@danthegoodman/sqlive-client'
import { createServer } from '@danthegoodman/sqlive-server/node'
import { recentParams, recentSql } from '../example/dist/app.js'
import { gateway } from '../example/dist/cache/gateway.js'
import { hypervisor } from '../example/dist/cache/hypervisor.js'
import { recentQuery, snapshotKey } from '../example/dist/cache/key.js'
import { fileStore, objectName, s3Store } from '../example/dist/cache/store.js'

async function setup(t) {
  const dir = await mkdtemp(join(tmpdir(), 'sqlive-cache-test-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  const database = join(dir, 'chat.db')
  const store = fileStore(dir)
  t.mock.method(store, 'get')
  t.mock.method(store, 'put')
  const start = () => hypervisor(database, page => store.put(page))
  const host = await start()
  return { database, store, start, host, app: gateway(host, store.get) }
}

async function call(app, path, name, args) {
  const response = await app.fetch(new Request('http://localhost/_sqlive/' + path, {
    method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ name, args }),
  }))
  assert.equal(response.ok, true)
  return response.json()
}

const read = (app, room) => call(app, 'query', 'recent', { room })
const post = (app, room, body) => call(app, 'mutate', 'post', { room, body })

async function watch(app, room, onUpdate) {
  const initial = Promise.withResolvers()
  const updates = []
  const peer = app.openSocket(new Request('http://localhost'), {
    send(text) {
      const update = JSON.parse(text)
      updates.push(update)
      onUpdate?.(update)
      initial.resolve()
    },
    close() { initial.reject(new Error('Subscription failed')) },
  })
  peer.message(JSON.stringify({ type: 'subscribe', id: 1, name: 'recent', args: { room } }))
  await initial.promise
  return updates
}

test('object names bind the exact SQL, operation and ordered parameters after validation', async t => {
  const { key } = recentQuery({ room: 7 })
  assert.equal(key, recentQuery({ limit: 50, room: 7 }).key)
  assert.equal(key, snapshotKey('recent', recentSql, [7, 50]))
  assert.notEqual(key, recentQuery({ room: 8 }).key)
  assert.notEqual(key, recentQuery({ room: 7, limit: 49 }).key)
  assert.notEqual(key, snapshotKey('other', recentSql, [7, 50]))
  const changed = snapshotKey('recent', recentSql.replace('DESC', 'ASC'), [7, 50])
  assert.notEqual(key, changed)
  assert.notEqual(snapshotKey('q', "SELECT 'a b'", []), snapshotKey('q', "SELECT 'a  b'", []))
  assert.notEqual(snapshotKey('q', 'SELECT ?', [7]), snapshotKey('q', 'SELECT ?', ['7']))
  assert.throws(() => snapshotKey('q', 'SELECT ?', [NaN]), TypeError)

  const { app, store } = await setup(t)
  await read(app, 7)
  await app.drain()
  assert.equal(store.get.mock.calls[0].arguments[0], key)
  assert.equal(store.put.mock.calls[0].arguments[0].key, key)
  assert.equal(await store.get(changed), undefined)
  const url = 'https://example.org/bucket/generation/' + objectName(key)
  assert.throws(() => s3Store(changed, url, url), /Presign/)
  assert.throws(() => s3Store(key, url, url.replace('generation', 'other')), /Presign/)
  const signed = s3Store(key, url + '?get', url + '?put')
  await assert.rejects(signed.get(changed), /No presigned URL/)
  await assert.rejects(signed.put({ key: changed }), /No presigned URL/)
  app.close()
})

test('one-off reads evict the oldest idle query and leave active rooms alone', async t => {
  const { app, host, database, store } = await setup(t)
  const db = new LiveDb(database)
  t.after(() => db.close())
  db.writeSync(tx => tx.exec('CREATE TABLE messages (id INTEGER PRIMARY KEY, room INTEGER, body TEXT)'))
  host.refresh = async ({ args }) => {
    const { rows, version, readSet } = db.query(recentSql, recentParams(args))
    return { data: rows, version, readSet: readSet.serialize().toString('base64') }
  }
  await watch(app, 1)
  for (let i = 2; i <= 130; i++) await read(app, i)
  assert.equal(store.get.mock.callCount(), 130)
  await read(app, 1)
  await read(app, 3)
  assert.equal(store.get.mock.callCount(), 130)
  await read(app, 2)
  assert.equal(store.get.mock.callCount(), 131)
  app.close()
})

test('the last unsubscribe drops the local query even during a refresh', async t => {
  const { app, store, host } = await setup(t)
  const messages = []
  const peer = app.openSocket(new Request('http://localhost'), {
    send: text => messages.push(JSON.parse(text)), close: () => assert.fail('Unexpected close'),
  })
  const subscribe = id => peer.message(JSON.stringify({ type: 'subscribe', id, name: 'recent', args: { room: 7 } }))
  subscribe(1)
  subscribe(2)
  await app.drain()
  peer.message(JSON.stringify({ type: 'unsubscribe', id: 1 }))
  await app.drain()
  await post(app, 7, 'first')
  await app.drain()
  assert.deepEqual(messages.map(m => m.id), [1, 2, 2])
  peer.message(JSON.stringify({ type: 'unsubscribe', id: 2 }))
  await app.drain()
  subscribe(3)
  await app.drain()
  assert.equal(store.get.mock.callCount(), 2)
  assert.equal(host.stats.evaluations, 2)

  const refresh = host.refresh
  host.refresh = (...args) => { peer.close(); return refresh(...args) }
  await post(app, 7, 'second')
  await app.drain()
  assert.deepEqual(messages.map(m => m.id), [1, 2, 2, 3])
  assert.equal((await read(app, 7)).data[0].body, 'second')
  assert.equal(store.get.mock.callCount(), 3)
  assert.equal(host.stats.evaluations, 3)
  app.close()
})

test('100 subscribers share one lazy GET, and only the matching commit refreshes the query', async t => {
  const { app, store, start } = await setup(t)
  assert.equal(store.get.mock.callCount(), 0)
  const server = createServer(app).listen(0, '127.0.0.1')
  await once(server, 'listening')
  const url = 'http://127.0.0.1:' + server.address().port
  const clients = Array.from({ length: 100 }, () => createClient({ url }))
  t.after(async () => {
    for (const client of clients) client.close()
    await new Promise(resolve => server.close(resolve))
  })

  const room = { room: 7 }
  const writer = clients[0]
  assert.deepEqual(await writer.query('recent', room), [])
  const readers = clients.map(client => {
    const initial = Promise.withResolvers()
    const update = Promise.withResolvers()
    client.subscribe('recent', room, rows => {
      if (rows.length) update.resolve(rows)
      else initial.resolve(rows)
    }, initial.reject)
    return { initial: initial.promise, update: update.promise }
  })
  await Promise.all(readers.map(reader => reader.initial))
  assert.deepEqual(app.stats, { wakes: 1, hits: 100, evaluations: 1 })

  await writer.mutate('post', { room: 8, body: 'Other room' })
  await app.drain()
  assert.equal(app.stats.evaluations, 1)
  assert.equal(store.put.mock.callCount(), 1)
  await writer.mutate('post', { ...room, body: 'Hello' })
  const expected = [{ id: 2, body: 'Hello' }]
  for (const reader of readers) assert.deepEqual(await reader.update, expected)
  await app.drain()
  assert.deepEqual(await writer.query('recent', room), expected)
  assert.deepEqual(app.stats, { wakes: 4, hits: 101, evaluations: 2 })
  assert.equal(store.get.mock.callCount(), 1)
  assert.equal(store.put.mock.callCount(), 2)

  app.close()
  const restored = gateway(await start(), store.get)
  assert.equal(store.get.mock.callCount(), 1, 'neither component reads storage on boot')
  assert.deepEqual(await read(restored, 7), { data: expected, version: 3 })
  assert.equal(store.get.mock.callCount(), 2)
  assert.deepEqual(restored.stats, { wakes: 0, hits: 1, evaluations: 0 })
  restored.close()
})

test('committed mutations return while both fanout and snapshot uploads are blocked', { timeout: 5000 }, async t => {
  const { database, app, host, store } = await setup(t)
  const upload = Promise.withResolvers()
  const publishing = Promise.withResolvers()
  const release = Promise.withResolvers()
  const put = store.put.mock.original
  store.put.mock.mockImplementationOnce(async page => {
    upload.resolve()
    await release.promise
    await put(page)
  })
  const versions = []
  const publish = host.feed.publish
  host.feed.publish = async notice => {
    versions.push(notice.version)
    await publishing.promise
    await publish(notice)
  }

  const delivered = Promise.withResolvers()
  const updates = await watch(app, 7, update => {
    if (update.version === 3) delivered.resolve()
  })
  await upload.promise
  const first = await post(app, 7, 'One')
  const second = await post(app, 7, 'Two')
  assert.deepEqual(first, { data: { posted: true }, version: 2 })
  assert.deepEqual(second, { data: { posted: true }, version: 3 })
  const sqlite = new DatabaseSync(database, { readOnly: true })
  const rows = sqlite.prepare('SELECT id, body FROM messages ORDER BY id DESC').all().map(row => ({ ...row }))
  sqlite.close()
  assert.equal(rows.length, 2, 'SQLite has already committed both posts')
  assert.equal(updates.length, 1)
  assert.equal(store.get.mock.callCount(), 1)

  publishing.resolve()
  await delivered.promise
  assert.deepEqual(updates.at(-1), { id: 1, data: rows, version: 3 })
  assert.equal(store.put.mock.callCount(), 1, 'the first PUT is still blocked')
  release.resolve()
  await app.drain()
  assert.deepEqual(versions, [2, 3])
  assert.equal(store.put.mock.calls.at(-1).arguments[0].version, 3)
  app.close()
})

test('gateways independently select active rooms and share overlapping refreshes', async t => {
  const { app, host, store } = await setup(t)
  const other = gateway(host, store.get)
  const seven = await watch(app, 7)
  await app.drain()
  const alsoSeven = await watch(other, 7)
  const eight = await watch(other, 8)
  await other.drain()
  assert.equal(host.stats.evaluations, 2)
  const gets = store.get.mock.callCount()

  const { version } = await post(app, 7, 'Shared')
  await Promise.all([app.drain(), other.drain()])
  await host.feed.publish({ version }) // duplicate
  await Promise.all([app.drain(), other.drain()])
  assert.equal(host.stats.evaluations, 3)
  assert.deepEqual(seven, alsoSeven)
  assert.equal(seven.length, 2)
  assert.equal(eight.length, 1)
  assert.equal(store.get.mock.callCount(), gets)
  app.close()
  other.close()
})

test('a cold gateway replays commits that race its GET, including changes with no subscribers', async t => {
  const { app, host, store } = await setup(t)
  await read(app, 7)
  await app.drain()
  app.close()
  const started = Promise.withResolvers()
  const release = Promise.withResolvers()
  const other = gateway(host, async key => {
    const page = await store.get(key)
    started.resolve()
    await release.promise
    return page
  })
  const waiting = watch(other, 7)
  await started.promise
  await post(other, 7, 'Raced')
  await host.drain()
  assert.equal(host.stats.evaluations, 1)
  release.resolve()
  const updates = await waiting
  await other.drain()
  assert.deepEqual(updates, [{ id: 1, version: 2, data: [{ id: 1, body: 'Raced' }] }])
  await post(other, 8, 'Unrelated')
  await other.drain()
  other.close()
  const cold = gateway(host, store.get)
  assert.deepEqual((await read(cold, 7)).data, updates[0].data)
  assert.equal(host.stats.evaluations, 2, 'replaying a non-match needs no SQLite query')
  cold.close()
})

test('an older publication cannot clear the recovery marker for a lost final commit', async t => {
  const { app, host, store, start } = await setup(t)
  await read(app, 7)
  await app.drain()
  const release = Promise.withResolvers()
  const publish = host.feed.publish
  host.feed.publish = async notice => {
    if (notice.version > 2) throw new Error('Broker offline')
    await release.promise
    await publish(notice)
  }
  await post(app, 8, 'Earlier')
  assert.equal((await post(app, 7, 'Committed')).version, 3)
  release.resolve()
  await assert.rejects(app.drain(), /Broker offline/)
  app.close()

  const recovered = await start()
  assert.equal(recovered.feed.version, 3)
  assert.equal(store.get.mock.callCount(), 1, 'recovery checks SQLite without loading snapshots')
  const next = gateway(recovered, store.get)
  assert.deepEqual(await read(next, 7), { version: 3, data: [{ id: 2, body: 'Committed' }] })
  await next.drain()
  next.close()
})

test('failed uploads leave live results usable and a cold reader rejects the old object', async t => {
  const { app, store, start } = await setup(t)
  const updates = await watch(app, 7)
  await app.drain()
  store.put.mock.mockImplementation(async () => { throw new Error('Storage offline') })
  const reply = await post(app, 7, 'Committed')
  await assert.rejects(app.drain(), /Storage offline/)
  const result = { data: [{ id: 1, body: 'Committed' }], version: reply.version }
  assert.deepEqual(updates[1], { id: 1, ...result })
  assert.deepEqual(await read(app, 7), result)
  app.close()

  store.put.mock.restore()
  const recovered = await start()
  assert.equal(recovered.stats.wakes, 0)
  const next = gateway(recovered, store.get)
  assert.deepEqual(await read(next, 7), result)
  assert.equal(recovered.stats.evaluations, 1)
  await next.drain()
  next.close()
})

test('a rejected mutation never publishes, and a transient broker error retries only publication', async t => {
  const { app, host, store } = await setup(t)
  const publish = t.mock.method(host.feed, 'publish')
  const response = await app.fetch(new Request('http://localhost/_sqlive/mutate', {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ name: 'post', args: { room: 7, body: '' } }),
  }))
  assert.equal(response.status, 400)
  await app.drain()
  assert.equal(publish.mock.callCount(), 0)
  publish.mock.mockImplementationOnce(async () => { throw new Error('Temporarily offline') })
  const result = await post(app, 7, 'Once')
  await app.drain()
  assert.equal(publish.mock.callCount(), 2)
  assert.equal(store.get.mock.callCount(), 0)
  assert.equal(store.put.mock.callCount(), 0)
  assert.deepEqual(await read(app, 7), { version: result.version, data: [{ id: 1, body: 'Once' }] })
  await app.drain()
  app.close()
})
