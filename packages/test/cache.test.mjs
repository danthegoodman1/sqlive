import assert from 'node:assert/strict'
import childProcess from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { once } from 'node:events'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import { createServer as httpServer } from 'node:http'
import { syncBuiltinESMExports } from 'node:module'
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
import { watchRoom, withGateway } from '../example/dist/cache/serve.js'
import { encryptedSnapshots, fileStore, s3Store } from '../example/dist/cache/store.js'

async function setup(t) {
  const dir = await mkdtemp(join(tmpdir(), 'sqlive-cache-test-'))
  let owner
  const database = join(dir, 'chat.db')
  const objects = fileStore(dir)
  const snapshots = encryptedSnapshots(randomBytes(64))
  const store = snapshots.wrap(objects)
  t.mock.method(store, 'get')
  t.mock.method(store, 'put')
  const start = async () => {
    await owner?.sleep()
    owner = await hypervisor(database, page => store.put(page), 10_000)
    return owner
  }
  const host = await start()
  const app = gateway(host, store.get)
  t.after(async () => {
    app.close()
    // Some tests deliberately break publication. Stop retries before deleting the files.
    await Promise.allSettled([app.drain(), owner.drain()])
    await owner.sleep()
    await rm(dir, { recursive: true, force: true })
  })
  return { database, objects, snapshots, store, start, host, app }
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

// Release the mock broker on timeout so cleanup can still stop the writer.
function barrier(t) {
  const gate = Promise.withResolvers()
  t.signal.addEventListener('abort', gate.resolve, { once: true })
  return gate
}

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
  assert.notEqual(snapshotKey('q', 'SELECT typeof(?)', [0]), snapshotKey('q', 'SELECT typeof(?)', [-0]))
  assert.throws(() => snapshotKey('q', 'SELECT ?', [NaN]), TypeError)

  const { app, store, snapshots } = await setup(t)
  await read(app, 7)
  await app.drain()
  assert.equal(store.get.mock.calls[0].arguments[0], key)
  assert.equal(store.put.mock.calls[0].arguments[0].key, key)
  assert.equal(await store.get(changed), undefined)
  const name = snapshots.name(key)
  const url = 'https://example.org/bucket/generation/' + name
  assert.throws(() => s3Store(snapshots.name(changed), url, url), /Presign/)
  assert.throws(() => s3Store(name, url, url.replace('generation', 'other')), /Presign/)
  const signed = s3Store(name, url + '?get', url + '?put')
  await assert.rejects(signed.get(changed), /No presigned URL/)
  await assert.rejects(signed.put(changed, Buffer.alloc(0)), /No presigned URL/)
  app.close()
})

test('a file holds only ciphertext and damaged pages are refreshed from SQLite', async t => {
  const { app, host, objects, snapshots, store } = await setup(t)
  await post(app, 7, 'private message')
  const expected = await read(app, 7)
  await app.drain()
  const { key } = recentQuery({ room: 7 })
  const name = snapshots.name(key)
  const bytes = await objects.get(name)
  assert.doesNotMatch(bytes.toString(), /private message|readSet|generation/)
  assert.ok(!bytes.includes((await store.get(key)).readSet))
  assert.ok(!bytes.includes(key))
  assert.equal(host.stats.evaluations, 1)
  const cold = gateway(host, store.get)
  assert.deepEqual(await read(cold, 7), expected)
  assert.equal(host.stats.evaluations, 1)
  bytes[13] ^= 1
  await objects.put(name, bytes)
  const next = gateway(host, store.get)
  assert.deepEqual(await read(next, 7), expected)
  assert.equal(host.stats.evaluations, 2)
  await next.drain()
  app.close()
  cold.close()
  next.close()
})

test('independent gateways share an encrypted S3 object only within the same scope and query', async t => {
  assert.throws(() => encryptedSnapshots(randomBytes(32)), /two 256-bit keys/)
  const secret = randomBytes(64)
  const snapshots = encryptedSnapshots(secret)
  const { key } = recentQuery({ room: 7 })
  const name = snapshots.name(key)
  assert.match(name, /^[a-zA-Z0-9_-]{43}\.bin$/)
  assert.notEqual(name, encryptedSnapshots(randomBytes(64)).name(key))
  assert.notEqual(name, encryptedSnapshots(secret).name(recentQuery({ room: 8 }).key))
  assert.ok(!name.includes(key))
  let saved
  const bucket = httpServer(async (req, res) => {
    if (req.method === 'PUT') {
      const chunks = []
      for await (const chunk of req) chunks.push(chunk)
      saved = Buffer.concat(chunks)
      res.end()
    } else if (!saved) res.writeHead(404).end()
    else res.end(saved)
  }).listen(0, '127.0.0.1')
  await once(bucket, 'listening')
  t.after(() => new Promise(resolve => bucket.close(resolve)))
  const url = 'http://127.0.0.1:' + bucket.address().port + '/cache/' + name
  const raw = s3Store(name, url + '?get', url + '?put')
  const publisher = snapshots.wrap(raw)
  const reader = encryptedSnapshots(secret).wrap(raw)
  const page = { key, data: [{ id: 1, body: 'customer data' }], generation: 'test', version: 2, readSet: 'private' }
  assert.equal(await reader.get(key), undefined)
  await publisher.put(page)
  assert.doesNotMatch(saved.toString(), /customer data|private|generation/)
  const first = saved
  await publisher.put(page)
  assert.notDeepEqual(saved, first)
  assert.deepEqual(await reader.get(key), page)
  const swapped = { get: async () => saved }
  assert.equal(await snapshots.wrap(swapped).get(recentQuery({ room: 8 }).key), undefined)
  assert.equal(await encryptedSnapshots(randomBytes(64)).wrap(swapped).get(key), undefined)
  saved = saved.subarray(0, 8)
  assert.equal(await reader.get(key), undefined)
})

test('a new gateway restores a WebSocket from encrypted storage before waking SQLite', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'sqlive-encrypted-test-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  const database = join(dir, 'chat.db')
  const secret = randomBytes(64)
  const objects = new Map()
  const get = t.mock.fn(async name => objects.get(name))
  const snapshots = () => encryptedSnapshots(secret).wrap({
    get, async put(name, bytes) { objects.set(name, bytes) },
  })
  const first = { id: 1, body: 'First message' }
  await withGateway(database, snapshots(), async client => {
    await client.mutate('post', { room: 7, body: first.body })
    assert.deepEqual(await client.query('recent', { room: 7 }), [first])
  })
  assert.equal(objects.size, 1)
  const [[name, bytes]] = objects
  assert.ok(!bytes.includes(first.body))
  await withGateway(database, snapshots(), async (client, app) => {
    assert.equal(get.mock.callCount(), 1, 'boot needs no GET')
    const updates = watchRoom(client, 7)
    assert.deepEqual((await updates.read()).value, [first])
    assert.deepEqual(app.stats, { wakes: 0, evaluations: 0, hits: 1 })
    await client.mutate('post', { room: 7, body: 'Live update' })
    assert.deepEqual((await updates.read()).value, [{ id: 2, body: 'Live update' }, first])
    assert.deepEqual(app.stats, { wakes: 1, evaluations: 1, hits: 1 })
  })
  assert.equal(get.mock.callCount(), 2, 'only the initial query and cold subscription read storage')
  assert.equal(objects.size, 1)
  assert.notDeepEqual(objects.get(name), bytes)
  assert.ok(!objects.get(name).includes('Live update'))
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
  await app.sleep()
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
  assert.deepEqual(app.stats, { wakes: 2, hits: 101, evaluations: 2 })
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
  const publishing = barrier(t)
  const release = barrier(t)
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

test('one pending marker covers a burst until sleep and ordered publication both finish', { timeout: 5000 }, async t => {
  const { app, database, host } = await setup(t)
  const version = async () => JSON.parse(await readFile(database + '.cursor', 'utf8')).version
  const first = await post(app, 7, 'first')
  await app.drain()
  assert.equal(await version(), null, 'keep the marker between writes')
  const publish = host.feed.publish
  const release = barrier(t)
  host.feed.publish = async notice => { await release.promise; await publish(notice) }
  const last = await post(app, 7, 'last')
  assert.equal(last.version, first.version + 1)
  await app.sleep()
  assert.equal(await version(), null, 'an asleep worker can still have unpublished commits')
  release.resolve()
  await app.drain()
  assert.equal(await version(), last.version)
  assert.equal(host.stats.wakes, 1)
  app.close()
})

test('an older publication cannot clear the recovery marker for a lost final commit', { timeout: 5000 }, async t => {
  const { app, host, store, start } = await setup(t)
  await read(app, 7)
  await app.drain()
  const release = barrier(t)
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

test('a drain that fails leaves the next one to publish what it could not', async t => {
  const { app, host } = await setup(t)
  const updates = await watch(app, 7)
  await app.drain()
  const publish = t.mock.method(host.feed, 'publish', async () => { throw new Error('Broker offline') })
  await post(app, 7, 'First')
  await post(app, 7, 'Second')
  await assert.rejects(app.drain(), /Broker offline/)
  publish.mock.restore()
  await post(app, 7, 'Third')
  await app.drain()
  assert.equal(host.feed.version, 4)
  assert.deepEqual(updates.at(-1).data.map(message => message.body), ['Third', 'Second', 'First'])
  assert.deepEqual(host.feed.since(1).map(notice => notice.version), [2, 3, 4])
})

test('a commit reaches its subscribers after its worker and the next one die', async t => {
  const { app } = await setup(t)
  const updates = await watch(app, 7)
  await app.drain()
  await app.sleep()
  // Each lost worker finishes its job, then dies with the reply.
  let lost = 2
  const { fork } = childProcess
  const forks = t.mock.method(childProcess, 'fork', (...args) => {
    const child = fork(...args)
    const { emit } = child
    child.emit = (event, ...values) => {
      if (event !== 'message' || !lost) return emit.call(child, event, ...values)
      lost--
      return child.kill('SIGKILL')
    }
    return child
  })
  syncBuiltinESMExports()
  t.after(() => { forks.mock.restore(); syncBuiltinESMExports() })
  await assert.rejects(post(app, 7, 'Committed'), /stopped before replying/)
  await app.drain()
  assert.equal(lost, 0)
  assert.deepEqual(updates.at(-1), { id: 1, version: 2, data: [{ id: 1, body: 'Committed' }] })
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
