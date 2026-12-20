import assert from 'node:assert/strict'
import { once } from 'node:events'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { createClient } from '@danthegoodman/sqlive-client'
import { createServer } from '@danthegoodman/sqlive-server/node'
import { gateway } from '../example/dist/cache/gateway.js'
import { hypervisor } from '../example/dist/cache/hypervisor.js'
import { fileStore } from '../example/dist/cache/store.js'

function call(app, path, name, args) {
  return app.fetch(new Request('http://localhost/_sqlive/' + path, {
    method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ name, args }),
  }))
}

test('100 subscribers use one stored query while the SQLite worker is offline', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'sqlive-cache-test-'))
  const path = join(dir, 'pages.json')
  const store = fileStore(path)
  const get = t.mock.method(store, 'get')
  const put = t.mock.method(store, 'put')
  const database = join(dir, 'chat.db')
  const app = gateway(await hypervisor(database, store))
  const server = createServer(app).listen(0, '127.0.0.1')
  await once(server, 'listening')
  const url = 'http://127.0.0.1:' + server.address().port
  const clients = Array.from({ length: 100 }, () => createClient({ url }))
  t.after(async () => {
    for (const client of clients) client.close()
    await new Promise(resolve => server.close(resolve))
    await rm(dir, { recursive: true, force: true })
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
  assert.equal(app.stats.evaluations, 1)
  await writer.mutate('post', { ...room, body: 'Hello' })
  const expected = [{ id: 2, body: 'Hello' }]
  for (const reader of readers) assert.deepEqual(await reader.update, expected)
  const cache = JSON.parse(await readFile(path, 'utf8'))
  assert.deepEqual(cache.pages[JSON.stringify(room)].data, expected)
  assert.deepEqual(await writer.query('recent', room), expected)
  assert.deepEqual(app.stats, { wakes: 3, hits: 101, evaluations: 2 })
  assert.equal(get.mock.callCount(), 1, 'only startup needs a GET')
  assert.equal(put.mock.callCount(), 3, 'one PUT per worker wake')

  app.close()
  const restored = gateway(await hypervisor(database, store))
  const reply = await call(restored, 'query', 'recent', room)
  assert.deepEqual(await reply.json(), { data: expected, version: cache.version })
  assert.equal(get.mock.callCount(), 2)
  assert.deepEqual(restored.stats, { wakes: 0, hits: 1, evaluations: 0 })
  restored.close()
})

test('the hypervisor waits for storage before publishing a snapshot to the gateway', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'sqlive-cache-test-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  const uploading = Promise.withResolvers()
  const saved = Promise.withResolvers()
  const host = await hypervisor(join(dir, 'chat.db'), {
    async get() { return undefined },
    async put(json) {
      uploading.resolve(JSON.parse(json))
      await saved.promise
    },
  })
  const app = gateway(host)
  const updates = []
  const peer = app.openSocket(new Request('http://localhost'), {
    send(text) { updates.push(JSON.parse(text)) },
    close() { assert.fail('unexpected socket close') },
  })
  peer.message(JSON.stringify({ type: 'subscribe', id: 1, name: 'recent', args: { room: 7 } }))
  const pending = await uploading.promise
  assert.equal(host.published, undefined)
  assert.deepEqual(updates, [])
  saved.resolve()
  // A queued read completes after the subscription and uses the saved rows.
  await call(app, 'query', 'recent', { room: 7 })
  assert.deepEqual(host.published, pending)
  assert.deepEqual(updates, [{ id: 1, version: pending.version, data: [] }])
  assert.equal(app.stats.hits, 1)
  peer.close()
  app.close()
})

test('a failed cache upload forces the next read to catch up from SQLite', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'sqlive-cache-test-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  const store = fileStore(join(dir, 'pages.json'))
  const host = await hypervisor(join(dir, 'chat.db'), store)
  const app = gateway(host)
  const read = async room => (await call(app, 'query', 'recent', { room })).json()
  await read(7)
  await read(8)
  const save = store.put
  store.put = async () => { throw new Error('Offline') }
  await assert.rejects(call(app, 'mutate', 'post', { room: 7, body: 'Committed' }), /Offline/)
  assert.equal(host.published, undefined)
  store.put = save
  assert.deepEqual((await read(8)).data, [])
  const reply = await read(7)
  assert.deepEqual(reply.data, [{ id: 1, body: 'Committed' }])
  assert.ok(!('readSets' in reply))
  assert.deepEqual(app.stats, { wakes: 4, hits: 1, evaluations: 4 })
})
