import assert from 'node:assert/strict'
import { once } from 'node:events'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { createClient } from '@danthegoodman/sqlive-client'
import { createServer } from '@danthegoodman/sqlive-server/node'
import { gateway } from '../example/dist/cache/gateway.js'
import { fileStore } from '../example/dist/cache/store.js'

test('100 subscribers use one stored query while the SQLite worker is offline', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'sqlive-cache-test-'))
  const path = join(dir, 'pages.json')
  const store = fileStore(path)
  const get = t.mock.method(store, 'get')
  const database = join(dir, 'chat.db')
  const app = await gateway(database, store)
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

  app.close()
  const restored = await gateway(database, store)
  const reply = await restored.fetch(new Request(url + '/_sqlive/query', {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ name: 'recent', args: room }),
  }))
  assert.deepEqual(await reply.json(), { data: expected, version: cache.version })
  assert.equal(get.mock.callCount(), 2)
  assert.deepEqual(restored.stats, { wakes: 0, hits: 1, evaluations: 0 })
  restored.close()
})

test('a failed cache upload forces the next read to catch up from SQLite', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'sqlive-cache-test-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  const store = fileStore(join(dir, 'pages.json'))
  const app = await gateway(join(dir, 'chat.db'), store)
  function call(path, name, args) {
    return app.fetch(new Request('http://localhost/_sqlive/' + path, {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ name, args }),
    }))
  }
  const read = async room => (await call('query', 'recent', { room })).json()
  await read(7)
  await read(8)
  const save = store.put
  store.put = async () => { throw new Error('Offline') }
  await assert.rejects(call('mutate', 'post', { room: 7, body: 'Committed' }), /Offline/)
  store.put = save
  assert.deepEqual((await read(8)).data, [])
  const reply = await read(7)
  assert.deepEqual(reply.data, [{ id: 1, body: 'Committed' }])
  assert.ok(!('readSets' in reply))
  assert.deepEqual(app.stats, { wakes: 4, hits: 1, evaluations: 4 })
})
