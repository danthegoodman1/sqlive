// Real workers, in-process HTTP and socket transport. Both cases check
// every commit receipt and result, including the moving LIMIT.
import assert from 'node:assert/strict'
import { randomBytes } from 'node:crypto'
import { mkdtempSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { gateway as cached } from '../example/dist/cache/gateway.js'
import { hypervisor } from '../example/dist/cache/hypervisor.js'
import { encryptedSnapshots } from '../example/dist/cache/store.js'
import { channel } from '../example/dist/confidential/channel.js'
import { gateway } from '../example/dist/confidential/gateway.js'
import { launcher } from '../example/dist/confidential/launch.js'

const url = 'http://localhost/_sqlive/'

async function trial(root, mode, count, perPost) {
  const dir = mkdtempSync(join(root, 'worker-'))
  const secret = randomBytes(64)
  const keys = mode === 'confidential' && channel(secret)
  if (keys) writeFileSync(join(dir, 'keys'), secret, { mode: 0o600 })
  const relay = keys ? gateway(launcher(dir)) : await cachedRelay(dir, secret)
  const read = keys ? { name: 'read', args: keys.read({ room: 7 }) } : { name: 'recent', args: { room: 7 } }
  const updates = []
  const socket = relay.openSocket(new Request(url), {
    send(text) {
      const { data } = JSON.parse(text)
      updates.push(keys ? keys.rows(read.args, data) : data)
    },
    close() { assert.fail('Unexpected disconnect') },
  })

  async function call(route, body) {
    const response = await relay.fetch(new Request(url + route, {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body),
    }))
    assert.equal(response.ok, true)
    return (await response.json()).data
  }

  async function post(room, body) {
    const start = performance.now()
    const args = { room, body }
    const write = keys ? { name: 'write', args: keys.write(args) } : { name: 'post', args }
    const reply = await call('mutate', write)
    assert.deepEqual(keys ? keys.receipt(write.args, reply) : reply, { posted: true })
    const receipt = performance.now() - start
    await relay.drain()
    return { receipt, update: performance.now() - start }
  }

  try {
    const start = performance.now()
    const result = await call('query', read)
    assert.deepEqual(keys ? keys.rows(read.args, result) : result, [])
    await relay.drain()
    await relay.sleep()
    const firstRead = performance.now() - start
    socket.message(JSON.stringify({ type: 'subscribe', id: 1, ...read }))
    await relay.drain()
    assert.deepEqual(updates, [[]])
    assert.equal(relay.stats.wakes, 1)

    if (count === 1) {
      const before = performance.now()
      await post(8, 'unrelated')
      await relay.sleep()
      const unrelated = performance.now() - before
      assert.equal(updates.length, 1)
      const t = performance.now()
      const { receipt, update } = await post(7, 'matching')
      await relay.sleep()
      const total = performance.now() - t
      assert.deepEqual(updates, [[], [{ id: 2, body: 'matching' }]])
      assert.equal(relay.stats.evaluations, 2)
      return { firstRead, unrelated, receipt, update, total, wakes: relay.stats.wakes }
    }

    const receipts = []
    const deliveries = []
    const expected = []
    const t = performance.now()
    for (let id = 1; id <= count; id++) {
      const body = 'message ' + id
      const { receipt, update } = await post(7, body)
      receipts.push(receipt)
      deliveries.push(update)
      expected.unshift({ id, body })
      if (expected.length > 50) expected.pop()
      assert.deepEqual(updates[id], expected)
      if (perPost) await relay.sleep()
    }
    await relay.sleep()
    const elapsed = performance.now() - t
    assert.equal(updates.length, count + 1)
    const starts = relay.stats.wakes - 1
    assert.equal(starts, perPost ? count : 1)
    return { elapsed, perPost: elapsed / count, starts, receipt: median(receipts), update: median(deliveries) }
  } finally {
    socket.close()
    relay.close()
    await relay.sleep()
    await relay.drain()
  }
}

async function cachedRelay(dir, secret) {
  const objects = new Map()
  const snapshots = encryptedSnapshots(secret).wrap({
    get: async name => objects.get(name),
    put: async (name, bytes) => objects.set(name, bytes),
  })
  return cached(await hypervisor(join(dir, 'chat.db'), snapshots.put), snapshots.get)
}

export function median(values) {
  return [...values].sort((a, b) => a - b)[Math.floor(values.length / 2)]
}

export async function workers(dir, count) {
  const runs = count === 1 ? 5 : 3
  const samples = new Map()
  console.log(count + ' matching post(s), median of ' + runs + ' trials, ms')
  for (let i = 0; i < runs; i++) {
    for (const mode of ['cached', 'confidential']) {
      for (const perPost of count === 1 ? [true] : [true, false]) {
        const label = mode + (perPost ? ' per post' : ' burst')
        if (!samples.has(label)) samples.set(label, [])
        samples.get(label).push(await trial(dir, mode, count, perPost))
      }
    }
  }
  for (const [mode, rows] of samples) {
    console.log(mode, Object.fromEntries(Object.keys(rows[0]).map(name =>
      [name, Number(median(rows.map(row => row[name])).toFixed(3))],
    )))
  }
}
