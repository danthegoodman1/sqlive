// Real workers, in-process HTTP and socket transport. Both cases check
// every commit receipt and result, including the moving LIMIT.
import assert from 'node:assert/strict'
import { randomBytes } from 'node:crypto'
import { mkdtempSync } from 'node:fs'
import { join } from 'node:path'
import { gateway } from '../example/dist/cache/gateway.js'
import { hypervisor } from '../example/dist/cache/hypervisor.js'
import { encryptedSnapshots } from '../example/dist/cache/store.js'

const url = 'http://localhost/_sqlive/'

async function trial(root, perPost) {
  const dir = mkdtempSync(join(root, 'worker-'))
  const objects = new Map()
  const snapshots = encryptedSnapshots(randomBytes(64)).wrap({
    get: async name => objects.get(name),
    put: async (name, bytes) => objects.set(name, bytes),
  })
  const relay = gateway(await hypervisor(join(dir, 'chat.db'), snapshots.put), snapshots.get)
  const read = { name: 'recent', args: { room: 7 } }
  const updates = []
  const socket = relay.openSocket(new Request(url), {
    send(text) {
      updates.push(JSON.parse(text).data)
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

  try {
    assert.deepEqual(await call('query', read), [])
    await relay.drain()
    await relay.sleep()
    socket.message(JSON.stringify({ type: 'subscribe', id: 1, ...read }))
    await relay.drain()
    assert.deepEqual(updates, [[]])
    assert.equal(relay.stats.wakes, 1)

    const receipts = []
    const expected = []
    const t = performance.now()
    for (let id = 1; id <= 100; id++) {
      const body = 'message ' + id
      const start = performance.now()
      const reply = await call('mutate', { name: 'post', args: { room: 7, body } })
      receipts.push(performance.now() - start)
      assert.deepEqual(reply, { posted: true })
      await relay.drain()
      expected.unshift({ id, body })
      if (expected.length > 50) expected.pop()
      assert.deepEqual(updates[id], expected)
      if (perPost) await relay.sleep()
    }
    await relay.sleep()
    const elapsed = performance.now() - t
    assert.equal(updates.length, 101)
    const starts = relay.stats.wakes - 1
    assert.equal(starts, perPost ? 100 : 1)
    return { elapsed, receipt: median(receipts) }
  } finally {
    socket.close()
    relay.close()
    await relay.sleep()
    await relay.drain()
  }
}

export function median(values) {
  return [...values].sort((a, b) => a - b)[Math.floor(values.length / 2)]
}

export async function workers(dir) {
  const separate = []
  const burst = []
  for (let i = 0; i < 3; i++) {
    separate.push(await trial(dir, true))
    burst.push(await trial(dir, false))
  }
  for (const [label, runs] of Object.entries({ separate, burst })) {
    const total = median(runs.map(r => r.elapsed))
    const receipt = median(runs.map(r => r.receipt))
    console.log(`${label}: 100 posts in ${total.toFixed(1)} ms, median receipt ${receipt.toFixed(2)} ms`)
  }
}
