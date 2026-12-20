// Compare complete worker lifecycles, then isolate the cost of matching
// the same commits against indexes of increasing size.
import assert from 'node:assert/strict'
import { randomBytes, randomUUID } from 'node:crypto'
import { mkdtempSync, rmSync, statSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { LiveDb, ReadSet, ReadSetIndex, type CommitEvent } from '@danthegoodman/sqlive'
import { recentSql, recentParams, type Message } from '../app.js'
import { gateway as cached } from '../cache/gateway.js'
import { hypervisor } from '../cache/hypervisor.js'
import { recentQuery } from '../cache/key.js'
import type { Snapshot } from '../cache/store.js'
import { catalog } from './catalog.js'
import { channel } from './channel.js'
import { gateway } from './gateway.js'
import { launcher } from './launch.js'

function median(values: number[]) {
  const sorted = [...values].sort((a, b) => a - b)
  return sorted[Math.floor(sorted.length / 2)]!
}

function match(dir: string, n: number) {
  const keys = channel(randomBytes(64))
  const path = join(dir, 'queries.db')
  const db = new LiveDb(join(dir, 'bench.db'))
  db.writeSync(tx => tx.exec(`
    CREATE TABLE messages(id INTEGER PRIMARY KEY, room INTEGER, body TEXT);
    WITH RECURSIVE ids(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM ids WHERE x<60)
    INSERT INTO messages SELECT x, 1, 'before' FROM ids;
  `))
  const source = db.snapshot()
  // Compare the actual JSON values, excluding the KV object's external key.
  const size = (value: unknown) => Buffer.byteLength(JSON.stringify(value))
  for (const room of [2, 1]) {
    const { key, args } = recentQuery({ room })!
    const { rows, version, readSet } = source.query<Message>(recentSql, recentParams(args))
    const snapshot: Snapshot = {
      key, version, generation: randomUUID(), data: rows, readSet: readSet.serialize().toString('base64'),
    }
    const sealed = keys.snapshot(keys.queryId(args), version, rows)
    console.log(`${rows.length} rows, shared snapshot: cached ${size(snapshot)} B, confidential ${size(sealed)} B`)
  }
  const registrations = catalog(path)
  const start = performance.now()
  registrations.batch(() => {
    for (let room = 1; room <= n; room++) {
      const args = { room, limit: 50 }
      const set = source.query(recentSql, recentParams(args)).readSet
      registrations.save(keys.queryId(args), args, set)
    }
  })
  source.close()
  registrations.close()
  console.log(`${n} queries, one per room. Bulk setup ${(performance.now() - start).toFixed(1)} ms`)
  const bytes = statSync(path).size

  const load = performance.now()
  const store = catalog(path)
  const index = new ReadSetIndex<string>()
  let wireBytes = 0
  for (const { id, dependencies } of store.entries()) {
    wireBytes += dependencies.length
    index.insert(id, ReadSet.deserialize(dependencies))
  }
  assert.equal(index.size, n)
  console.log(`Rebuild full gateway index from local sidecar ${(performance.now() - load).toFixed(1)} ms`)
  console.log(`Raw read sets ${wireBytes} B. SQLite sidecar including IDs and index ${bytes} B`)

  const saves = []
  for (let i = 0; i < 31; i++) {
    const args = { room: 1 + Math.floor(i * n / 31), limit: 50 }
    const id = keys.queryId(args)
    const set = index.get(id)!
    const t = performance.now()
    store.save(id, args, set)
    saves.push(performance.now() - t)
  }
  console.log(`Single registration, median SQLite autocommit ${median(saves).toFixed(3)} ms`)

  const changes = db.changes()
  // Prepare identical native events outside the timer. Keep the original
  // subscriptions fixed and probe different rooms with a single new row.
  const probes = Array.from({ length: 101 }, (_, i) => {
    const room = 1 + Math.floor(i * n / 101)
    db.writeSync(tx => tx.run("INSERT INTO messages (room, body) VALUES (?, 'after')", [room]))
    return { event: changes.tryNext()!, ids: [keys.queryId({ room })] }
  })
  db.writeSync(tx => tx.exec("UPDATE messages SET body = 'old' WHERE id = 1"))
  const outside = changes.tryNext()!
  assert.deepEqual(index.affected(outside), [])
  assert.deepEqual(store.affected(outside), [])

  function time(name: string, find: (event: CommitEvent) => string[]) {
    const values = probes.map(({ event, ids }) => {
      const start = performance.now()
      const actual = find(event)
      const elapsed = performance.now() - start
      assert.deepEqual(actual, ids)
      return elapsed
    })
    console.log(`${name} median match ${(median(values) * 1000).toFixed(2)} µs`)
  }
  time('gateway', event => index.affected(event))
  time('singleton', event => store.affected(event).map(row => row.id))
  store.close()
  time('reopen', event => {
    const reopened = catalog(path)
    const ids = reopened.affected(event).map(row => row.id)
    reopened.close()
    return ids
  })
  changes.close()
  db.close()
}

// In-process transport for both relays. Include real child process startup,
// request handling, commits, fanout and worker exit. No network latency.
async function lifecycle(dir: string, confidential: boolean) {
  const secret = randomBytes(64)
  if (confidential) writeFileSync(join(dir, 'keys'), secret, { mode: 0o600 })
  const keys = channel(secret)
  const cache = new Map<string, Snapshot>()
  const relay = confidential ? gateway(launcher(dir)) : cached(
    await hypervisor(join(dir, 'chat.db'), async page => { cache.set(page.key, page) }),
    async id => cache.get(id),
  )
  const url = 'http://localhost/_sqlive/'
  const read = confidential ? { name: 'read', args: keys.read({ room: 7 }) } : { name: 'recent', args: { room: 7 } }
  const updates: unknown[] = []
  const socket = relay.openSocket(new Request(url), {
    send: text => updates.push(JSON.parse(text)), close: () => assert.fail('Unexpected close'),
  })
  async function request(room?: number) {
    let call = read
    if (room) {
      const args = { room, body: 'Hello SqLive' }
      call = confidential ? { name: 'write', args: keys.write(args) } : { name: 'post', args }
    }
    const start = performance.now()
    const response = await relay.fetch(new Request(url + (room ? 'mutate' : 'query'), {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(call),
    }))
    const receipt = performance.now() - start
    assert.equal(response.ok, true)
    await relay.drain()
    return { receipt, total: performance.now() - start }
  }
  const cold = await request()
  socket.message(JSON.stringify({ type: 'subscribe', id: 1, ...read }))
  await relay.drain()
  assert.equal(updates.length, 1)
  const unrelated = await request(8)
  assert.equal(updates.length, 1)
  const matching = await request(7)
  assert.equal(updates.length, 2)
  socket.close()
  relay.close()
  assert.equal(relay.stats.evaluations, 2)
  return {
    wakes: relay.stats.wakes, cold: cold.total, unrelated: unrelated.total,
    commitReply: matching.receipt, matching: matching.total,
  }
}

const n = Number(process.argv[2] ?? 10_000)
if (!Number.isSafeInteger(n) || n < 1) throw new Error('Expected a positive registration count')
const dir = mkdtempSync(join(process.env.SQLIVE_BENCH_DIR ?? tmpdir(), 'sqlive-bench-'))
try {
  // Fork before allocating the large reference index in the parent process.
  console.log('Single subscription, 5 runs, median milliseconds through drain')
  for (const confidential of [false, true]) {
    const runs: Awaited<ReturnType<typeof lifecycle>>[] = []
    for (let i = 0; i < 5; i++) runs.push(await lifecycle(mkdtempSync(join(dir, 'run-')), confidential))
    console.log(confidential ? 'confidential' : 'cached', Object.fromEntries(
      (Object.keys(runs[0]!) as (keyof typeof runs[number])[]).map(key =>
        [key, Number(median(runs.map(run => run[key])).toFixed(2))]),
    ))
  }
  match(dir, n)
} finally {
  rmSync(dir, { recursive: true, force: true })
}
