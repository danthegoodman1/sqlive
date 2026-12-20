// Compare complete worker lifecycles, then isolate the cost of matching
// the same commits against indexes of increasing size.
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { randomBytes, randomUUID } from 'node:crypto'
import { mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createInterface } from 'node:readline'
import { fileURLToPath } from 'node:url'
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

async function match(dir: string, n: number) {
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
  function reopen(event: CommitEvent) {
    const reopened = catalog(path)
    const ids = reopened.affected(event).map(row => row.id)
    reopened.close()
    return ids
  }
  time('reopen', reopen)
  changes.close()
  db.close()
  if (coldRun) await coldLookups(path, probes, reopen)
}

async function coldLookups(
  path: string,
  probes: { event: CommitEvent, ids: string[] }[],
  reopen: (event: CommitEvent) => string[],
) {
  const evict = fileURLToPath(new URL('../../confidential/evict.py', import.meta.url))
  function readBytes() {
    const field = readFileSync('/proc/thread-self/io', 'utf8').match(/^read_bytes:\s+(\d+)/m)
    if (!field) throw new Error('Linux storage read counters unavailable')
    return Number(field[1])
  }
  const cold = { us: [] as number[], bytes: [] as number[] }
  const repeat = { us: [] as number[], bytes: [] as number[] }
  // One helper survives all probes. Eviction and verification are outside
  // the timer, with no process startup between samples.
  const helper = spawn('python3', [evict, path], { stdio: ['pipe', 'pipe', 'inherit'] })
  const lines = createInterface({ input: helper.stdout })[Symbol.asyncIterator]()
  try {
    for (const { event, ids } of probes) {
      helper.stdin.write('\n')
      if ((await lines.next()).value !== 'cold') throw new Error('Could not verify eviction')
      for (const sample of [cold, repeat]) {
        const before = readBytes()
        const t = performance.now()
        const actual = reopen(event)
        sample.us.push((performance.now() - t) * 1000)
        sample.bytes.push(readBytes() - before)
        assert.deepEqual(actual, ids)
      }
    }
  } finally {
    helper.stdin.end()
  }
  assert.ok(cold.bytes.every(n => n > 0), 'Expected storage reads on every cold probe')
  for (const [name, sample] of Object.entries({ cold, repeat })) {
    const p95 = sample.us.sort((a, b) => a - b)[Math.floor(sample.us.length * 0.95)]!
    console.log(`${name} reopen p50 ${median(sample.us).toFixed(2)} µs p95 ${p95.toFixed(2)} µs, median read ${median(sample.bytes)} B`)
  }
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

const coldRun = process.argv.includes('--cold')
const n = Number(process.argv.slice(2).find(arg => arg !== '--cold') ?? 10_000)
if (!Number.isSafeInteger(n) || n < 1) throw new Error('Expected a positive registration count')
if (coldRun && (process.platform !== 'linux' || !process.env.SQLIVE_BENCH_DIR)) {
  throw new Error('--cold requires Linux and a disk-backed SQLIVE_BENCH_DIR')
}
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
  await match(dir, n)
} finally {
  rmSync(dir, { recursive: true, force: true })
}
