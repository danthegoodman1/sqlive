// Compare complete worker lifecycles, then isolate the cost of matching
// the same commits against indexes of increasing size.
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { randomBytes, randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { mkdtempSync, readFileSync, rmSync, statSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createInterface } from 'node:readline'
import { fileURLToPath } from 'node:url'
import { LiveDb, ReadSetIndex, ReadSetStore } from '@danthegoodman/sqlive'
import { recentSql, recentParams, schema } from '../example/dist/app.js'
import { recentQuery } from '../example/dist/cache/key.js'
import { encryptedSnapshots } from '../example/dist/cache/store.js'
import { channel } from '../example/dist/confidential/channel.js'
import { workers, median } from './worker.mjs'

async function match(dir, n) {
  const keys = channel(randomBytes(64))
  const path = join(dir, 'queries.db')
  const db = new LiveDb(join(dir, 'bench.db'))
  db.writeSync(tx => tx.exec(`
    ${schema}
    WITH RECURSIVE ids(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM ids WHERE x<60)
    INSERT INTO messages SELECT x, 1, 'before' FROM ids;
  `))
  const source = db.snapshot()
  // Measure the exact bytes that leave the trusted process, excluding the object name.
  let bytes
  const snapshots = encryptedSnapshots(randomBytes(64)).wrap({
    get: async () => bytes, put: async (_, value) => { bytes = value },
  })
  for (const room of [2, 1]) {
    const { key, args } = recentQuery({ room })
    const { rows, version, readSet } = source.query(recentSql, recentParams(args))
    const snapshot = {
      key, version, generation: randomUUID(), data: rows, readSet: readSet.serialize().toString('base64'),
    }
    const sealed = keys.snapshot(keys.queryId(args), version, rows)
    const puts = []
    const gets = []
    for (let i = 0; i < 101; i++) {
      const start = performance.now()
      await snapshots.put(snapshot)
      const end = performance.now()
      const restored = await snapshots.get(key)
      puts.push(end - start)
      gets.push(performance.now() - end)
      assert.deepEqual(restored, snapshot)
    }
    const us = samples => (median(samples) * 1000).toFixed(2)
    console.log(`${rows.length} rows, cached ${bytes.length} B, confidential ${Buffer.byteLength(JSON.stringify(sealed))} B`)
    console.log(`In-memory encrypted object, median PUT ${us(puts)} µs, GET ${us(gets)} µs`)
  }
  const registrations = new ReadSetStore(path)
  const index = new ReadSetIndex()
  const start = performance.now()
  for (let room = 1; room <= n; room++) {
    const args = { room, limit: 50 }
    const id = keys.queryId(args)
    const { readSet } = source.query(recentSql, recentParams(args))
    index.insert(id, readSet)
    registrations.set(id, [readSet])
  }
  source.close()
  registrations.flush()
  registrations.close()
  assert.equal(index.size, n)
  console.log(`${n} rooms. Built both indexes in ${(performance.now() - start).toFixed(1)} ms`)
  console.log(`Private catalog including IDs and index ${statSync(path).size} B`)

  const store = new ReadSetStore(path)
  const saves = []
  for (let i = 0; i < 31; i++) {
    const args = { room: 1 + Math.floor(i * n / 31), limit: 50 }
    const id = keys.queryId(args)
    const set = index.get(id)
    const t = performance.now()
    store.set(id, [set])
    store.flush()
    saves.push(performance.now() - t)
  }
  console.log(`Single registration and flush, median ${median(saves).toFixed(3)} ms`)

  const changes = db.changes()
  // Prepare identical native events outside the timer. Keep the original
  // subscriptions fixed and probe different rooms with a single new row.
  const probes = Array.from({ length: 101 }, (_, i) => {
    const room = 1 + Math.floor(i * n / 101)
    db.writeSync(tx => tx.run("INSERT INTO messages (room, body) VALUES (?, 'after')", [room]))
    return { event: changes.tryNext(), ids: [keys.queryId({ room })] }
  })
  db.writeSync(tx => tx.exec("UPDATE messages SET body = 'old' WHERE id = 1"))
  const outside = changes.tryNext()
  assert.deepEqual(index.affected(outside), [])
  assert.deepEqual(store.affected(outside), [])

  function time(name, find) {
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
  time('singleton', event => store.affected(event))
  store.close()
  function reopen(event) {
    const reopened = new ReadSetStore(path)
    const ids = reopened.affected(event)
    reopened.close()
    return ids
  }
  time('reopen', reopen)
  changes.close()
  db.close()
  if (coldRun) await coldLookups(path, probes, reopen)
}

async function coldLookups(path, probes, reopen) {
  const evict = fileURLToPath(new URL('./evict.py', import.meta.url))
  function readBytes() {
    const field = readFileSync('/proc/thread-self/io', 'utf8').match(/^read_bytes:\s+(\d+)/m)
    if (!field) throw new Error('Linux storage read counters unavailable')
    return Number(field[1])
  }
  const cold = { us: [], bytes: [] }
  const repeat = { us: [], bytes: [] }
  // One helper survives all probes. Eviction and verification are outside
  // the timer, with no process startup between samples.
  const helper = spawn('python3', [evict, path], { stdio: ['pipe', 'pipe', 'inherit'] })
  await once(helper, 'spawn')
  const closed = once(helper, 'close')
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
    await closed
  }
  assert.ok(cold.bytes.every(n => n > 0), 'Expected storage reads on every cold probe')
  for (const [name, sample] of Object.entries({ cold, repeat })) {
    const p95 = sample.us.sort((a, b) => a - b)[Math.floor(sample.us.length * 0.95)]
    console.log(`${name} reopen p50 ${median(sample.us).toFixed(2)} µs p95 ${p95.toFixed(2)} µs, median read ${median(sample.bytes)} B`)
  }
}

// A change lands in exactly one disjoint window. The open interval on
// the right also tests the full predicate after the index lookup.
function ranges(dir, n) {
  const db = new LiveDb(join(dir, 'times.db'))
  db.writeSync(tx => tx.exec('CREATE TABLE times(ts INTEGER)'))
  const store = new ReadSetStore(join(dir, 'windows.db'))
  const source = db.snapshot()
  for (let i = 0; i < n; i++) {
    const { readSet } = source.query('SELECT ts FROM times WHERE ts >= ? AND ts < ?', [i * 100, i * 100 + 100])
    store.set(String(i), [readSet])
  }
  source.close()
  store.flush()
  const events = db.changes()
  const probes = Array.from({ length: 101 }, (_, i) => {
    const window = Math.floor(n * i / 101)
    db.writeSync(tx => tx.run('INSERT INTO times VALUES (?)', [window * 100]))
    return { event: events.tryNext(), window }
  })
  const samples = probes.map(({ event, window }) => {
    const start = performance.now()
    const ids = store.affected(event)
    const elapsed = performance.now() - start
    assert.deepEqual(ids, [String(window)])
    return elapsed
  })
  console.log(`${n} half-open windows, median match ${(median(samples) * 1000).toFixed(2)} µs`)
  events.close()
  store.close()
  db.close()
}

// The same recent query runs on every refresh in all three demos.
function history(dir) {
  const db = new LiveDb(join(dir, 'history.db'))
  db.writeSync(tx => tx.exec(`
    ${schema}
    WITH RECURSIVE ids(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM ids WHERE x<1000000)
    INSERT INTO messages SELECT x, 1 + (x % 10000), 'hello' FROM ids;
  `))
  const rooms = Array.from({ length: 51 }, (_, i) => 1 + (i * 859) % 10000)
  function run(label) {
    const samples = []
    const results = rooms.map(room => {
      const params = recentParams({ room, limit: 50 })
      const start = performance.now()
      const { rows } = db.query(recentSql, params)
      samples.push(performance.now() - start)
      assert.equal(rows.length, 50)
      return rows
    })
    console.log(`1M messages, 10k rooms, ${label} median query ${(median(samples) * 1000).toFixed(2)} µs`)
    return results
  }
  const indexed = run('indexed')
  db.writeSync(tx => tx.exec('DROP INDEX messages_by_room'))
  assert.deepEqual(run('unindexed'), indexed)
  db.close()
}

const coldRun = process.argv.includes('--cold')
const n = Number(process.argv.slice(2).find(arg => !arg.startsWith('--')) ?? 10_000)
if (!Number.isSafeInteger(n) || n < 1) throw new Error('Expected a positive registration count')
if (coldRun && (process.platform !== 'linux' || !process.env.SQLIVE_BENCH_DIR)) {
  throw new Error('--cold requires Linux and a disk-backed SQLIVE_BENCH_DIR')
}
const dir = mkdtempSync(join(process.env.SQLIVE_BENCH_DIR ?? tmpdir(), 'sqlive-bench-'))
try {
  // Fork before allocating the large reference index in the parent process.
  await workers(dir, 1)
  if (process.argv.includes('--burst')) await workers(dir, 100)
  if (process.argv.includes('--history')) history(dir)
  await match(dir, n)
  if (process.argv.includes('--ranges')) ranges(dir, n)
} finally {
  rmSync(dir, { recursive: true, force: true })
}
