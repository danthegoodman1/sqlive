// Isolate the cost of encrypted storage, indexed matching and the chat query.
import assert from 'node:assert/strict'
import { randomBytes, randomUUID } from 'node:crypto'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { LiveDb, ReadSetIndex } from '@danthegoodman/sqlive'
import { recentSql, recentParams, schema } from '../example/dist/app.js'
import { recentQuery } from '../example/dist/cache/key.js'
import { encryptedSnapshots } from '../example/dist/cache/store.js'
import { workers, median } from './worker.mjs'

async function match(dir, n) {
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
    console.log(`${rows.length} rows, encrypted snapshot ${bytes.length} B`)
    console.log(`In-memory encrypted object, median PUT ${us(puts)} µs, GET ${us(gets)} µs`)
  }
  const index = new ReadSetIndex()
  const start = performance.now()
  for (let room = 1; room <= n; room++) {
    const { key, args } = recentQuery({ room })
    const { readSet } = source.query(recentSql, recentParams(args))
    index.insert(key, readSet)
  }
  source.close()
  assert.equal(index.size, n)
  console.log(`${n} rooms. Built the gateway index in ${(performance.now() - start).toFixed(1)} ms`)

  const changes = db.changes()
  // Prepare identical native events outside the timer. Keep the original
  // subscriptions fixed and probe different rooms with a single new row.
  const probes = Array.from({ length: 101 }, (_, i) => {
    const room = 1 + Math.floor(i * n / 101)
    db.writeSync(tx => tx.run("INSERT INTO messages (room, body) VALUES (?, 'after')", [room]))
    return { event: changes.tryNext(), ids: [recentQuery({ room }).key] }
  })
  db.writeSync(tx => tx.exec("UPDATE messages SET body = 'old' WHERE id = 1"))
  const outside = changes.tryNext()
  assert.deepEqual(index.affected(outside), [])
  const samples = probes.map(({ event, ids }) => {
    const t = performance.now()
    const actual = index.affected(event)
    const elapsed = performance.now() - t
    assert.deepEqual(actual, ids)
    return elapsed
  })
  console.log(`Gateway median match ${(median(samples) * 1000).toFixed(2)} µs`)
  changes.close()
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

const n = Number(process.argv.slice(2).find(arg => !arg.startsWith('--')) ?? 10_000)
if (!Number.isSafeInteger(n) || n < 1) throw new Error('Expected a positive registration count')
const dir = mkdtempSync(join(process.env.SQLIVE_BENCH_DIR ?? tmpdir(), 'sqlive-bench-'))
try {
  if (process.argv.includes('--burst')) await workers(dir)
  if (process.argv.includes('--history')) history(dir)
  await match(dir, n)
} finally {
  rmSync(dir, { recursive: true, force: true })
}
