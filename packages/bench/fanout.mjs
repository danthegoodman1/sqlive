// One commit reaching many viewers of one room, over in-process sockets on
// one connection each. Times run from the commit's return to the last
// viewer's update, and each update is checked against a fresh query.
import assert from 'node:assert/strict'
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { LiveDb } from '@danthegoodman/sqlive'
import { defineApp, query } from '@danthegoodman/sqlive-server'
import { recentArgs, recentParams, recentSql, schema } from '../example/dist/app.js'
import { median } from './worker.mjs'

const root = process.env.SQLIVE_BENCH_DIR ?? resolve(import.meta.dirname, '../../target/bench')
const room = 7
const commits = 101

const recent = query({
  args: recentArgs,
  handler: ({ db }, args) => db.query(recentSql, recentParams(args)),
})
// Reads the request, as a permission check does.
const checked = query({
  args: recentArgs,
  handler({ db, request }, args) {
    assert.equal(request.headers.get('x-user'), 'viewer')
    return db.query(recentSql, recentParams(args))
  },
})

async function trial(dir, name, viewers) {
  const db = new LiveDb(join(dir, `${name}-${viewers}.db`))
  db.writeSync(tx => {
    tx.exec(schema)
    for (let i = 0; i < 50; i++) tx.run('INSERT INTO messages (room, body) VALUES (?, ?)', [room, 'message ' + i])
  })
  const app = defineApp({ db, queries: { recent, checked }, mutations: {} })
  const request = new Request('http://localhost/_sqlive/subscribe', { headers: { 'x-user': 'viewer' } })
  const latest = []
  let received = 0
  let all = () => {}
  for (let i = 0; i < viewers; i++) {
    app.openSocket(request, {
      send(text) {
        latest[i] = text
        if (++received === viewers) all()
      },
      close() {},
    }).message(JSON.stringify({ type: 'subscribe', id: i, name, args: { room } }))
  }
  assert.equal(received, viewers)
  const times = []
  for (let i = 0; i < commits; i++) {
    received = 0
    const done = new Promise(resolve => { all = resolve })
    const { version } = db.writeSync(tx => tx.run('INSERT INTO messages (room, body) VALUES (?, ?)', [room, 'new ' + i]))
    const start = performance.now()
    await done
    times.push(performance.now() - start)
    const { rows } = db.query(recentSql, recentParams({ room, limit: 50 }))
    const data = JSON.stringify(rows)
    for (const [id, text] of latest.entries()) {
      const update = JSON.parse(text)
      assert.deepEqual([update.id, update.version, JSON.stringify(update.data)], [id, version, data])
    }
  }
  app.close()
  db.close()
  return median(times)
}

mkdirSync(root, { recursive: true })
const dir = mkdtempSync(join(root, 'fanout-'))
try {
  console.log('| Viewers | Handler ignores the request | Handler reads the request |')
  console.log('| ---: | ---: | ---: |')
  for (const viewers of [1, 100, 1000, 5000]) {
    const [shared, own] = [await trial(dir, 'recent', viewers), await trial(dir, 'checked', viewers)]
    console.log(`| ${viewers.toLocaleString('en-US')} | ${shared.toFixed(2)} ms | ${own.toFixed(2)} ms |`)
  }
} finally {
  rmSync(dir, { recursive: true, force: true })
}
