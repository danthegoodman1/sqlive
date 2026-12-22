import assert from 'node:assert/strict'
import { test } from 'node:test'
import { inspect } from 'node:util'
import { runInNewContext } from 'node:vm'
import { CommitEvent, ReadSet, ReadSetIndex } from '../index.mjs'
import { settle, tempDb } from './helpers.mjs'

const SCHEMA = `
  CREATE TABLE todos (id INTEGER PRIMARY KEY, list_id INTEGER NOT NULL, title TEXT NOT NULL, done INTEGER NOT NULL DEFAULT 0);
  CREATE TABLE tags (name TEXT PRIMARY KEY, n INTEGER) WITHOUT ROWID;
`

async function todos(t, options) {
  const opened = tempDb(t, options)
  await opened.db.write((tx) => tx.exec(SCHEMA))
  return opened
}

test('an event lists each row change with its old and new values', async (t) => {
  const { db } = await todos(t)
  const stream = db.changes()
  await db.write((tx) => {
    tx.run('INSERT INTO todos (list_id, title) VALUES (5, ?)', ['milk'])
    tx.run('INSERT INTO todos (list_id, title) VALUES (5, ?)', ['eggs'])
    tx.run('INSERT INTO tags VALUES (?, ?)', ['home', 1])
  })
  await db.write((tx) => {
    tx.run('UPDATE todos SET done = 1 WHERE id = 1')
    tx.run('DELETE FROM todos WHERE id = 2')
    tx.run('UPDATE tags SET n = 2')
  })
  const inserted = stream.tryNext()
  const changed = stream.tryNext()
  assert.equal(stream.tryNext(), undefined)
  assert.equal(inserted.version, 2)
  assert.equal(inserted.schemaChanged, false)
  assert.deepEqual(inserted.wholeTables, [])
  assert.deepEqual(inserted.changes, [
    { table: 'todos', op: 'insert', rowid: 1, old: null, new: { id: 1, list_id: 5, title: 'milk', done: 0 } },
    { table: 'todos', op: 'insert', rowid: 2, old: null, new: { id: 2, list_id: 5, title: 'eggs', done: 0 } },
    { table: 'tags', op: 'insert', rowid: null, old: null, new: { name: 'home', n: 1 } },
  ])
  assert.deepEqual(changed.changes, [
    {
      table: 'todos',
      op: 'update',
      rowid: 1,
      old: { id: 1, list_id: 5, title: 'milk', done: 0 },
      new: { id: 1, list_id: 5, title: 'milk', done: 1 },
    },
    { table: 'todos', op: 'delete', rowid: 2, old: { id: 2, list_id: 5, title: 'eggs', done: 0 }, new: null },
    { table: 'tags', op: 'update', rowid: null, old: { name: 'home', n: 1 }, new: { name: 'home', n: 2 } },
  ])
  assert.equal(changed.changes, changed.changes, 'changes convert once')
  assert.match(inspect(changed), /CommitEvent \{\s+version: 3,/)
  assert.deepEqual(JSON.parse(JSON.stringify(changed)).version, 3)
})

test('independent gateways route the same commit after the writer exits', async (t) => {
  const { db } = await todos(t)
  db.writeSync((tx) => tx.run("INSERT INTO todos (list_id, title) VALUES (7, 'milk')"))
  const watch = (list) => db.query('SELECT title FROM todos WHERE list_id = ?', [list]).readSet.serialize()
  const [seven, eight, nine] = [7, 8, 9].map(watch)
  const stream = db.changes()
  db.writeSync((tx) => tx.run('UPDATE todos SET list_id = 8'))
  const bytes = stream.tryNext().serialize()
  const refreshed = watch(7)
  db.close()

  const a = new ReadSetIndex().insert(7, ReadSet.deserialize(seven))
  const b = new ReadSetIndex().insert(8, ReadSet.deserialize(eight)).insert(9, ReadSet.deserialize(nine))
  assert.deepEqual(a.affected(CommitEvent.deserialize(bytes)), [7])
  assert.deepEqual(b.affected(CommitEvent.deserialize(bytes)), [8])
  a.insert(7, ReadSet.deserialize(refreshed))
  assert.deepEqual(a.affected(CommitEvent.deserialize(bytes)), [], 'the new snapshot already includes this commit')
})

test('commit events use the Rust v1 format and reject invalid input', (t) => {
  const { db } = tempDb(t)
  db.writeSync((tx) => tx.exec('CREATE TABLE t(k)'))
  const stream = db.changes()
  db.writeSync((tx) => tx.exec('INSERT INTO t VALUES(42)'))
  const event = stream.tryNext()
  const v1 = Buffer.from(
    '53514c450102000000000000000000010001740101016b000100000000000000012a00000000000000d12ac5a6cbcd962c',
    'hex',
  )
  assert.deepEqual(event.serialize(), v1)
  const padded = new Uint8Array(new SharedArrayBuffer(v1.length + 2))
  padded.set(v1, 1)
  const restored = CommitEvent.deserialize(padded.subarray(1, -1))
  padded.fill(0)
  assert.ok(restored instanceof CommitEvent)
  assert.deepEqual(restored.toJSON(), event.toJSON())
  restored.changes[0].new.k = 0
  assert.deepEqual(restored.serialize(), v1, 'editing the JS view leaves the native event intact')
  for (const invalid of [null, {}, 'bytes', v1.buffer, new Uint16Array(10)]) {
    assert.throws(() => CommitEvent.deserialize(invalid), TypeError)
  }
  const readSet = db.query('SELECT k FROM t').readSet.serialize()
  const damaged = Buffer.from(v1)
  damaged[33]++
  for (const invalid of [new Uint8Array(), v1.subarray(1), damaged, readSet, Buffer.concat([v1, v1])]) {
    assert.throws(() => CommitEvent.deserialize(invalid), { code: 'ERR_SQLIVE_INVALID_COMMIT_EVENT' })
  }
})

test('commit routing preserves 64-bit integers without materializing JS rows', (t) => {
  const { db } = tempDb(t)
  db.writeSync((tx) => tx.exec('CREATE TABLE t(id INTEGER PRIMARY KEY, body)'))
  const id = 9223372036854775807n
  const { readSet } = db.query('SELECT body FROM t WHERE id = ?', [id])
  const stream = db.changes()
  db.writeSync((tx) => tx.exec("INSERT INTO t VALUES(9223372036854775807, x'ff00')"))
  const bytes = stream.tryNext().serialize()
  const event = CommitEvent.deserialize(bytes)
  assert.equal(readSet.intersects(event), true)
  assert.throws(() => event.changes, RangeError)
  const safe = CommitEvent.deserialize(event.serialize(), { safeIntegers: true })
  assert.equal(safe.changes[0].rowid, id)
  assert.deepEqual(safe.changes[0].new, { id, body: Buffer.from([255, 0]) })
})

test('a stream yields retained events, then waits for new ones', async (t) => {
  const { db } = await todos(t)
  const before = db.version
  await db.write((tx) => tx.run('INSERT INTO todos (list_id, title) VALUES (1, ?)', ['a']))
  const seen = []
  const reading = (async () => {
    for await (const event of db.changesSince(before)) {
      seen.push(event.version)
      if (seen.length === 3) break
    }
  })()
  await settle()
  assert.deepEqual(seen, [before + 1])
  await db.write((tx) => tx.run('INSERT INTO todos (list_id, title) VALUES (1, ?)', ['b']))
  db.writeSync((tx) => tx.run('INSERT INTO todos (list_id, title) VALUES (1, ?)', ['c']))
  await reading
  assert.deepEqual(seen, [before + 1, before + 2, before + 3])
})

test('several pending next() calls resolve in order', async (t) => {
  const { db } = await todos(t)
  const stream = db.changes()
  const first = stream.next()
  const second = stream.next()
  await db.write((tx) => tx.run('INSERT INTO todos (list_id, title) VALUES (1, ?)', ['a']))
  await db.write((tx) => tx.run('INSERT INTO todos (list_id, title) VALUES (1, ?)', ['b']))
  assert.equal((await first).value.version, 2)
  assert.equal((await second).value.version, 3)
})

test('a stream that falls behind the log lags once, with where it stood', async (t) => {
  const { db } = await todos(t, { logCapacity: 2 })
  const stream = db.changesSince(db.version)
  for (let i = 0; i < 4; i++) {
    await db.write((tx) => tx.run('INSERT INTO todos (list_id, title) VALUES (1, ?)', [`t${i}`]))
  }
  await assert.rejects(stream.next(), { code: 'ERR_SQLIVE_LAGGED', requested: 1, oldest: 3 })
  assert.deepEqual(await stream.next(), { value: undefined, done: true })
  assert.throws(() => db.changesSince(99), { code: 'ERR_SQLIVE_FUTURE_VERSION', requested: 99, latest: 5 })
})

test('a subscription keeps the parameters it was given', async (t) => {
  const { db } = await todos(t)
  const params = [5]
  const subscription = db.subscribe('SELECT title FROM todos WHERE list_id = ? ORDER BY id', params)
  await subscription.next()
  params[0] = 6
  await db.write((tx) => tx.run('INSERT INTO todos (list_id, title) VALUES (5, ?)', ['five']))
  assert.deepEqual((await subscription.next()).value.rows, [{ title: 'five' }])
  assert.deepEqual(subscription.params, [5])
  subscription.close()
})

test('nothing a caller does to a subscription changes what it reads', async (t) => {
  const { db } = await todos(t)
  db.writeSync((tx) => tx.exec("INSERT INTO todos (list_id, title) VALUES (5, 'mine'), (6, 'theirs')"))
  const buffer = runInNewContext('new Uint8Array([7]).buffer')
  const sql = 'SELECT title, :blob AS blob FROM todos WHERE list_id = :list ORDER BY id'
  const subscription = db.subscribe(sql, { list: 5, blob: buffer })
  const { value } = await subscription.next()
  new Uint8Array(buffer)[0] = 0
  assert.ok(subscription.params.hasOwnProperty('list'))
  subscription.params.list = 6
  subscription.params.blob[0] = 0
  assert.throws(() => { subscription.params = { list: 6 } }, TypeError)
  assert.throws(() => { subscription.sql = 'SELECT title FROM todos' }, TypeError)
  value.rows[0].title = 'edited'
  value.rows[0].blob[0] = 0
  value.rows.reverse().pop()
  assert.deepEqual(subscription.result.rows, [{ title: 'mine', blob: Buffer.from([7]) }])
  // Small buffers from `Buffer.from` would share the memory behind them.
  for (const { blob } of [subscription.params, subscription.result.rows[0]]) new Uint8Array(blob.buffer).fill(0)
  db.writeSync((tx) => tx.run("INSERT INTO todos (list_id, title) VALUES (5, 'second')"))
  const expected = [{ title: 'mine', blob: Buffer.from([7]) }, { title: 'second', blob: Buffer.from([7]) }]
  const second = (await subscription.next()).value
  assert.deepEqual(second.rows, expected)
  second.rows[1].title = 'edited'
  second.rows[1].blob[0] = 0
  second.rows.shift()
  assert.deepEqual(subscription.result.rows, expected)
  assert.equal(subscription.sql, sql)
  subscription.close()
})

test('a parameter or a column can be named __proto__', async (t) => {
  const { db } = tempDb(t)
  db.writeSync((tx) => tx.exec('CREATE TABLE p (id INTEGER PRIMARY KEY, "__proto__")'))
  const events = db.changes()
  const sql = 'SELECT id FROM p WHERE "__proto__" IS :__proto__'
  const params = JSON.parse('{"__proto__": 5}')
  const subscription = db.subscribe(sql, params)
  assert.deepEqual((await subscription.next()).value.rows, [])
  db.writeSync((tx) => tx.exec('INSERT INTO p VALUES (1, 5), (2, NULL)'))
  assert.deepEqual((await subscription.next()).value.rows, [{ id: 1 }])
  assert.deepEqual(db.query(sql, params).rows, [{ id: 1 }])
  subscription.close()
  const [first, second] = events.tryNext().changes
  assert.deepEqual(Object.entries(first.new), [['id', 1], ['__proto__', 5]])
  assert.deepEqual(Object.entries(second.new), [['id', 2], ['__proto__', null]])
  assert.equal(Object.getPrototypeOf(second.new), Object.prototype)
  events.close()
})

test('a subscription that falls behind the log re-runs and catches up', async (t) => {
  const { db } = await todos(t, { logCapacity: 2 })
  const subscription = db.subscribe('SELECT title FROM todos ORDER BY id')
  assert.deepEqual((await subscription.next()).value.rows, [])
  // The follower receives the first event, which the subscription does not
  // read; the synchronous writes after it leave the log before the follower
  // runs again, so only a re-run after the lag can show them.
  db.writeSync((tx) => tx.run('INSERT INTO tags VALUES (?, 1)', ['other']))
  for (let i = 0; i < 5; i++) db.writeSync((tx) => tx.run('INSERT INTO todos (list_id, title) VALUES (1, ?)', [`t${i}`]))
  const { value } = await subscription.next()
  assert.deepEqual(value.rows.map((row) => row.title), ['t0', 't1', 't2', 't3', 't4'])
  await db.write((tx) => tx.run('DELETE FROM todos WHERE title = ?', ['t0']))
  assert.equal((await subscription.next()).value.rows.length, 4)
  subscription.close()
  assert.deepEqual(await subscription.next(), { value: undefined, done: true })
})

test('a waiting stream ends when the database closes', async (t) => {
  const { db } = await todos(t)
  const stream = db.changes()
  const pending = stream.next()
  db.close()
  assert.deepEqual(await pending, { value: undefined, done: true })
})

test('closing while writes are queued delivers their events before ending streams', async (t) => {
  const { db } = await todos(t)
  const stream = db.changes()
  const collected = (async () => {
    const versions = []
    for await (const event of stream) versions.push(event.version)
    return versions
  })()
  const w1 = db.write((tx) => tx.run('INSERT INTO todos (list_id, title) VALUES (1, ?)', ['a']))
  const w2 = db.write((tx) => tx.run('INSERT INTO todos (list_id, title) VALUES (1, ?)', ['b']))
  db.close()
  const [r1, r2] = await Promise.all([w1, w2])
  const versions = await collected
  assert.deepEqual(versions, [r1.version, r2.version])
})

test('a subscription snapshots byte-array parameters and omits readSet from results', async (t) => {
  const { db } = await todos(t)
  await db.write((tx) => tx.exec('CREATE TABLE blobs (id INTEGER PRIMARY KEY, b BLOB)'))
  const buf = Buffer.from([1, 2, 3])
  const sub = db.subscribe('SELECT id FROM blobs WHERE b = ?', [buf])
  const first = (await sub.next()).value
  assert.equal('readSet' in first, false)
  // Mutate the caller's buffer after subscribing; re-runs must keep [1, 2, 3].
  buf[0] = 99
  await db.write((tx) => tx.run('INSERT INTO blobs VALUES (1, ?)', [Buffer.from([1, 2, 3])]))
  const second = (await sub.next()).value
  assert.deepEqual(second.rows, [{ id: 1 }])
  sub.close()
})

test('ReadSetIndex treats -0 and +0 as the same key', async (t) => {
  const { db } = await todos(t)
  const index = new ReadSetIndex()
  const { readSet } = db.query('SELECT * FROM todos WHERE list_id = 1')
  index.insert(-0, readSet)
  assert.equal(index.has(0), true)
  assert.equal(index.size, 1)
  index.insert(0, readSet)
  assert.equal(index.size, 1)
  assert.equal(index.delete(0), true)
  assert.equal(index.size, 0)
})

test('a subscription query that sees a newer version wakes waiting streams', async (t) => {
  const { db, path } = await todos(t)
  const { LiveDb } = await import('../index.mjs')
  const stream = db.changes()
  const pending = stream.next()
  // Another handle advances the database version.
  const other = new LiveDb(path)
  other.writeSync((tx) => tx.run('INSERT INTO todos (list_id, title) VALUES (1, ?)', ['external']))
  other.close()
  // Subscribing observes the newer version and lags waiting streams.
  const sub = db.subscribe('SELECT * FROM todos')
  await assert.rejects(pending, { code: 'ERR_SQLIVE_LAGGED' })
  sub.close()
})

test('a transaction past the change cap names its table whole', async (t) => {
  const { db } = await todos(t, { tableChanges: 3 })
  const stream = db.changes()
  await db.write((tx) => {
    for (let i = 0; i < 5; i++) tx.run('INSERT INTO todos (list_id, title) VALUES (1, ?)', [`t${i}`])
    tx.run('INSERT INTO tags VALUES (?, 1)', ['x'])
  })
  const event = stream.tryNext()
  assert.deepEqual(event.wholeTables, ['todos'])
  assert.deepEqual(event.changes.map((change) => change.table), ['tags'])
})

test('DDL publishes a schema change with no rows', async (t) => {
  const { db } = await todos(t)
  const stream = db.changes()
  await db.write((tx) => tx.exec('CREATE INDEX todos_by_list ON todos (list_id)'))
  const event = stream.tryNext()
  assert.equal(event.schemaChanged, true)
  assert.deepEqual(event.changes, [])
})

test('read sets say which events can change their results', async (t) => {
  const { db } = await todos(t)
  await db.write((tx) => {
    for (let i = 1; i <= 12; i++) tx.run('INSERT INTO todos (list_id, title) VALUES (?, ?)', [i % 2 === 0 ? 5 : 6, `t${i}`])
  })
  const { readSet } = db.query('SELECT id, title FROM todos WHERE list_id = ? ORDER BY id DESC LIMIT 3', [5])
  assert.equal(readSet.everyCommit, false)
  assert.equal(String(readSet), 'todos[id, list_id, title] where list_id = 5 AND id >= 8')
  assert.deepEqual(readSet.tables, [
    { name: 'todos', columns: ['id', 'list_id', 'title'], everyColumn: false, filter: 'list_id = 5 AND id >= 8' },
  ])
  assert.equal(readSet.readsRowsOf('todos'), true)
  assert.equal(readSet.readsRowsOf('tags'), false)
  const stream = db.changesSince(readSet.version)
  await db.write((tx) => tx.run('INSERT INTO todos (list_id, title) VALUES (6, ?)', ['other list']))
  await db.write((tx) => tx.run('UPDATE todos SET done = 1 WHERE id = 12'))
  await db.write((tx) => tx.run('UPDATE todos SET title = ? WHERE id = 2', ['outside the window']))
  await db.write((tx) => tx.run('UPDATE todos SET title = ? WHERE id = 10', ['inside']))
  const results = [stream.tryNext(), stream.tryNext(), stream.tryNext(), stream.tryNext()].map((event) =>
    readSet.intersects(event),
  )
  assert.deepEqual(results, [false, false, false, true])
  assert.equal(db.query("SELECT name FROM pragma_table_info('todos')").readSet.everyCommit, true)
})

test('saved read sets use the Rust v2 format and restore native index entries', (t) => {
  const { db } = tempDb(t)
  db.writeSync((tx) => tx.exec("CREATE TABLE t(x COLLATE NOCASE, y); INSERT INTO t VALUES ('a', 7)"))
  const { readSet } = db.query('SELECT y FROM t WHERE x = ? ORDER BY y DESC LIMIT 1', ['A'])
  const v2 = Buffer.from(
    '53514c520201000000000000000001017400000201780179010201780100030141017900070107000000000000000100402cbc928a9a2c2c',
    'hex',
  )
  assert.deepEqual(readSet.serialize(), v2)
  // Version 1 could leave out a table that a query named `MAIN.t`.
  const v1 = Buffer.from(
    '53514c520101000000000000000001017400000201780179010201780100030141017900070107000000000000000100f3a0248138f59f76',
    'hex',
  )
  assert.throws(() => ReadSet.deserialize(v1), { code: 'ERR_SQLIVE_INVALID_READ_SET' })
  const padded = new Uint8Array(v2.length + 2)
  padded.set(v2, 1)
  const restored = ReadSet.deserialize(padded.subarray(1, -1))
  padded.fill(0)
  assert.ok(restored instanceof ReadSet)
  assert.deepEqual(restored.toJSON(), readSet.toJSON())
  assert.equal(restored.readsRowsOf('T'), true)
  const index = new ReadSetIndex().insert('t', restored)
  assert.deepEqual(index.get('t').serialize(), v2)
  const stream = db.changesSince(restored.version)
  for (const [y, hit] of [[6, false], [8, true]]) {
    db.writeSync((tx) => tx.run("INSERT INTO t VALUES ('a', ?)", [y]))
    const event = stream.tryNext()
    assert.equal(restored.intersects(event), hit)
    assert.deepEqual(index.affected(event), hit ? ['t'] : [])
  }
})

test('read sets can be restored without an open database and reject invalid input', (t) => {
  const { db } = tempDb(t)
  const bytes = db.query('SELECT version FROM _sqlive_meta').readSet.serialize()
  db.close()
  assert.equal(ReadSet.deserialize(bytes).everyCommit, true)
  const shared = new Uint8Array(new SharedArrayBuffer(bytes.length))
  shared.set(bytes)
  assert.deepEqual(ReadSet.deserialize(shared).serialize(), bytes)
  for (const invalid of [null, {}, 'bytes', bytes.buffer, new Uint16Array(10)]) {
    assert.throws(() => ReadSet.deserialize(invalid), TypeError)
  }
  const unknown = Buffer.from(bytes)
  unknown[4]++
  for (const invalid of [new Uint8Array(), bytes.subarray(1), unknown, Buffer.concat([bytes, bytes])]) {
    assert.throws(() => ReadSet.deserialize(invalid), { code: 'ERR_SQLIVE_INVALID_READ_SET' })
  }
})

test('a read-set index refuses keys that Rust cannot tell apart', async (t) => {
  const { db } = await todos(t)
  const { readSet } = db.query('SELECT * FROM todos')
  const index = new ReadSetIndex().insert('room 🌍', readSet)
  const lone = 'room ' + String.fromCharCode(0xd800)
  for (const call of ['insert', 'has', 'get', 'delete']) {
    assert.throws(() => index[call](lone, readSet), { name: 'TypeError', message: /surrogate/ })
  }
  assert.equal(index.size, 1)
  assert.equal(index.has('room 🌍'), true)
})

test('a read-set index finds the keys an event affects, by number or string', async (t) => {
  const { db } = await todos(t)
  await db.write((tx) => {
    for (let list = 1; list <= 4; list++) tx.run('INSERT INTO todos (list_id, title) VALUES (?, ?)', [list, 'x'])
  })
  const index = new ReadSetIndex()
  const sql = 'SELECT * FROM todos WHERE list_id = ?'
  for (let list = 1; list <= 4; list++) {
    index.insert(list, db.query(sql, [list]).readSet)
    index.insert(`list ${list}`, db.query(sql, [list]).readSet)
  }
  assert.equal(index.size, 8)
  assert.equal(index.has(2), true)
  assert.equal(String(index.get('list 3')), 'todos[done, id, list_id, title] where list_id = 3')
  const stream = db.changes()
  await db.write((tx) => tx.run('UPDATE todos SET done = 1 WHERE list_id IN (2, 4)'))
  assert.deepEqual(index.affected(stream.tryNext()), [2, 4, 'list 2', 'list 4'])
  assert.equal(index.delete(2), true)
  assert.equal(index.delete(2), false)
  assert.equal(index.size, 7)
})
