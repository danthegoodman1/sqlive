import { randomUUID } from 'node:crypto'
import { existsSync, readFileSync, renameSync, writeFileSync } from 'node:fs'
import { setImmediate, setTimeout } from 'node:timers/promises'
import type { Call } from '@danthegoodman/sqlive-protocol'
import { fanout, serial, type Notice } from './fanout.js'
import { tenantWorker } from './launch.js'
import type { RecentQuery } from './key.js'
import type { Snapshots } from './store.js'
import type { Mutation, Page } from './worker.js'

// Keep retrying in order while serving. Bound retries at shutdown so the
// host can report a failed drain and recover from its checkpoint on restart.
// A host that serves on resumes with the send that failed.
function publisher() {
  const queue: (() => Promise<void>)[] = []
  let sending: Promise<void> | undefined
  let draining = 0

  async function run() {
    try {
      while (queue.length) {
        await setImmediate()
        for (let attempt = 0; ; attempt++) {
          try { await queue[0]!(); break }
          catch (error) {
            if (draining && attempt >= 2) throw error
            await setTimeout(Math.min(1000, 25 * 2 ** attempt))
          }
        }
        queue.shift()
      }
    } finally { sending = undefined }
  }

  function start() {
    if (!queue.length || sending) return sending
    sending = run()
    void sending.catch(() => {}) // drain owns the error, never the mutation response
    return sending
  }

  return {
    enqueue(send: () => Promise<void>) {
      queue.push(send)
      start()
    },
    async drain() {
      draining++
      try { await start() }
      finally { draining-- }
    },
  }
}

export async function hypervisor(database: string, put: Snapshots['put'], idleMs?: number) {
  const writer = serial()
  const events = publisher()
  const snapshots = publisher()
  const worker = tenantWorker(database, idleMs)
  const stats = { get wakes() { return worker.starts }, evaluations: 0 }

  // A tiny local checkpoint belongs to the database. It contains no query state.
  // One pending marker covers an entire burst, even a crash just after the last commit.
  const file = database + '.cursor'
  const fresh = !existsSync(database)
  const saved: { generation: string, version: number | null } = fresh
    ? { generation: randomUUID(), version: 0 }
    : JSON.parse(readFileSync(file, 'utf8'))
  const { generation } = saved
  function checkpoint(version: number | null) {
    writeFileSync(file + '.tmp', JSON.stringify({ generation, version }), { flush: true })
    renameSync(file + '.tmp', file)
  }

  // The demo's topic is in memory. After a crash, seed a new one at SQLite's
  // actual version. Older snapshots have no replay history and must be refreshed.
  const feed = fanout(saved.version ?? await worker.run<number>('version'))
  if (fresh || saved.version === null) checkpoint(feed.version)
  let pending = false
  let submitted = 0
  let published = 0

  // Either the last publication or the idle timer can finish first.
  function finish() {
    if (!pending || worker.running || published !== submitted) return
    checkpoint(feed.version)
    pending = false
  }
  worker.onSleep(finish)

  function publish(ticket: number, read: () => Promise<Notice | undefined>) {
    events.enqueue(async () => {
      const notice = await read()
      if (notice) await feed.publish(notice)
      published = ticket
      finish()
    })
  }

  function mutate(call: Call) {
    return writer.run(async () => {
      if (!pending) {
        checkpoint(null)
        pending = true
      }
      const current = ++submitted
      const { reply, event } = await worker.run<Mutation>(call).catch(error => {
        // The worker could have exited after committing. Reconcile without retrying
        // the SQL. Publication retries this lookup too, should the next worker fail.
        publish(current, () => writer.run(async () => ({ version: await worker.run<number>('version') })))
        throw error
      })
      const notice = 'error' in reply ? undefined : { version: reply.version, event }
      publish(current, async () => notice)
      return reply
    })
  }

  // Concurrent gateways can share one evaluation. Keep no catalog of cached queries.
  const running = new Map<string, Promise<Page>>()
  async function refresh(query: RecentQuery, minimum: number): Promise<Page> {
    const { key, args } = query
    const pending = running.get(key)
    if (pending) {
      const page = await pending
      if (page.version >= minimum) return page
      return refresh(query, minimum)
    }
    const work = writer.run(async () => {
      stats.evaluations++
      const page = await worker.run<Page>({ name: 'recent', args })
      if (page.version < minimum) throw new Error('SQLite is behind the requested version')
      snapshots.enqueue(() => put({ ...page, generation, key }))
      return page
    })
    running.set(key, work)
    try { return await work }
    finally { running.delete(key) }
  }

  return {
    generation, feed, stats, mutate, refresh,
    sleep: () => writer.run(worker.sleep),
    async drain() {
      await writer.drain()
      const results = await Promise.allSettled([events.drain(), snapshots.drain()])
      for (const result of results) if (result.status === 'rejected') throw result.reason
    },
  }
}

export type Hypervisor = Awaited<ReturnType<typeof hypervisor>>
