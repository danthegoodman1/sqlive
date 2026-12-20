import { execFile } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { existsSync, readFileSync, renameSync, writeFileSync } from 'node:fs'
import { setImmediate, setTimeout } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'
import type { Call } from '@danthegoodman/sqlive-protocol'
import { fanout, serial, type Notice } from './fanout.js'
import type { RecentQuery } from './key.js'
import type { ObjectStore } from './store.js'
import type { Mutation, Page } from './worker.js'

const run = promisify(execFile)
const worker = fileURLToPath(new URL('worker.js', import.meta.url))

// Keep retrying in order while serving. Bound retries at shutdown so the
// host can report a failed drain and recover from its checkpoint on restart.
function publisher() {
  let tail = Promise.resolve()
  let draining = 0
  return {
    enqueue(send: () => Promise<void>) {
      tail = tail.then(async () => {
        await setImmediate()
        for (let attempt = 0; ; attempt++) {
          try { return await send() }
          catch (error) {
            if (draining && attempt >= 2) throw error
            await setTimeout(Math.min(1000, 25 * 2 ** attempt))
          }
        }
      })
      void tail.catch(() => {}) // drain owns the error, never the mutation response
    },
    async drain() {
      draining++
      try { await tail }
      finally { draining-- }
    },
  }
}

export async function hypervisor(database: string, put: ObjectStore['put']) {
  const writer = serial()
  const events = publisher()
  const snapshots = publisher()
  const stats = { wakes: 0, evaluations: 0 }

  async function invoke<T>(call: Call | null): Promise<T> {
    stats.wakes++
    // Keep the presigned URLs out of the SQLite worker.
    const task = run(process.execPath, [worker, database], { env: {} })
    task.child.stdin!.end(JSON.stringify(call))
    return JSON.parse((await task).stdout)
  }

  // A tiny local checkpoint belongs to the database. It contains no query state.
  // Mark it pending before a write, so even a crash after the final commit is detectable.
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
  const feed = fanout(saved.version ?? await invoke<number>(null))
  if (fresh || saved.version === null) checkpoint(feed.version)
  let ticket = 0

  function publish(current: number, notice?: Notice) {
    events.enqueue(async () => {
      if (notice) await feed.publish(notice)
      // An older publication cannot clear a newer mutation's pending marker.
      if (current === ticket) checkpoint(feed.version)
    })
  }

  function mutate(call: Call) {
    return writer.run(async () => {
      const current = ++ticket
      checkpoint(null)
      const { reply, event } = await invoke<Mutation>(call).catch(async error => {
        // The worker could have exited after committing. Reconcile without retrying the SQL.
        publish(current, { version: await invoke<number>(null) })
        throw error
      })
      publish(current, 'error' in reply ? undefined : { version: reply.version, event })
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
      const page = await invoke<Page>({ name: 'recent', args })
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
    async drain() {
      await writer.drain()
      const results = await Promise.allSettled([events.drain(), snapshots.drain()])
      for (const result of results) if (result.status === 'rejected') throw result.reason
    },
  }
}

export type Hypervisor = Awaited<ReturnType<typeof hypervisor>>
