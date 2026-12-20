import { CommitEvent, ReadSet, ReadSetIndex } from '@danthegoodman/sqlive'
import type { Failure } from '@danthegoodman/sqlive-protocol'
import { publish, serial, transport, type Topic } from '../transport.js'
import { recentQuery, type RecentQuery } from './key.js'
import type { Notice } from './fanout.js'
import type { Hypervisor } from './hypervisor.js'
import type { Snapshots, Snapshot } from './store.js'
import type { Page } from './worker.js'

interface Entry extends Topic<Entry> {
  query: RecentQuery
  version: number
}

function decode(notice: Notice) {
  if (!notice.event) return
  try {
    const event = CommitEvent.deserialize(Buffer.from(notice.event, 'base64'))
    if (event.version === notice.version) return event
  } catch { /* Treat an unreadable event as a reset. */ }
}

export function gateway(host: Hypervisor, get: Snapshots['get']) {
  const queue = serial()
  const pages = new Map<string, Entry>()
  const index = new ReadSetIndex<string>()
  // Limit the memory used by HTTP reads that never get a subscriber.
  const idle = new Set<Entry>()
  let hits = 0
  let checked = host.feed.version

  function evict(entry: Entry) {
    const { key } = entry.query
    if (pages.get(key) !== entry) return
    idle.delete(entry)
    pages.delete(key)
    index.delete(key)
  }

  function install(query: RecentQuery, page: Page, set = ReadSet.deserialize(Buffer.from(page.readSet, 'base64'))) {
    const { key } = query
    const body = JSON.stringify({ data: page.data, version: page.version })
    index.insert(key, set)
    const existing = pages.get(key)
    if (existing) {
      existing.body = body
      existing.version = page.version
      return existing
    }
    const entry: Entry = { query, body, version: page.version }
    pages.set(key, entry)
    return entry
  }

  function restore(saved: Snapshot) {
    let set: ReadSet
    try { set = ReadSet.deserialize(Buffer.from(saved.readSet, 'base64')) }
    catch { return } // Unsupported or damaged dependencies require a fresh evaluation.
    if (set.version !== saved.version) return
    const replay = host.feed.since(saved.version)
    if (!replay) return
    for (const notice of replay) {
      const event = decode(notice)
      if (!event || set.intersects(event)) return
    }
    return set
  }

  async function read(query: RecentQuery): Promise<Entry | Failure> {
    const { key } = query
    const cached = pages.get(key)
    if (cached) { hits++; return cached }

    // The gateway is already listening. Include events that arrived during the GET.
    const saved = await get(key)
    if (saved) {
      if (saved.generation !== host.generation || saved.key !== key) {
        return { error: { code: 'wrong_snapshot', message: 'Use a fresh object for this temporary database' } }
      }
      const set = restore(saved)
      if (set) {
        hits++
        return install(query, saved, set)
      }
    }
    return install(query, await host.refresh(query, host.feed.version))
  }

  async function apply(notice: Notice) {
    if (notice.version <= checked) return
    const event = decode(notice)
    const affected = new Set(event ? index.affected(event) : pages.keys())
    if (notice.version > checked + 1) {
      for (const [key, page] of pages) if (page.version < notice.version - 1) affected.add(key)
    }
    for (const key of affected) {
      const entry = pages.get(key)
      if (!entry || entry.version >= notice.version) continue
      if (!entry.listeners) { evict(entry); continue }
      const page = await host.refresh(entry.query, notice.version)
      if (pages.get(key) !== entry) continue // last socket left during the refresh
      install(entry.query, page)
      publish(entry)
    }
    checked = notice.version
  }

  const io = transport<Entry>(queue, {
    async read(call) {
      const query = call.name === 'recent' && recentQuery(call.args)
      if (query) return read(query)
    },
    // Mutations bypass the read queue, which may be waiting for storage.
    async mutate(call) {
      if (call.name === 'post') return host.mutate(call)
    },
    listen(entry) { idle.delete(entry) },
    idle(entry, lastListener) {
      if (lastListener) return evict(entry)
      idle.add(entry)
      if (idle.size > 128) evict(idle.values().next().value!)
    },
  })

  const unsubscribe = host.feed.subscribe(notice => {
    void queue.run(() => apply(notice)).catch(() => {
      // On refresh failure reconnect from a fresh snapshot.
      for (const entry of pages.values()) evict(entry)
      io.disconnect(1011)
    })
  })

  return {
    get stats() { return { ...host.stats, hits } },
    sleep: host.sleep,
    fetch: io.fetch,
    openSocket: io.openSocket,
    async drain() {
      await host.drain()
      await queue.drain()
      await host.drain()
    },
    close() {
      unsubscribe()
      io.disconnect()
      for (const entry of pages.values()) evict(entry)
    },
  }
}
