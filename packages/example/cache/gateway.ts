import { CommitEvent, ReadSet, ReadSetIndex } from '@danthegoodman/sqlive'
import { isCall, isCommand, paths, type Failure, type Result } from '@danthegoodman/sqlive-protocol'
import type { Socket } from '@danthegoodman/sqlive-server'
import { recentQuery, type RecentQuery } from './key.js'
import { serial, type Notice } from './fanout.js'
import type { Hypervisor } from './hypervisor.js'
import type { ObjectStore, Snapshot } from './store.js'
import type { Page } from './worker.js'

const failure = { error: { code: 'invalid_args', message: 'Invalid chat request' } }

interface Entry {
  query: RecentQuery
  result: Result
  // A per-user query usually has just one listener.
  listeners?: Watch | Set<Watch>
}

interface Watch {
  entry: Entry
  id: number
  socket: Socket
  close(): void
}

function deliver({ socket, close, id, entry }: Watch) {
  try { socket.send(JSON.stringify({ id, ...entry.result })) } catch { close() }
}

function decode(notice: Notice) {
  if (!notice.event) return
  try {
    const event = CommitEvent.deserialize(Buffer.from(notice.event, 'base64'))
    if (event.version === notice.version) return event
  } catch { /* Treat an unreadable event as a reset. */ }
}

export function gateway(host: Hypervisor, get: ObjectStore['get']) {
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
    const result = { data: page.data, version: page.version }
    index.insert(key, set)
    const existing = pages.get(key)
    if (existing) {
      existing.result = result
      return existing
    }
    const entry: Entry = { query, result, listeners: undefined }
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
      for (const [key, page] of pages) if (page.result.version < notice.version - 1) affected.add(key)
    }
    for (const key of affected) {
      const entry = pages.get(key)
      if (!entry || entry.result.version >= notice.version) continue
      if (!entry.listeners) { evict(entry); continue }
      const page = await host.refresh(entry.query, notice.version)
      if (pages.get(key) !== entry) continue // last socket left during the refresh
      install(entry.query, page)
      if (entry.listeners instanceof Set) entry.listeners.forEach(deliver)
      else deliver(entry.listeners)
    }
    checked = notice.version
  }

  const sockets = new Set<Socket>()
  const unsubscribe = host.feed.subscribe(notice => {
    void queue.run(() => apply(notice)).catch(() => {
      // On refresh failure reconnect from a fresh snapshot.
      for (const entry of pages.values()) evict(entry)
      for (const socket of sockets) socket.close(1011, 'Refresh failed')
    })
  })

  return {
    get stats() { return { ...host.stats, hits } },
    async fetch(request: Request) {
      const path = new URL(request.url).pathname
      const call: unknown = await request.json().catch(() => null)
      if (request.method === 'POST' && request.headers.get('content-type') === 'application/json' && isCall(call)) {
        // Mutations bypass the read queue, which may be waiting for storage.
        if (path === paths.mutate && call.name === 'post') {
          const reply = await host.mutate(call)
          return Response.json(reply, { status: 'error' in reply ? 400 : 200 })
        }
        if (path === paths.query && call.name === 'recent') {
          const query = recentQuery(call.args)
          if (query) {
            const result = await queue.run(async () => {
              const entry = await read(query)
              if ('error' in entry) return entry
              if (!entry.listeners) {
                idle.add(entry)
                if (idle.size > 128) evict(idle.values().next().value!)
              }
              return entry.result
            })
            return Response.json(result, { status: 'error' in result ? 400 : 200 })
          }
        }
      }
      return Response.json(failure, { status: 400 })
    },
    openSocket(_request: Request, socket: Socket) {
      const active = new Map<number, Watch>()
      sockets.add(socket)
      function stop(id: number) {
        const watch = active.get(id)
        if (!watch) return
        active.delete(id)
        const { entry } = watch
        if (entry.listeners instanceof Set) {
          entry.listeners.delete(watch)
          if (entry.listeners.size === 1) entry.listeners = entry.listeners.values().next().value
        } else {
          entry.listeners = undefined
          evict(entry)
        }
      }
      function close() {
        sockets.delete(socket)
        for (const id of active.keys()) stop(id)
      }
      return {
        message(text: string) {
          void queue.run(async () => {
            if (!sockets.has(socket)) return
            const cmd: unknown = JSON.parse(text)
            if (!isCommand(cmd)) return socket.close(1008, 'Invalid command')
            const { id } = cmd
            stop(id)
            if (cmd.type === 'unsubscribe') return
            const query = cmd.name === 'recent' && recentQuery(cmd.args)
            const entry = query ? await read(query) : failure
            if ('error' in entry) {
              if (sockets.has(socket)) socket.send(JSON.stringify({ id, ...entry }))
              return
            }
            if (!sockets.has(socket)) {
              if (!entry.listeners) evict(entry)
              return
            }
            idle.delete(entry)
            const watch = { entry, id, socket, close }
            if (entry.listeners instanceof Set) entry.listeners.add(watch)
            else if (entry.listeners) entry.listeners = new Set([entry.listeners, watch])
            else entry.listeners = watch
            active.set(id, watch)
            socket.send(JSON.stringify({ id, ...entry.result }))
          }).catch(() => socket.close(1011, 'Subscription failed'))
        },
        close,
      }
    },
    async drain() {
      await host.drain()
      await queue.drain()
      await host.drain()
    },
    close() {
      unsubscribe()
      sockets.clear()
      for (const entry of pages.values()) evict(entry)
    },
  }
}
