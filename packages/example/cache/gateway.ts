import { CommitEvent, ReadSet, ReadSetIndex } from '@danthegoodman/sqlive'
import { isCall, isCommand, paths, type Failure, type Result } from '@danthegoodman/sqlive-protocol'
import type { Socket } from '@danthegoodman/sqlive-server'
import { recentArgs } from '../app.js'
import { serial, type Notice } from './fanout.js'
import type { Hypervisor } from './hypervisor.js'
import type { ObjectStore, Snapshot } from './store.js'
import type { Page } from './worker.js'

const failure = { error: { code: 'invalid_args', message: 'Invalid chat request' } }
function keyOf(args: unknown) {
  const parsed = recentArgs.safeParse(args)
  if (parsed.success) return JSON.stringify(parsed.data)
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
  const pages = new Map<string, Result>()
  const index = new ReadSetIndex<string>()
  const listeners = new Map<string, Set<(result: Result) => void>>()
  let hits = 0
  let checked = host.feed.version

  function install(key: string, page: Page, set = ReadSet.deserialize(Buffer.from(page.readSet, 'base64'))) {
    const result = { data: page.data, version: page.version }
    index.insert(key, set)
    pages.set(key, result)
    return result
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

  async function read(key: string): Promise<Result | Failure> {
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
        return install(key, saved, set)
      }
    }
    return install(key, await host.refresh(key, host.feed.version))
  }

  async function apply(notice: Notice) {
    if (notice.version <= checked) return
    const event = decode(notice)
    const affected = new Set(event ? index.affected(event) : pages.keys())
    if (notice.version > checked + 1) {
      for (const [key, page] of pages) if (page.version < notice.version - 1) affected.add(key)
    }
    for (const key of affected) {
      if (pages.get(key)!.version >= notice.version) continue
      pages.delete(key)
      index.delete(key)
      const watching = listeners.get(key)
      if (!watching?.size) continue // inactive queries refresh on the next read
      const result = install(key, await host.refresh(key, notice.version))
      for (const send of watching) send(result)
    }
    checked = notice.version
  }

  const sockets = new Set<Socket>()
  const unsubscribe = host.feed.subscribe(notice => {
    void queue.run(() => apply(notice)).catch(() => {
      // On refresh failure reconnect from a fresh snapshot.
      for (const key of pages.keys()) index.delete(key)
      pages.clear()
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
          const key = keyOf(call.args)
          if (key) {
            const result = await queue.run(() => read(key))
            return Response.json(result, { status: 'error' in result ? 400 : 200 })
          }
        }
      }
      return Response.json(failure, { status: 400 })
    },
    openSocket(_request: Request, socket: Socket) {
      const active = new Map<number, () => void>()
      sockets.add(socket)
      function close() {
        sockets.delete(socket)
        for (const stop of active.values()) stop()
        active.clear()
      }
      return {
        message(text: string) {
          void queue.run(async () => {
            if (!sockets.has(socket)) return
            const cmd: unknown = JSON.parse(text)
            if (!isCommand(cmd)) return socket.close(1008, 'Invalid command')
            const { id } = cmd
            active.get(id)?.()
            active.delete(id)
            if (cmd.type === 'unsubscribe') return
            const key = cmd.name === 'recent' && keyOf(cmd.args)
            const result = key ? await read(key) : failure
            if (!sockets.has(socket)) return
            if (key && !('error' in result)) {
              const watching = listeners.get(key) ?? new Set()
              const send = (page: Result) => {
                try { socket.send(JSON.stringify({ id, ...page })) } catch { close() }
              }
              watching.add(send)
              listeners.set(key, watching)
              active.set(id, () => {
                watching.delete(send)
                if (!watching.size) listeners.delete(key)
              })
            }
            socket.send(JSON.stringify({ id, ...result }))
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
    close() { unsubscribe(); listeners.clear(); sockets.clear() },
  }
}
