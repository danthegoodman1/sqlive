import { execFile } from 'node:child_process'
import { existsSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'
import { isCall, isCommand, paths, type Call, type Result } from '@danthegoodman/sqlive-protocol'
import type { Socket } from '@danthegoodman/sqlive-server'
import type { ObjectStore } from './store.js'
import type { Cache, WorkerReply } from './worker.js'

const run = promisify(execFile)
const worker = fileURLToPath(new URL('worker.js', import.meta.url))
const failure = { error: { code: 'invalid_args', message: 'Invalid chat request' } }

// Only public rows and their version cross the gateway.
function snapshot(cache: Cache, key: string) {
  return { data: cache.pages[key]!.data, version: cache.version }
}

export async function gateway(database: string, store: ObjectStore) {
  // This gateway is the only writer. Restore once, then keep the last saved snapshot.
  const stored = await store.get()
  if (stored !== undefined && !existsSync(database)) throw new Error('Use a fresh object for this temporary database')
  let cache: Cache = stored === undefined ? { version: 0, pages: {} } : JSON.parse(stored)
  const listeners = new Set<(key: string, result: Result) => void>()
  const stats = { wakes: 0, hits: 0, evaluations: 0 }

  // One writer orders cache fills, subscription snapshots and commits.
  let tail = Promise.resolve()
  function ordered<T>(work: () => Promise<T>) {
    const next = tail.then(work)
    tail = next.then(() => {}, () => {})
    return next
  }

  // A failed PUT may have left a committed write ahead of the stored version.
  let needsRefresh = false
  async function access(call: Call) {
    const key = JSON.stringify(call.args)
    if (call.name === 'recent' && !needsRefresh && cache.pages[key]) {
      stats.hits++
      return snapshot(cache, key)
    }

    stats.wakes++
    needsRefresh = true
    const task = run(process.execPath, [worker, database])
    task.child.stdin!.end(JSON.stringify({ cache, call }))
    // execFile resolves after the database process exits.
    const { stdout } = await task
    const result: WorkerReply = JSON.parse(stdout)
    await store.put(JSON.stringify(result.cache))
    cache = result.cache
    needsRefresh = false
    stats.evaluations += result.updated.length
    for (const id of result.updated) {
      const page = snapshot(cache, id)
      for (const send of listeners) send(id, page)
    }
    return result.reply ?? snapshot(cache, key)
  }

  return {
    stats,
    async fetch(request: Request) {
      const path = new URL(request.url).pathname
      const call: unknown = await request.json().catch(() => null)
      if (request.method !== 'POST' || request.headers.get('content-type') !== 'application/json' || !isCall(call) ||
          !(path === paths.query && call.name === 'recent' || path === paths.mutate && call.name === 'post')) {
        return Response.json(failure, { status: 400 })
      }
      const reply = await ordered(() => access(call))
      return Response.json(reply, { status: 'error' in reply ? 400 : 200 })
    },
    openSocket(_request: Request, socket: Socket) {
      const active = new Map<number, string>()
      function send(key: string, result: Result) {
        for (const [id, current] of active) {
          if (key !== current) continue
          try { socket.send(JSON.stringify({ id, ...result })) }
          catch { listeners.delete(send); return }
        }
      }
      listeners.add(send)
      return {
        message(text: string) {
          void ordered(async () => {
            if (!listeners.has(send)) return
            const cmd: unknown = JSON.parse(text)
            if (!isCommand(cmd)) return socket.close(1008, 'Invalid command')
            active.delete(cmd.id)
            if (cmd.type === 'unsubscribe') return
            const result = cmd.name === 'recent' ? await access(cmd) : failure
            if (!('error' in result)) active.set(cmd.id, JSON.stringify(cmd.args))
            socket.send(JSON.stringify({ id: cmd.id, ...result }))
          }).catch(() => socket.close(1011, 'Subscription failed'))
        },
        close() { listeners.delete(send) },
      }
    },
    close() { listeners.clear() },
  }
}
