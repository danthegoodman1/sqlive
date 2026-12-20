import { isCall, isCommand, isRecord, paths } from '@danthegoodman/sqlive-protocol'
import type { Socket } from '@danthegoodman/sqlive-server'
import { serial } from '../cache/fanout.js'
import type { Envelope, Page } from './channel.js'
import type { launcher } from './launch.js'
import type { Job } from './worker.js'

function envelope(value: unknown): value is Envelope {
  return isRecord(value) && typeof value.id === 'string' && typeof value.box === 'string'
}

function reply(page: Page) { return { version: page.version, data: page } }
const failure = { error: { code: 'failed', message: 'Request failed' } }

// One ordered relay per database generation. Losing the relay loses its cache.
// It knows neither SQL nor the rooms, messages, keys, read sets or changes.
export function gateway(wake: ReturnType<typeof launcher>) {
  const queue = serial()
  const cache = new Map<string, Page>()
  const listeners = new Map<string, Set<(page: Page) => void>>()
  const sockets = new Set<Socket>()
  const stats = { wakes: 0, evaluations: 0, hits: 0 }

  function invalidate(ids: string[]) {
    for (const id of ids) cache.delete(id)
    return ids.filter(id => listeners.has(id))
  }

  async function run(job: Job, ack: (page: Page) => void = () => {}) {
    stats.wakes++
    try {
      const pages = await wake(job, ack, invalidate)
      stats.evaluations += pages.length
      for (const page of pages) {
        cache.set(page.id, page)
        listeners.get(page.id)?.forEach(send => send(page))
      }
    } catch (error) {
      // The worker could have committed before it disappeared. Forget all
      // cached pages and let clients reconnect to fresh evaluations.
      if (job.kind === 'write') {
        cache.clear()
        for (const socket of sockets) socket.close(1011, 'Resubscribe')
      }
      throw error
    }
  }

  async function read(request: Envelope) {
    const cached = cache.get(request.id)
    if (cached) { stats.hits++; return cached }
    await run({ kind: 'read', request })
    const page = cache.get(request.id)
    if (!page) throw new Error('Missing page')
    return page
  }

  function write(request: Envelope) {
    // Return the receipt early. The queue still holds subsequent reads
    // until invalidation and publication finish in this same wake.
    return new Promise<Page>((resolve, reject) => {
      void queue.run(() => run({ kind: 'write', request }, resolve)).catch(reject)
    })
  }

  return {
    stats,
    drain: queue.drain,
    async fetch(request: Request) {
      const path = new URL(request.url).pathname
      try {
        const call: unknown = await request.json()
        if (request.method === 'POST' && isCall(call) && envelope(call.args)) {
          const args = call.args
          if (path === paths.query && call.name === 'read') return Response.json(reply(await queue.run(() => read(args))))
          if (path === paths.mutate && call.name === 'write') return Response.json(reply(await write(args)))
        }
      } catch { /* Never forward private worker errors. */ }
      return Response.json(failure, { status: 400 })
    },
    openSocket(_request: Request, socket: Socket) {
      sockets.add(socket)
      const active = new Map<number, () => void>()
      function close() {
        sockets.delete(socket)
        for (const stop of active.values()) stop()
        active.clear()
      }
      return {
        close,
        message(text: string) {
          void queue.run(async () => {
            if (!sockets.has(socket)) return
            const cmd: unknown = JSON.parse(text)
            if (!isCommand(cmd)) return socket.close(1008, 'Invalid command')
            const { id } = cmd
            active.get(id)?.()
            active.delete(id)
            if (cmd.type === 'unsubscribe') return
            if (cmd.name !== 'read' || !envelope(cmd.args)) return socket.close(1008, 'Invalid query')
            const key = cmd.args.id
            const page = await read(cmd.args)
            if (!sockets.has(socket)) return
            const group = listeners.get(key) ?? new Set<(page: Page) => void>()
            function send(value: Page) {
              try { socket.send(JSON.stringify({ id, ...reply(value) })) } catch { close() }
            }
            group.add(send)
            listeners.set(key, group)
            active.set(id, () => {
              group.delete(send)
              if (!group.size) listeners.delete(key)
            })
            send(page)
          }).catch(() => socket.close(1011, 'Subscription failed'))
        },
      }
    },
    close() {
      for (const socket of sockets) socket.close(1001, 'Closing')
      sockets.clear()
      listeners.clear()
      cache.clear()
    },
  }
}
