import { isRecord } from '@danthegoodman/sqlive-protocol'
import { publish, serial, transport, type Topic } from '../transport.js'
import type { Envelope, Page } from './channel.js'
import type { launcher } from './launch.js'

function envelope(value: unknown): value is Envelope {
  return isRecord(value) && typeof value.id === 'string' && typeof value.box === 'string'
}

interface Entry extends Topic<Entry> {
  request: Envelope
}

// One ordered relay per tenant. Nothing here depends on the chat schema.
export function gateway(worker: ReturnType<typeof launcher>) {
  const queue = serial()
  const cache = new Map<string, Entry>()
  const idle = new Set<string>()
  const evicted = new Set<string>()
  let evaluations = 0
  let hits = 0

  function retire(id: string) {
    idle.add(id)
    if (idle.size <= 128) return
    const oldest = idle.values().next().value!
    cache.delete(oldest)
    idle.delete(oldest)
    evicted.add(oldest) // Piggyback cleanup on the next wake.
  }

  function invalidate(ids: string[]) {
    const active = []
    for (const id of ids) {
      const entry = cache.get(id)
      if (entry?.listeners) active.push(entry.request)
      else { cache.delete(id); idle.delete(id) }
    }
    return active
  }

  function reset() {
    // The private index might have lost staged registrations.
    for (const id of cache.keys()) evicted.add(id)
    cache.clear()
    idle.clear()
    io.disconnect(1011)
  }
  worker.onLoss(reset)

  async function run(kind: 'read' | 'write', request: Envelope, ack: (page: Page) => void = () => {}) {
    const forget = [...evicted]
    const pages = await worker.run({ kind, request, forget }, ack, invalidate).catch(error => {
      reset()
      throw error
    })
    for (const id of forget) evicted.delete(id)
    if (!pages) {
      if (kind === 'write') throw new Error('Invalid write')
      return
    }
    evaluations += pages.length
    for (const page of pages) {
      const body = JSON.stringify({ version: page.version, data: page })
      const entry = cache.get(page.id)
      if (entry) {
        entry.body = body
        publish(entry)
      } else {
        if (kind !== 'read') continue // Last listener left during refresh.
        cache.set(page.id, { request, body })
      }
    }
  }

  const io = transport<Entry>(queue, {
    async read({ name, args }) {
      if (name !== 'read' || !envelope(args)) return
      if (cache.has(args.id)) hits++
      else await run('read', args)
      return cache.get(args.id)
    },
    // Reply at commit. The queue holds later reads until publication finishes.
    async mutate({ name, args }) {
      if (name !== 'write' || !envelope(args)) return
      const page = await new Promise<Page>((resolve, reject) => {
        void queue.run(() => run('write', args, resolve)).catch(reject)
      })
      return { version: page.version, data: page }
    },
    listen(entry) { idle.delete(entry.request.id) },
    idle(entry) {
      const { id } = entry.request
      if (cache.get(id) === entry) retire(id)
    },
  })

  return {
    get stats() { return { wakes: worker.starts, evaluations, hits } },
    drain: queue.drain,
    sleep: () => queue.run(worker.sleep),
    fetch: io.fetch,
    openSocket: io.openSocket,
    close() {
      io.disconnect()
      cache.clear()
      idle.clear()
      evicted.clear()
      void queue.run(worker.sleep)
    },
  }
}
