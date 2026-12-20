// Shared by the two gateway demos. Each instance orders reads and socket
// changes for one database. The gateway chooses how to schedule writes.
import { isCall, isCommand, paths, type Call, type Failure, type Result } from '@danthegoodman/sqlive-protocol'
import type { Socket } from '@danthegoodman/sqlive-server'

export function serial() {
  let tail = Promise.resolve()
  return {
    run<T>(work: () => Promise<T>) {
      const result = tail.then(work)
      tail = result.then(() => {}, () => {})
      return result
    },
    drain: () => tail,
  }
}

export interface Topic<T> {
  body: string
  // A per-user query usually has just one listener.
  listeners?: Watch<T> | Set<Watch<T>>
}

interface Watch<T> {
  entry: T
  id: number
  socket: Socket
  close(): void
}

function deliver<T extends Topic<T>>({ id, entry, socket, close }: Watch<T>) {
  // Serialize each result once. Only the validated numeric socket id varies.
  try { socket.send('{"id":' + id + ',' + entry.body.slice(1)) } catch { close() }
}

export function publish<T extends Topic<T>>(entry: T) {
  if (entry.listeners instanceof Set) entry.listeners.forEach(deliver)
  else if (entry.listeners) deliver(entry.listeners)
}

const failure = { error: { code: 'invalid_args', message: 'Invalid chat request' } }
const headers = { 'content-type': 'application/json', 'cache-control': 'no-store' }

export function transport<T extends Topic<T>>(queue: ReturnType<typeof serial>, handlers: {
  read(call: Call): Promise<T | Failure | undefined>
  mutate(call: Call): Promise<Result | Failure | undefined>
  listen(entry: T): void
  idle(entry: T, lastListener: boolean): void
}) {
  const sockets = new Set<Socket>()
  function disconnect(code = 1001) {
    for (const socket of sockets) socket.close(code, 'Resubscribe')
    sockets.clear()
  }

  async function fetch(request: Request) {
    const path = new URL(request.url).pathname
    try {
      const call: unknown = await request.json()
      if (request.method === 'POST' && request.headers.get('content-type') === 'application/json' && isCall(call)) {
        if (path === paths.mutate) {
          const reply = await handlers.mutate(call) ?? failure
          return Response.json(reply, { status: 'error' in reply ? 400 : 200, headers })
        }
        if (path === paths.query) {
          return await queue.run(async () => {
            const entry = await handlers.read(call) ?? failure
            if ('error' in entry) return Response.json(entry, { status: 400, headers })
            if (!entry.listeners) handlers.idle(entry, false)
            return new Response(entry.body, { headers })
          })
        }
      }
    } catch { /* Only public errors should reach clients. */ }
    return Response.json(failure, { status: 400, headers })
  }

  function openSocket(_request: Request, socket: Socket) {
    const active = new Map<number, Watch<T>>()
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
        handlers.idle(entry, true)
      }
    }
    function close() {
      sockets.delete(socket)
      for (const id of active.keys()) stop(id)
    }
    function message(text: string) {
      void queue.run(async () => {
        if (!sockets.has(socket)) return
        const cmd: unknown = JSON.parse(text)
        if (!isCommand(cmd)) return socket.close(1008, 'Invalid command')
        const { id } = cmd
        stop(id)
        if (cmd.type === 'unsubscribe') return
        if (active.size >= 256) return socket.close(1008, 'Too many subscriptions')
        const entry = await handlers.read(cmd) ?? failure
        if ('error' in entry) {
          if (sockets.has(socket)) socket.send(JSON.stringify({ id, ...entry }))
          return
        }
        if (!sockets.has(socket)) {
          if (!entry.listeners) handlers.idle(entry, true)
          return
        }
        handlers.listen(entry)
        const watch = { entry, id, socket, close }
        if (entry.listeners instanceof Set) entry.listeners.add(watch)
        else if (entry.listeners) entry.listeners = new Set([entry.listeners, watch])
        else entry.listeners = watch
        active.set(id, watch)
        deliver(watch)
      }).catch(() => socket.close(1011, 'Subscription failed'))
    }
    return { message, close }
  }
  return { fetch, openSocket, disconnect }
}
