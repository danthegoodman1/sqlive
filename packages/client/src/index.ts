import { encode, isReply, isUpdate, paths, type Api, type Command, type Failure } from '@danthegoodman/sqlive-protocol'

export type { Api, Operation } from '@danthegoodman/sqlive-protocol'

export interface ClientOptions {
  url: string | URL
  fetch?: typeof fetch
  webSocket?: (url: string) => WebSocket
}

export class ClientError extends Error {
  readonly code: string
  constructor({ error }: Failure) {
    super(error.message)
    this.code = error.code
  }
}

type Name<T> = keyof T & string

export interface Client<A extends Api> {
  query<N extends Name<A['queries']>>(name: N, args: A['queries'][N]['args'],
    signal?: AbortSignal): Promise<A['queries'][N]['result']>
  mutate<N extends Name<A['mutations']>>(name: N, args: A['mutations'][N]['args'],
    signal?: AbortSignal): Promise<A['mutations'][N]['result']>
  /** One initial snapshot and subsequent changes. Call the returned function to unsubscribe. */
  subscribe<N extends Name<A['queries']>>(name: N, args: A['queries'][N]['args'],
    next: (data: A['queries'][N]['result'], version: number) => void,
    error: (error: ClientError) => void): () => void
  close(): void
}

interface Listener {
  command: string
  next(data: unknown, version: number): void
  error(error: ClientError): void
}

/** One socket per client, opened lazily and released with its last subscription. */
export function createClient<A extends Api>(options: ClientOptions): Client<A> {
  const base = new URL(options.url)
  if (base.protocol !== 'http:' && base.protocol !== 'https:') throw new TypeError('Expected an HTTP(S) URL')
  const url = new URL(paths.subscribe, base)
  url.protocol = base.protocol === 'https:' ? 'wss:' : 'ws:'
  const listeners = new Map<number, Listener>()
  let socket: WebSocket | undefined
  let timer: ReturnType<typeof setTimeout> | undefined
  let delay = 250
  let nextId = 0
  let closed = false

  async function call<T>(path: string, name: string, args: unknown, signal?: AbortSignal): Promise<T> {
    if (closed) throw new Error('Client closed')
    const response = await (options.fetch ?? globalThis.fetch)(new URL(path, base), {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: encode({ name, args }), signal,
    })
    const reply: unknown = await response.json()
    if (!isReply(reply)) throw new Error('Invalid SqLive response')
    if ('error' in reply) throw new ClientError(reply)
    if (!response.ok) throw new Error('SqLive HTTP error ' + response.status)
    return reply.data as T
  }

  function disconnect() {
    clearTimeout(timer)
    timer = undefined
    const current = socket
    socket = undefined
    current?.close()
  }

  function retry() {
    timer = setTimeout(() => {
      timer = undefined
      // A `webSocket` option can throw, for example while its token refreshes.
      try { connect() } catch { retry() }
    }, delay)
    delay = Math.min(10000, delay * 2)
  }

  function connect() {
    if (closed || socket || timer || !listeners.size) return
    const ws = options.webSocket ? options.webSocket(url.href) : new WebSocket(url.href)
    socket = ws
    ws.onopen = () => {
      if (socket !== ws) return
      for (const entry of listeners.values()) ws.send(entry.command)
    }
    ws.onmessage = event => {
      if (socket !== ws) return
      let reply: unknown
      try { reply = JSON.parse(event.data) } catch { /* malformed reply below */ }
      if (!isUpdate(reply)) {
        ws.close(4000, 'Invalid response')
        return
      }
      delay = 250
      const entry = listeners.get(reply.id)
      if (!entry) return
      if ('error' in reply) {
        listeners.delete(reply.id)
        if (!listeners.size) disconnect()
        entry.error(new ClientError(reply))
      } else {
        entry.next(reply.data, reply.version)
      }
    }
    ws.onclose = () => {
      if (socket !== ws) return
      socket = undefined
      if (listeners.size) retry()
    }
  }

  return {
    query: (name, args, signal) => call(paths.query, name, args, signal),
    mutate: (name, args, signal) => call(paths.mutate, name, args, signal),
    subscribe(name, args, next, error) {
      if (closed) throw new Error('Client closed')
      const id = ++nextId
      // Save the encoded arguments so reconnects can't observe later caller mutations.
      const command = encode({ type: 'subscribe', id, name, args } satisfies Command)
      listeners.set(id, { command, next, error })
      try {
        if (socket?.readyState === 1) socket.send(command)
        else connect()
      } catch (cause) {
        listeners.delete(id)
        throw cause
      }
      return () => {
        if (!listeners.delete(id)) return
        if (!listeners.size) disconnect()
        else if (socket?.readyState === 1) socket.send(encode({ type: 'unsubscribe', id } satisfies Command))
      }
    },
    close() {
      closed = true
      listeners.clear()
      disconnect()
    },
  }
}
