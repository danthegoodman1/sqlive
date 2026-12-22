import type { LiveDb, Params, ReadSet } from '@danthegoodman/sqlive'
import { encode, isCall, isCommand, paths, type Api, type Call, type Failure, type Result, type Update } from '@danthegoodman/sqlive-protocol'
import type { Contract, Mutations, Parser, Queries, QueryContext } from './operations.js'
import { copy, copyRequest } from './isolate.js'
import { Subscriptions, type Evaluation, type Run } from './subscriptions.js'

export * from './operations.js'
export type { Evaluation }

export interface Socket {
  send(text: string): void
  close(code: number, reason: string): void
}

export interface Application<A extends Api> {
  fetch(request: Request): Promise<Response>
  /** Attach a WebSocket after the host accepts the upgrade. */
  openSocket(request: Request, socket: Socket): { message(text: string): void, close(): void }
  /** Evaluate locally for a trusted cache. Public responses never include read sets. */
  evaluate<N extends keyof A['queries'] & string>(name: N, args: A['queries'][N]['args'],
    request: Request): Evaluation<A['queries'][N]['result']>
  /** Commit a named mutation locally with the same validation and rollback as fetch. */
  mutate<N extends keyof A['mutations'] & string>(name: N, args: A['mutations'][N]['args'],
    request: Request): Promise<Result<A['mutations'][N]['result']>>
  /** Disconnect listeners. The caller owns the database. */
  close(): void
}

/** Import this type in a browser with import type. */
export type ApiOf<T> = T extends Application<infer A> ? A : never

export interface Options<Q, M> {
  db: LiveDb
  queries: Q
  mutations: M
  /** Handles routes outside the reserved /_sqlive/ prefix. */
  fetch?: (request: Request) => Response | Promise<Response>
  onError?: (error: unknown) => void
}

/** Only explicitly public errors are sent to clients. */
export class PublicError extends Error {
  readonly code: string
  readonly status: number

  constructor(code: string, message: string, status = 400) {
    super(message)
    this.code = code
    this.status = status
  }
}

function synchronous<T>(value: T): T {
  if (value && typeof (value as { then?: unknown }).then === 'function') {
    // JavaScript callers can bypass the static checks. Consume any rejection
    // before reporting the invalid definition through the host's error hook.
    Promise.resolve(value).catch(() => {})
    throw new TypeError('Argument parsers and query handlers must be synchronous')
  }
  return value
}

function parse<T>(parser: Parser<T>, input: unknown): T {
  let args: T
  try {
    args = typeof parser === 'function' ? parser(input) : parser.parse(input)
  } catch {
    throw new PublicError('invalid_args', 'Invalid arguments')
  }
  // A parser can return an object it keeps, such as a default.
  return copy(synchronous(args))
}

function lookup<T>(registry: Record<string, T>, name: string): T {
  if (!Object.hasOwn(registry, name)) throw new PublicError('not_found', 'Unknown operation', 404)
  return registry[name]!
}

/**
 * Text that only the same operation and arguments share, or undefined when
 * they hold a number JSON text would change: -0, or one parsed as infinite.
 */
function sharingKey(name: string, args: unknown): string | undefined {
  let exact = true
  const key = JSON.stringify([name, args], (_, value: unknown) => {
    if (typeof value === 'number' && (Object.is(value, -0) || !Number.isFinite(value))) exact = false
    return value
  })
  return exact ? key : undefined
}

/**
 * The longest subscribe message, in characters, whose runs are shared. V8 hashes
 * strings over about 16,000 characters by length alone, so long keys would collide.
 */
const maxShared = 1024

/** The longest subscribe message, in characters. Each run parses it again. */
const maxSubscribe = 64 * 1024

/** A query whose read set every commit affects. It reads the table that holds the version. */
const everyCommit = 'SELECT 1 FROM main._sqlive_meta'

const maxBytes = 1024 * 1024

async function readCall(request: Request): Promise<Call> {
  if (request.method !== 'POST') throw new PublicError('method', 'Expected POST', 405)
  if (!/^application\/json(?:\s*;|$)/i.test(request.headers.get('content-type') ?? '')) {
    throw new PublicError('content_type', 'Expected application/json', 415)
  }
  const reader = request.body?.getReader()
  if (reader) {
    const decoder = new TextDecoder()
    let bytes = 0
    let text = ''
    for (;;) {
      const { value, done } = await reader.read()
      if (done) break
      bytes += value.byteLength
      if (bytes > maxBytes) {
        await reader.cancel()
        throw new PublicError('too_large', 'Request exceeds 1 MiB', 413)
      }
      text += decoder.decode(value, { stream: true })
    }
    try {
      const body: unknown = JSON.parse(text + decoder.decode())
      if (isCall(body)) return body
    } catch { /* invalid JSON */ }
  }
  throw new PublicError('invalid_request', 'Expected a name and arguments')
}

export function defineApp<Q extends Queries, M extends Mutations>(
  options: Options<Q, M>,
): Application<Contract<Q, M>> {
  const { db } = options
  const subscriptions = new Subscriptions(db)
  const sockets = new Set<() => void>()
  let closed = false

  function failure(error: unknown): Failure {
    if (error instanceof PublicError) return { error: { code: error.code, message: error.message } }
    try { options.onError?.(error) } catch { /* isolate failures in the host's logger */ }
    return { error: { code: 'internal', message: 'Operation failed' } }
  }

  function run(name: string, input: unknown, request: Request): Run {
    if (closed) throw new PublicError('closed', 'Unavailable', 503)
    const operation = lookup(options.queries, name)
    const args = parse(operation.args, input)
    const snapshot = db.snapshot()
    const readSets: ReadSet[] = []
    let personal = false
    let failed = false
    let own: Request | undefined
    const context: QueryContext = {
      db: {
        query<R>(sql: string, params?: Params): R[] {
          try {
            const result = snapshot.query<R>(sql, params)
            readSets.push(result.readSet)
            return result.rows
          } catch (error) {
            failed = true
            throw error
          }
        },
      },
      get request() {
        personal = true
        return own ??= copyRequest(request)
      },
      // Replaces it on the object assigned to, which may only inherit from this one.
      set request(value) {
        Object.defineProperty(this, 'request', { value, writable: true, enumerable: true, configurable: true })
      },
    }
    try {
      const data = synchronous(operation.handler(context, args))
      // The handler caught the error, and any commit might make the query succeed.
      if (failed) readSets.push(snapshot.query(everyCommit).readSet)
      return { data, version: snapshot.version, readSets, personal: () => personal }
    } finally {
      snapshot.close()
    }
  }

  function evaluate(name: string, input: unknown, request: Request): Evaluation {
    const { data, version, readSets } = run(name, copy(input), request)
    return { data, version, readSets }
  }

  async function commit(name: string, args: unknown, request: Request) {
    if (closed) throw new PublicError('closed', 'Unavailable', 503)
    const operation = lookup(options.mutations, name)
    const input = parse(operation.args, args)
    const controller = new AbortController()
    const abort = () => controller.abort(request.signal.reason)
    request.signal.addEventListener('abort', abort)
    try {
      const own = copyRequest(request, controller.signal)
      // Serialization is part of the transaction. A bad result must roll back.
      return await db.write(async tx => encode(await operation.handler({ tx, request: own }, input)))
    } finally {
      // A host can use one request for many calls.
      request.signal.removeEventListener('abort', abort)
    }
  }

  async function fetch(request: Request): Promise<Response> {
    const { pathname } = new URL(request.url)
    if (!pathname.startsWith('/_sqlive/')) return options.fetch?.(request) ?? new Response(null, { status: 404 })
    const headers = { 'content-type': 'application/json', 'cache-control': 'no-store' }
    try {
      if (pathname !== paths.query && pathname !== paths.mutate) throw new PublicError('not_found', 'Unknown route', 404)
      const { name, args } = await readCall(request)
      if (pathname === paths.query) {
        const { data, version } = run(name, args, request)
        return new Response(encode({ data, version }), { headers })
      }
      const { value, version } = await commit(name, args, request)
      return new Response(`{"data":${value},"version":${version}}`, { headers })
    } catch (error) {
      return new Response(encode(failure(error)), { status: error instanceof PublicError ? error.status : 500, headers })
    }
  }

  function openSocket(request: Request, socket: Socket) {
    const active = new Map<number, () => void>()
    function close() {
      sockets.delete(shutdown)
      for (const stop of active.values()) stop()
      active.clear()
    }
    function shutdown() {
      close()
      socket.close(1001, 'Server closing')
    }
    if (closed) shutdown()
    else sockets.add(shutdown)

    // Encodes inside the guard, so a malformed PublicError costs one socket.
    function send(text: () => string) {
      try { socket.send(text()) } catch { shutdown() }
    }
    function fail(id: number, error: Failure) {
      const update: Update = { id, ...error }
      send(() => encode(update))
    }
    function message(text: string) {
      if (!sockets.has(shutdown)) return
      let command: unknown
      try { command = JSON.parse(text) } catch { /* protocol violation below */ }
      if (!isCommand(command)) {
        close()
        socket.close(1008, 'Invalid command')
        return
      }
      const { id } = command
      active.get(id)?.()
      active.delete(id)
      if (command.type === 'unsubscribe') return
      if (text.length > maxSubscribe) {
        fail(id, { error: { code: 'too_large', message: 'Subscription exceeds 65,536 characters' } })
        return
      }
      if (active.size >= 256) {
        fail(id, { error: { code: 'limit', message: 'Too many subscriptions' } })
        return
      }
      const { name } = command
      const key = text.length <= maxShared ? sharingKey(name, command.args) : undefined
      // The first callback runs synchronously and may fail or close the socket.
      active.set(id, () => {})
      const stop = subscriptions.subscribe({
        key,
        // Each run gets its own copy of the arguments, so nothing a parser or
        // handler changes on them reaches a later run.
        run: () => run(name, (JSON.parse(text) as Call).args, request),
        // Every viewer of a result shares its JSON.
        send: (version, serialized) => send(() => `{"id":${id},"version":${version},"data":${serialized}}`),
        fail: error => { active.delete(id); fail(id, failure(error)) },
      })
      if (active.has(id)) active.set(id, stop)
      else stop()
    }
    return { message, close }
  }

  return {
    fetch, openSocket,
    evaluate: evaluate as Application<Contract<Q, M>>['evaluate'],
    async mutate(name, args, request) {
      const { value, version } = await commit(name, copy(args), request)
      return { data: JSON.parse(value), version }
    },
    close() {
      closed = true
      for (const shutdown of sockets) shutdown()
    },
  }
}
