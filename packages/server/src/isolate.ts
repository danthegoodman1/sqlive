import { types } from 'node:util'

// A subscription runs its handler again after each commit. These copies keep what
// one run changes in place from reaching a later run or another caller.

/** Whether a value is a plain object, whatever realm made it. */
function isPlain(prototype: object | null) {
  return !prototype || !Object.getPrototypeOf(prototype)
}

let graphs = 0
/** The number of the graph that made each copy. A later graph has a higher one. */
const madeBy = new WeakMap<object, number>()

/**
 * Copies values into one graph, so two that refer to the same object still do.
 * Copies plain objects, arrays, maps, sets and dates at any depth. Other values,
 * such as class instances, stay the same objects.
 */
function graph() {
  const id = ++graphs
  // Holds each object's copy, so repeated references and cycles keep their shape.
  const copies = new WeakMap<object, object>()
  // An explicit stack, since JSON can nest deeper than the call stack allows.
  const pending: (() => void)[] = []

  function visit(item: unknown): unknown {
    if (item === null || typeof item !== 'object') return item
    const known = copies.get(item)
    if (known) return known
    // A copy of a copy runs the first one's getters, which can return its parts.
    if (madeBy.get(item)! > id) return item
    let made: object
    const prototype = Object.getPrototypeOf(item)
    if (isPlain(prototype)) made = Object.create(prototype)
    // The prototype of a class that extends one of these is a level further down.
    else if (!isPlain(Object.getPrototypeOf(prototype))) return item
    else if (Array.isArray(item)) made = new Array(item.length)
    else if (types.isDate(item)) made = new Date(item)
    else if (types.isMap(item)) {
      const map = made = new Map()
      pending.push(() => { for (const [key, entry] of item) map.set(visit(key), visit(entry)) })
    } else if (types.isSet(item)) {
      const set = made = new Set()
      pending.push(() => { for (const entry of item) set.add(visit(entry)) })
    } else {
      return item
    }
    pair(item, made)
    pending.push(() => {
      for (const key of Reflect.ownKeys(item)) {
        if (key === 'length' && Array.isArray(item)) continue
        property(made, key, Object.getOwnPropertyDescriptor(item, key)!)
      }
    })
    return made
  }

  /** Records that `made` is the copy of `item`. A getter can return part of the copy it runs on. */
  function pair(item: object, made: object) {
    copies.set(item, made)
    copies.set(made, made)
    madeBy.set(made, id)
  }

  /** Gives `made` a copy of a property. A getter runs on `made`, and returns copies. */
  function property(made: object, key: PropertyKey, { value, get, set, enumerable }: PropertyDescriptor) {
    Object.defineProperty(made, key, get || set
      ? { get: get && function (this: unknown) { return whole(get.call(this)) }, set, enumerable, configurable: true }
      : { value: visit(value), writable: true, enumerable, configurable: true })
  }

  function fill() {
    for (let next = pending.pop(); next; next = pending.pop()) next()
  }
  function whole<T>(value: T): T {
    const made = visit(value) as T
    fill()
    return made
  }
  return { whole, property, fill, pair }
}

export function copy<T>(value: T): T {
  return graph().whole(value)
}

/**
 * A request like the one given, with its own headers, the properties its host set,
 * and the members that a class extending `Request` adds. Both read one body.
 *
 * The copy starts out aborted if the original is, and otherwise follows `signal`
 * when given one. Following the original's own would leave a listener on it.
 */
export function copyRequest(request: Request, signal?: AbortSignal): Request {
  const { url, method, headers, body, bodyUsed, mode, referrer, referrerPolicy, credentials, cache, redirect, integrity } = request
  const used = body && (bodyUsed || body.locked)
  const made = new Request(url, {
    method, headers, referrer, referrerPolicy, credentials, cache, redirect, integrity,
    // Fetch refuses to construct a request that navigates, or one in no-cors mode with a stream.
    mode: mode === 'navigate' || (body && mode === 'no-cors') ? undefined : mode,
    signal: request.signal.aborted ? request.signal : signal,
    keepalive: request.keepalive && !body,
    body: used ? new ReadableStream() : body,
    duplex: 'half',
  } as RequestInit)
  // Reading a used body fails, on the copy too.
  if (used) void made.body!.cancel()
  const { property, fill, pair } = graph()
  pair(request, made)
  pair(request.headers, made.headers)
  pair(request.signal, made.signal)
  for (const key of Reflect.ownKeys(request)) {
    if (key === 'url' || key === 'method' || key === 'headers' || Object.hasOwn(made, key)) continue
    property(made, key, Object.getOwnPropertyDescriptor(request, key)!)
  }
  for (let from = Object.getPrototypeOf(request); from && from !== Request.prototype; from = Object.getPrototypeOf(from)) {
    for (const key of Reflect.ownKeys(from)) {
      if (key in Request.prototype || Object.hasOwn(made, key)) continue
      const { value, get, enumerable } = Object.getOwnPropertyDescriptor(from, key)!
      // These may need private fields, which only the original has.
      property(made, key, typeof value === 'function' ? { value: value.bind(request), enumerable } : get ? {
        get: get.bind(request),
        set(value: unknown) { Object.defineProperty(this, key, { value, writable: true, enumerable, configurable: true }) },
        enumerable,
      } : { value, enumerable })
    }
  }
  fill()
  return made
}
