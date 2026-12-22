import { types } from 'node:util'

// A subscription runs its handler again after each commit. These keep what one run
// changes in place from reaching a later run or another caller.

/** Whether a value is a plain object, whatever realm made it. */
function isPlain(prototype: object | null) {
  return !prototype || !Object.getPrototypeOf(prototype)
}

type Test = (item: object) => boolean
const none: Test = () => false
/** What a copied getter returns when a later copy runs it. `theirs` picks out the parts of later copies. */
const readers = new WeakMap<Function, (self: unknown, theirs: Test) => unknown>()

/**
 * Copies values into one graph, so two that refer to the same object still do.
 * Copies plain objects, arrays, maps, sets and dates at any depth. Other values,
 * such as class instances, stay the same objects.
 */
function graph() {
  // Holds each object's copy, so repeated references and cycles keep their shape.
  const copies = new WeakMap<object, object>()
  // An explicit stack, since JSON can nest deeper than the call stack allows.
  const pending: (() => void)[] = []

  function visit(item: unknown, theirs: Test): unknown {
    if (item === null || typeof item !== 'object' || theirs(item)) return item
    const known = copies.get(item)
    if (known) return known
    let made: object
    const prototype = Object.getPrototypeOf(item)
    if (isPlain(prototype)) made = Object.create(prototype)
    // The prototype of a class that extends one of these is a level further down.
    else if (!isPlain(Object.getPrototypeOf(prototype))) return item
    else if (Array.isArray(item)) made = new Array(item.length)
    else if (types.isDate(item)) made = new Date(item)
    else if (types.isMap(item)) {
      const map = made = new Map()
      pending.push(() => { for (const [key, entry] of item) map.set(visit(key, theirs), visit(entry, theirs)) })
    } else if (types.isSet(item)) {
      const set = made = new Set()
      pending.push(() => { for (const entry of item) set.add(visit(entry, theirs)) })
    } else {
      return item
    }
    copies.set(item, made)
    // A getter can return part of the copy it runs on.
    copies.set(made, made)
    pending.push(() => {
      for (const key of Reflect.ownKeys(item)) {
        if (key === 'length' && Array.isArray(item)) continue
        const { value, get, set, enumerable } = Object.getOwnPropertyDescriptor(item, key)!
        Object.defineProperty(made, key, get || set
          ? { get: get && getter(get), set, enumerable, configurable: true }
          : { value: visit(value, theirs), writable: true, enumerable, configurable: true })
      }
    })
    return made
  }

  /**
   * A getter for a copy, which returns copies. When `get` comes from an earlier copy,
   * that one copies what it returns first, except the parts of any later copy.
   */
  function getter(get: () => unknown) {
    const read = readers.get(get) ?? (self => get.call(self))
    const run = (self: unknown, theirs: Test) =>
      whole(read(self, item => copies.get(item) === item || theirs(item)), theirs)
    const own = function (this: unknown) { return run(this, none) }
    readers.set(own, run)
    return own
  }

  function whole<T>(value: T, theirs = none): T {
    const made = visit(value, theirs) as T
    for (let next = pending.pop(); next; next = pending.pop()) next()
    return made
  }
  return whole
}

/** A copy of plain data. A getter on it runs on the copy, and returns copies. */
export function copy<T>(value: T): T {
  return graph()(value)
}

/** Requests that keep something a query stored on them. */
const spoiled = new WeakSet<Request>()

function unspoiled(request: Request) {
  if (spoiled.has(request)) {
    throw new TypeError('A query gave its request a property that cannot be undone. Define it with `configurable: true`')
  }
}

/**
 * Returns a function that undoes what a query assigns to its request's headers and
 * properties. A socket's runs share one request, so `request.user ??= load()` would go
 * stale in the runs after it. Frameworks keep their own state under symbols, so those
 * stay. What the properties hold belongs to the host, and keeps its changes.
 */
export function remember(request: Request): () => void {
  if (!request) return () => {}
  unspoiled(request)
  const headers = request.headers as Headers | undefined
  const entries = typeof headers?.append === 'function' ? [...headers] : undefined
  const own = Object.getOwnPropertyDescriptors(request) as Record<string, PropertyDescriptor>
  const names = Object.getOwnPropertyNames(request)
  // Until then, an assignment to an accessor stays on the request, where a host's setter
  // could store it, and a getter that replaces itself leaves a property to remove.
  for (let from: object = request; from && from !== Request.prototype && from !== Object.prototype; from = Object.getPrototypeOf(from)) {
    for (const name of Object.getOwnPropertyNames(from)) {
      if (from !== request && (name in Request.prototype || Object.hasOwn(request, name))) continue
      const { get, set, enumerable } = Object.getOwnPropertyDescriptor(from, name)!
      if (get || set) Reflect.defineProperty(request, name, {
        get,
        set(value) { Object.defineProperty(this, name, { value, writable: true, enumerable, configurable: true }) },
        enumerable, configurable: true,
      })
    }
  }
  return () => {
    for (const name of Object.getOwnPropertyNames(request)) {
      if (!Object.hasOwn(own, name) && !Reflect.deleteProperty(request, name)) spoiled.add(request)
    }
    for (const name of names) {
      const was = own[name]!
      if (Reflect.defineProperty(request, name, was)) continue
      const now = Object.getOwnPropertyDescriptor(request, name)
      if (!now || !Object.is(now.value, was.value) || now.get !== was.get || now.set !== was.set) spoiled.add(request)
    }
    if (headers && entries) {
      const current = [...headers]
      if (current.length !== entries.length || current.some(([name, value], i) => name !== entries[i]![0] || value !== entries[i]![1])) {
        for (const [name] of current) headers.delete(name)
        for (const [name, value] of entries) headers.append(name, value)
      }
    }
    unspoiled(request)
  }
}
