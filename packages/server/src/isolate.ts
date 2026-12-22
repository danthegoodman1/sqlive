// A subscription runs its handler again after each commit. These copies keep what
// one run changes in place from reaching a later run or another caller.

/**
 * Copies values into one graph, so two that refer to the same object still do.
 * Copies plain objects, arrays, maps, sets and dates at any depth. Other values,
 * such as class instances, stay the same objects.
 */
function graph() {
  // Holds each object's copy, so repeated references and cycles keep their shape.
  const copies = new Map<object, object>()
  // An explicit stack, since JSON can nest deeper than the call stack allows.
  const pending: (() => void)[] = []

  function visit(item: unknown): unknown {
    if (item === null || typeof item !== 'object') return item
    const known = copies.get(item)
    if (known) return known
    let made: object
    const prototype = Object.getPrototypeOf(item)
    if (prototype === Array.prototype) made = new Array((item as unknown[]).length)
    else if (prototype === Object.prototype || prototype === null) made = Object.create(prototype)
    else if (prototype === Date.prototype) made = new Date(item as Date)
    else if (prototype === Map.prototype) {
      const map = made = new Map()
      pending.push(() => { for (const [key, entry] of item as Map<unknown, unknown>) map.set(visit(key), visit(entry)) })
    } else if (prototype === Set.prototype) {
      const set = made = new Set()
      pending.push(() => { for (const entry of item as Set<unknown>) set.add(visit(entry)) })
    } else {
      return item
    }
    copies.set(item, made)
    pending.push(() => {
      for (const key of Reflect.ownKeys(item)) {
        if (key === 'length' && Array.isArray(item)) continue
        property(made, key, item, Object.getOwnPropertyDescriptor(item, key)!)
      }
    })
    return made
  }

  /** Gives `made` a copy of a property. A getter runs when the copy is first read. */
  function property(made: object, key: PropertyKey, source: object, from: PropertyDescriptor) {
    const { enumerable } = from
    function assign(value: unknown) {
      Object.defineProperty(made, key, { value, writable: true, enumerable, configurable: true })
    }
    if ('value' in from) return assign(visit(from.value))
    function get() {
      const value = whole(Reflect.get(source, key))
      assign(value)
      return value
    }
    Object.defineProperty(made, key, { get, set: assign, enumerable, configurable: true })
  }

  function fill() {
    for (let next = pending.pop(); next; next = pending.pop()) next()
  }
  function whole<T>(value: T): T {
    const made = visit(value) as T
    fill()
    return made
  }
  return { whole, property, fill }
}

export function copy<T>(value: T): T {
  return graph().whole(value)
}

/**
 * A request with the same URL, method, headers and body, the properties its host
 * set, and the members that a class extending `Request` adds.
 */
export function copyRequest(request: Request): Request {
  // `clone` would tie each copy to the original's signal for as long as it lives.
  const made = new Request(request.url, { method: request.method, headers: request.headers })
  const { property, fill } = graph()
  for (const key of Reflect.ownKeys(request)) {
    if (key === 'url' || key === 'method' || key === 'headers' || Object.hasOwn(made, key)) continue
    property(made, key, request, Object.getOwnPropertyDescriptor(request, key)!)
  }
  for (let from = Object.getPrototypeOf(request); from && from !== Request.prototype; from = Object.getPrototypeOf(from)) {
    for (const key of Reflect.ownKeys(from)) {
      if (key in Request.prototype || Object.hasOwn(made, key)) continue
      const member = Object.getOwnPropertyDescriptor(from, key)!
      // A method may need private fields, which only the original has.
      if (typeof member.value === 'function') member.value = member.value.bind(request)
      property(made, key, request, member)
    }
  }
  fill()
  // A body can be read once, so every copy reads the original's.
  if (request.method !== 'GET' && request.method !== 'HEAD' && request.body) {
    for (const key of ['body', 'bodyUsed', 'arrayBuffer', 'blob', 'bytes', 'clone', 'formData', 'json', 'text'] as const) {
      Object.defineProperty(made, key, {
        get() {
          const member: unknown = request[key]
          return typeof member === 'function' ? member.bind(request) : member
        },
        configurable: true,
      })
    }
  }
  return made
}
