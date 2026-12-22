// A subscription runs its handler again after each commit. These copies keep what
// one run changes in place from reaching a later run or another caller.

/**
 * Copies plain objects, arrays, maps, sets and dates at any depth. Other values,
 * such as class instances, stay the same objects.
 */
export function copy<T>(value: T): T {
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
    if (prototype === Array.prototype) {
      const array: unknown[] = made = []
      pending.push(() => { for (const entry of item as unknown[]) array.push(visit(entry)) })
    } else if (prototype === Object.prototype || prototype === null) {
      made = Object.create(prototype)
      pending.push(() => {
        for (const key of Reflect.ownKeys(item)) {
          const property = Object.getOwnPropertyDescriptor(item, key)!
          if ('value' in property) Object.assign(property, { value: visit(property.value), writable: true, configurable: true })
          Object.defineProperty(made, key, property)
        }
      })
    } else if (prototype === Map.prototype) {
      const map = made = new Map()
      pending.push(() => { for (const [key, entry] of item as Map<unknown, unknown>) map.set(visit(key), visit(entry)) })
    } else if (prototype === Set.prototype) {
      const set = made = new Set()
      pending.push(() => { for (const entry of item as Set<unknown>) set.add(visit(entry)) })
    } else if (prototype === Date.prototype) {
      made = new Date(item as Date)
    } else {
      return item
    }
    copies.set(item, made)
    return made
  }
  const result = visit(value) as T
  for (let fill = pending.pop(); fill; fill = pending.pop()) fill()
  return result
}

/**
 * A request with the same URL, method and headers, and the properties its host set.
 * A body can be read only once, so a request that has one is returned as is.
 */
export function copyRequest(request: Request): Request {
  if (request.body) return request
  // `clone` would tie each copy to the original's signal for as long as it lives.
  const made = new Request(request.url, { method: request.method, headers: request.headers })
  for (const key of Object.keys(request)) {
    const value = copy((request as unknown as Record<string, unknown>)[key])
    Object.defineProperty(made, key, { value, writable: true, enumerable: true, configurable: true })
  }
  return made
}
