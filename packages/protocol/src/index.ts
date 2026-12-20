/** A shared contract contains only argument and result types, never server code. */
export interface Operation<Args = unknown, Result = unknown> {
  args: Args
  result: Result
}

export interface Api {
  queries: Record<string, Operation>
  mutations: Record<string, Operation>
}

export const paths = {
  query: '/_sqlive/query',
  mutate: '/_sqlive/mutate',
  subscribe: '/_sqlive/subscribe',
} as const

export interface Call {
  name: string
  args: unknown
}

export interface Result<T = unknown> {
  version: number
  data: T
}

export interface Failure {
  error: { code: string, message: string }
}

export type Command =
  | ({ type: 'subscribe', id: number } & Call)
  | { type: 'unsubscribe', id: number }

export type Update = { id: number } & (Result | Failure)

export function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

export function isCall(value: unknown): value is Call {
  return isRecord(value) && typeof value.name === 'string' && Object.hasOwn(value, 'args')
}

export function isCommand(value: unknown): value is Command {
  return isRecord(value) && Number.isSafeInteger(value.id) &&
    (value.type === 'unsubscribe' || (value.type === 'subscribe' && isCall(value)))
}

export function isReply(value: unknown): value is Result | Failure {
  if (!isRecord(value)) return false
  if ('error' in value) {
    return isRecord(value.error) && typeof value.error.code === 'string' && typeof value.error.message === 'string'
  }
  return Number.isSafeInteger(value.version) && Object.hasOwn(value, 'data')
}

export function isUpdate(value: unknown): value is Update {
  return isRecord(value) && Number.isSafeInteger(value.id) && isReply(value)
}

// Reject lossy conversions (undefined, Date, Buffer, NaN, etc.) before a
// mutation commits or a caller sends an argument that differs on the wire.
export function encode(value: unknown): string {
  return JSON.stringify(value, function (key, item) {
    const raw = this[key]
    if (raw === null || typeof raw === 'string' || typeof raw === 'boolean' || Number.isFinite(raw)) return item
    if (typeof raw === 'object' && raw === item &&
        (Array.isArray(raw) || Object.getPrototypeOf(raw) === Object.prototype || Object.getPrototypeOf(raw) === null)) {
      return item
    }
    throw new TypeError('SqLive arguments and results must be JSON values')
  })
}
