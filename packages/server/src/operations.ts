import type { Params, Row, Transaction } from '@danthegoodman/sqlive'
import type { Api, Operation } from '@danthegoodman/sqlive-protocol'

export type { Api, Operation }

/** Accept a validator function or an object such as a Zod schema. Throw on invalid input. */
export type Parser<T> = ((value: unknown) => T) | { parse(value: unknown): T }

export interface QueryContext {
  request: Request
  db: {
    /** All calls read the same snapshot and contribute to its invalidation dependencies. */
    query<R = Row>(sql: string, params?: Params): R[]
  }
}

export interface MutationContext {
  request: Request
  tx: Transaction
}

interface Definition<C, I, O> {
  args: Parser<I>
  handler(context: C, args: I): O
}

export type Query<I = unknown, O = unknown> = Definition<QueryContext, I, O> & { kind: 'query' }
export type Mutation<I = unknown, O = unknown> =
  Definition<MutationContext, I, O | Promise<O>> & { kind: 'mutation' }

export function query<I, O>(
  definition: Definition<QueryContext, I, O> & (O extends PromiseLike<unknown> ? never : unknown),
): Query<I, O> {
  return { ...definition, kind: 'query' }
}

export function mutation<I, O>(definition: Definition<MutationContext, I, O | Promise<O>>): Mutation<I, O> {
  return { ...definition, kind: 'mutation' }
}

export type Contract<Q extends Record<string, Query>, M extends Record<string, Mutation>> = {
  queries: { [K in keyof Q]: Q[K] extends Query<infer I, infer O> ? Operation<I, O> : never }
  mutations: { [K in keyof M]: M[K] extends Mutation<infer I, infer O> ? Operation<I, Awaited<O>> : never }
}

/** Use with satisfies when the contract is written independently of the implementation. */
export type Handlers<A extends Api> = {
  queries: { [K in keyof A['queries']]: Query<A['queries'][K]['args'], A['queries'][K]['result']> }
  mutations: { [K in keyof A['mutations']]: Mutation<A['mutations'][K]['args'], A['mutations'][K]['result']> }
}
