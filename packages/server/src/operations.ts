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

// Standard Schema metadata carries the client input through defaults and transforms.
interface SchemaInput<Input> {
  readonly '~standard'?: { readonly types?: { readonly input: Input } | undefined }
}

interface Definition<C, Parsed, Result, Input> {
  args: Parser<Parsed> & SchemaInput<Input>
  handler: (context: C, args: Parsed) => Result
}

// Shared contracts must agree on the input in both directions, even when a
// transform discards required client fields before calling the handler.
export interface Query<in out Input = unknown, Result = unknown, Parsed = Input>
  extends Definition<QueryContext, Parsed, Result, Input> {
  kind: 'query'
}

export interface Mutation<in out Input = unknown, Result = unknown, Parsed = Input>
  extends Definition<MutationContext, Parsed, Result | Promise<Result>, Input> {
  kind: 'mutation'
}

type Synchronous<T> = Extract<T, PromiseLike<unknown>> extends never ? unknown : never

// Infer the input from the parser alone. Contextual typing from an inline
// registry or a shared contract must not override a parser's argument type.
export function query<Parsed, Result, Input = Parsed>(
  definition: Definition<QueryContext, Parsed, Result, Input> & Synchronous<Parsed> & Synchronous<Result>,
): Query<NoInfer<Input>, Result, Parsed> {
  return { ...definition, kind: 'query' }
}

export function mutation<Parsed, Result, Input = Parsed>(
  definition: Definition<MutationContext, Parsed, Result | Promise<Result>, Input> & Synchronous<Parsed>,
): Mutation<NoInfer<Input>, Result, Parsed> {
  return { ...definition, kind: 'mutation' }
}

// Only the registry constraint erases the input type. Each entry retains the
// parser and handler's shared type when deriving the client contract.
export type Queries = Record<string, Query<any>>
export type Mutations = Record<string, Mutation<any>>

export type Contract<Q extends Queries, M extends Mutations> = {
  queries: { [K in keyof Q]: Q[K] extends Query<infer I, infer O, any> ? Operation<I, O> : never }
  mutations: { [K in keyof M]: M[K] extends Mutation<infer I, infer O, any> ? Operation<I, Awaited<O>> : never }
}

/** Use with satisfies when the contract is written independently of the implementation. */
export type Handlers<A extends Api> = {
  queries: { [K in keyof A['queries']]: Query<A['queries'][K]['args'], A['queries'][K]['result'], any> }
  mutations: { [K in keyof A['mutations']]: Mutation<A['mutations'][K]['args'], A['mutations'][K]['result'], any> }
}
