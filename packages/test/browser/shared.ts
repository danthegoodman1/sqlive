import type { Operation } from '@danthegoodman/sqlive-protocol'

export interface Message {
  id: number
  body: string
}

export type Chat = {
  queries: { recent: Operation<{ room: number }, Message[]> }
  mutations: { post: Operation<{ room: number, body: string }, number> }
}
