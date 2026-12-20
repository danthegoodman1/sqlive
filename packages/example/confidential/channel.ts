// Imported by the client and the singleton only. One authorized group and
// database generation per key pair in this demo.
import { randomUUID } from 'node:crypto'
import type { Operation } from '@danthegoodman/sqlive-protocol'
import { boxes } from '../crypto.js'
import { postArgs, recentArgs, recentParams, recentSql, type ChatApi, type Message } from '../app.js'

export interface Envelope { id: string, box: string }
export interface Page extends Envelope { version: number }
export type WireApi = {
  queries: { read: Operation<Envelope, Page> }
  mutations: { write: Operation<Envelope, Page> }
}

type Recent = ChatApi['queries']['recent']['args']
type Post = ChatApi['mutations']['post']['args']

export function channel(keys: Buffer) {
  const box = boxes(keys)
  function queryId(input: Recent) {
    return box.id([1, 'recent', recentSql, recentParams(recentArgs.parse(input))])
  }

  function seal(kind: string, id: string, version: number, data: unknown) {
    return { id, version, box: box.seal([1, kind, id, version], data).toString('base64url') }
  }

  function open(kind: string, page: Page, expectedId: string) {
    if (page.id !== expectedId) throw new Error('Unexpected response ID')
    return box.open([1, kind, page.id, page.version], Buffer.from(page.box, 'base64url'))
  }

  return {
    queryId,
    read: (args: Recent) => seal('read', queryId(args), 0, args),
    write: (args: Post) => seal('write', randomUUID(), 0, args),
    readArgs(request: Envelope) {
      const args = recentArgs.parse(open('read', { ...request, version: 0 }, request.id))
      if (queryId(args) !== request.id) throw new Error('Query ID mismatch')
      return args
    },
    writeArgs: (request: Envelope) => postArgs.parse(open('write', { ...request, version: 0 }, request.id)),
    snapshot: (id: string, version: number, data: Message[]) => seal('snapshot', id, version, data),
    ack: (id: string, version: number, data: unknown) => seal('ack', id, version, data),
    rows: (request: Envelope, page: Page) => open('snapshot', page, request.id) as Message[],
    receipt: (request: Envelope, page: Page) => open('ack', page, request.id) as ChatApi['mutations']['post']['result'],
  }
}
