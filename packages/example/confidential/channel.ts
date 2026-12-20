// Imported by the client and the singleton only. One authorized group and
// database generation per key pair in this demo.
import { createCipheriv, createDecipheriv, createHmac, randomBytes, randomUUID } from 'node:crypto'
import { encode, type Operation } from '@danthegoodman/sqlive-protocol'
import { recentArgs, recentParams, recentSql, type ChatApi, type Message } from '../app.js'

export interface Envelope { id: string, box: string }
export interface Page extends Envelope { version: number }
export type WireApi = {
  queries: { read: Operation<Envelope, Page> }
  mutations: { write: Operation<Envelope, Page> }
}

type Recent = ChatApi['queries']['recent']['args']
type Post = ChatApi['mutations']['post']['args']

export function channel(keys: Buffer) {
  if (keys.length !== 64) throw new Error('Expected two 256-bit keys')
  const encryption = keys.subarray(0, 32)
  const lookup = keys.subarray(32)
  function queryId(input: Recent) {
    const params = recentParams(recentArgs.parse(input))
    return createHmac('sha256', lookup).update(encode([1, 'recent', recentSql, params])).digest('base64url')
  }

  function seal(kind: string, id: string, version: number, data: unknown) {
    const iv = randomBytes(12)
    const cipher = createCipheriv('aes-256-gcm', encryption, iv)
    cipher.setAAD(Buffer.from(encode([1, kind, id, version])))
    const body = cipher.update(encode(data), 'utf8')
    const box = Buffer.concat([iv, body, cipher.final(), cipher.getAuthTag()]).toString('base64url')
    return { id, version, box }
  }

  function open(kind: string, { id, version, box }: Page, expectedId: string): unknown {
    if (id !== expectedId) throw new Error('Unexpected response ID')
    const bytes = Buffer.from(box, 'base64url')
    const cipher = createDecipheriv('aes-256-gcm', encryption, bytes.subarray(0, 12), { authTagLength: 16 })
    cipher.setAAD(Buffer.from(encode([1, kind, id, version])))
    cipher.setAuthTag(bytes.subarray(-16))
    return JSON.parse(Buffer.concat([cipher.update(bytes.subarray(12, -16)), cipher.final()]).toString('utf8'))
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
    writeArgs: (request: Envelope) => open('write', { ...request, version: 0 }, request.id),
    snapshot: (id: string, version: number, data: Message[]) => seal('snapshot', id, version, data),
    ack: (id: string, version: number, data: unknown) => seal('ack', id, version, data),
    rows: (request: Envelope, page: Page) => open('snapshot', page, request.id) as Message[],
    receipt: (request: Envelope, page: Page) => open('ack', page, request.id) as ChatApi['mutations']['post']['result'],
  }
}
