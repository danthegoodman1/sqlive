// Give each tenant, database generation and authorization scope its own pair.
// The lookup key makes stable object names. Each payload gets a fresh nonce.
import { createCipheriv, createDecipheriv, createHmac, randomBytes } from 'node:crypto'
import { encode } from '@danthegoodman/sqlive-protocol'

export function boxes(secret: Buffer) {
  if (secret.length !== 64) throw new Error('Expected two 256-bit keys')
  const encryption = secret.subarray(0, 32)
  const lookup = secret.subarray(32)
  return {
    id(value: unknown) {
      return createHmac('sha256', lookup).update(encode(value)).digest('base64url')
    },
    seal(context: unknown, value: unknown) {
      const iv = randomBytes(12)
      const cipher = createCipheriv('aes-256-gcm', encryption, iv)
      cipher.setAAD(Buffer.from(encode(context)))
      return Buffer.concat([iv, cipher.update(encode(value), 'utf8'), cipher.final(), cipher.getAuthTag()])
    },
    open(context: unknown, bytes: Buffer): unknown {
      if (bytes.length < 28) throw new Error('Truncated payload')
      const cipher = createDecipheriv('aes-256-gcm', encryption, bytes.subarray(0, 12), { authTagLength: 16 })
      cipher.setAAD(Buffer.from(encode(context)))
      cipher.setAuthTag(bytes.subarray(-16))
      const body = Buffer.concat([cipher.update(bytes.subarray(12, -16)), cipher.final()])
      return JSON.parse(body.toString('utf8'))
    },
  }
}
