import { createCipheriv, createDecipheriv, createHmac, randomBytes } from 'node:crypto'
import { readFile, rename, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { encode } from '@danthegoodman/sqlive-protocol'
import type { Page } from './worker.js'

export type Snapshot = Page & { generation: string, key: string }
export interface Snapshots {
  get(key: string): Promise<Snapshot | undefined>
  put(snapshot: Snapshot): Promise<void>
}
export interface ObjectStore {
  get(name: string): Promise<Buffer | undefined>
  put(name: string, bytes: Buffer<ArrayBuffer>): Promise<void>
}

// This adapter runs in the trusted gateway process. Storage sees only a
// keyed filename and ciphertext. The publisher calls put once per refresh.
export function encryptedSnapshots(secret: Buffer) {
  if (secret.length !== 64) throw new Error('Expected two 256-bit keys')
  const encryption = secret.subarray(0, 32)
  const lookup = secret.subarray(32)
  const name = (key: string) => createHmac('sha256', lookup)
    .update(encode([1, 'snapshot', key])).digest('base64url') + '.bin'
  return {
    name,
    wrap(objects: ObjectStore): Snapshots {
      return {
        async get(key) {
          const file = name(key)
          const bytes = await objects.get(file)
          if (!bytes || bytes.length < 28) return
          // Authenticate the object and its name before parsing any data.
          const cipher = createDecipheriv('aes-256-gcm', encryption, bytes.subarray(0, 12), { authTagLength: 16 })
          cipher.setAAD(Buffer.from(encode([1, file])))
          cipher.setAuthTag(bytes.subarray(-16))
          try {
            const body = Buffer.concat([cipher.update(bytes.subarray(12, -16)), cipher.final()])
            return JSON.parse(body.toString('utf8'))
          } catch { return } // Damaged or misplaced objects are cache misses.
        },
        async put(snapshot) {
          const file = name(snapshot.key)
          const iv = randomBytes(12)
          const cipher = createCipheriv('aes-256-gcm', encryption, iv)
          cipher.setAAD(Buffer.from(encode([1, file])))
          const body = cipher.update(encode(snapshot), 'utf8')
          await objects.put(file, Buffer.concat([iv, body, cipher.final(), cipher.getAuthTag()]))
        },
      }
    },
  }
}

export function fileStore(directory: string): ObjectStore {
  function path(name: string) {
    if (!/^[a-zA-Z0-9_-]{43}\.bin$/.test(name)) throw new Error('Invalid snapshot name')
    return join(directory, name)
  }
  return {
    async get(name) {
      try { return await readFile(path(name)) }
      catch (error) {
        if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error
      }
    },
    async put(name, bytes) {
      const file = path(name)
      await writeFile(file + '.tmp', bytes)
      await rename(file + '.tmp', file)
    },
  }
}

// The presigned URLs grant access to just one encrypted object.
export function s3Store(name: string, getUrl: string, putUrl: string): ObjectStore {
  const read = new URL(getUrl)
  const write = new URL(putUrl)
  if (read.origin !== write.origin || read.pathname !== write.pathname || !read.pathname.endsWith('/' + name)) {
    throw new Error('Presign GET and PUT for the same object ending in /' + name)
  }
  return {
    async get(requested) {
      if (requested !== name) throw new Error('No presigned URL for this query')
      const response = await fetch(getUrl)
      if (response.status === 404) return
      if (!response.ok) throw new Error('Cache GET failed with HTTP ' + response.status)
      return Buffer.from(await response.arrayBuffer())
    },
    async put(requested, bytes) {
      if (requested !== name) throw new Error('No presigned URL for this query')
      const response = await fetch(putUrl, { method: 'PUT', body: bytes })
      if (!response.ok) throw new Error('Cache PUT failed with HTTP ' + response.status)
    },
  }
}
