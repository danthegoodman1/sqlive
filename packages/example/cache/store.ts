import { readFile, rename, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { boxes } from '../crypto.js'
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
  const box = boxes(secret)
  const name = (key: string) => box.id([1, 'snapshot', key]) + '.bin'
  return {
    name,
    wrap(objects: ObjectStore): Snapshots {
      return {
        async get(key) {
          const file = name(key)
          const bytes = await objects.get(file)
          if (!bytes) return
          try { return box.open([1, file], bytes) as Snapshot }
          catch { return } // Never serve damaged or misplaced objects.
        },
        async put(snapshot) {
          const file = name(snapshot.key)
          await objects.put(file, box.seal([1, file], snapshot))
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
