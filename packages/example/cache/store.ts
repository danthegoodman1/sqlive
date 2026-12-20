import { readFile, rename, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import type { Page } from './worker.js'

// Each query has its own object. The gateway gets only get, the hypervisor only put.
export type Snapshot = Page & { generation: string, key: string }
export interface ObjectStore {
  get(key: string): Promise<Snapshot | undefined>
  put(snapshot: Snapshot): Promise<void>
}

export function objectName(key: string) {
  if (!/^[a-zA-Z0-9_-]{43}$/.test(key)) throw new Error('Invalid snapshot key')
  return key + '.json'
}

export function fileStore(directory: string): ObjectStore {
  const path = (key: string) => join(directory, objectName(key))
  return {
    async get(key) {
      try { return JSON.parse(await readFile(path(key), 'utf8')) }
      catch (error) {
        if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error
      }
    },
    async put(snapshot) {
      const file = path(snapshot.key)
      await writeFile(file + '.tmp', JSON.stringify(snapshot))
      await rename(file + '.tmp', file)
    },
  }
}

// The demo's presigned URLs grant access to just one query object.
export function s3Store(key: string, getUrl: string, putUrl: string): ObjectStore {
  const read = new URL(getUrl)
  const write = new URL(putUrl)
  const name = objectName(key)
  if (read.origin !== write.origin || read.pathname !== write.pathname || !read.pathname.endsWith('/' + name)) {
    throw new Error('Presign GET and PUT for the same object ending in /' + name)
  }
  return {
    async get(requested) {
      if (requested !== key) throw new Error('No presigned URL for this query')
      const response = await fetch(getUrl)
      if (response.status === 404) return
      if (!response.ok) throw new Error('Cache GET failed with HTTP ' + response.status)
      return response.json()
    },
    async put(snapshot) {
      if (snapshot.key !== key) throw new Error('No presigned URL for this query')
      const response = await fetch(putUrl, { method: 'PUT', body: JSON.stringify(snapshot) })
      if (!response.ok) throw new Error('Cache PUT failed with HTTP ' + response.status)
    },
  }
}
