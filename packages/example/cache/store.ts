import { readFile, rename, writeFile } from 'node:fs/promises'

// One private JSON object holds this demo database's cached queries.
export interface ObjectStore {
  get(): Promise<string | undefined>
  put(json: string): Promise<void>
}

export function fileStore(path: string): ObjectStore {
  return {
    async get() {
      try { return await readFile(path, 'utf8') }
      catch (error) {
        if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error
      }
    },
    async put(json) {
      await writeFile(path + '.tmp', json)
      await rename(path + '.tmp', path)
    },
  }
}

// Presigned GET and PUT URLs for the same object also work with local S3 servers.
export function s3Store(getUrl: string, putUrl: string): ObjectStore {
  return {
    async get() {
      const response = await fetch(getUrl)
      if (response.status === 404) return
      if (!response.ok) throw new Error('Cache GET failed with HTTP ' + response.status)
      return response.text()
    },
    async put(json) {
      const response = await fetch(putUrl, { method: 'PUT', body: json })
      if (!response.ok) throw new Error('Cache PUT failed with HTTP ' + response.status)
    },
  }
}
