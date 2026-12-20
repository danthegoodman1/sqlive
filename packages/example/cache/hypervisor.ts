import { execFile } from 'node:child_process'
import { existsSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'
import type { Call } from '@danthegoodman/sqlive-protocol'
import type { ObjectStore } from './store.js'
import type { Cache, WorkerReply } from './worker.js'

const run = promisify(execFile)
const worker = fileURLToPath(new URL('worker.js', import.meta.url))

// The demo runs the hypervisor and gateway in one process. Only the
// hypervisor starts SQLite workers and publishes snapshots.
export async function hypervisor(database: string, store: ObjectStore) {
  const stored = await store.get()
  if (stored !== undefined && !existsSync(database)) throw new Error('Use a fresh object for this temporary database')
  let cache: Cache = stored === undefined ? { version: 0, pages: {} } : JSON.parse(stored)
  let needsRefresh = false

  return {
    // A failed worker or PUT can leave SQLite ahead of the saved version.
    get published() { return needsRefresh ? undefined : cache },

    async wake(call: Call) {
      needsRefresh = true
      // Keep the presigned URLs out of the application process.
      const task = run(process.execPath, [worker, database], { env: {} })
      task.child.stdin!.end(JSON.stringify({ cache, call }))
      const { stdout } = await task
      const result: WorkerReply = JSON.parse(stdout)
      await store.put(JSON.stringify(result.cache))
      cache = result.cache
      needsRefresh = false
      return result
    },
  }
}

export type Hypervisor = Awaited<ReturnType<typeof hypervisor>>
