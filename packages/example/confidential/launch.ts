import type { fork } from 'node:child_process'
import { tenantWorker } from '../launch.js'
import type { Envelope, Page } from './channel.js'
import type { Job, Notice } from './worker.js'

export function launcher(directory: string, idleMs?: number, spawn?: typeof fork) {
  const worker = tenantWorker<Notice>(new URL('worker.js', import.meta.url), directory, idleMs, spawn)

  async function run(job: Job, ack: (page: Page) => void, interest: (ids: string[]) => Envelope[]) {
    let acknowledged = false
    const pages = await worker.run<Page[] | null>(job, message => {
      if ('affected' in message) return interest(message.affected)
      acknowledged = true
      ack(message.ack)
    })
    if (pages && job.kind === 'write' && !acknowledged) throw new Error('Missing receipt')
    return pages
  }

  return { run, sleep: worker.sleep, onLoss: worker.onLoss, get starts() { return worker.starts } }
}
