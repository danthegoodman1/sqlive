import { fork } from 'node:child_process'
import { once } from 'node:events'
import type { Page } from './channel.js'
import type { Job, Output } from './worker.js'

// The directory models a private tenant volume mounted in the worker.
// Requests, responses and the interest check are the entire IPC protocol.
export function launcher(directory: string) {
  return async (job: Job, ack: (page: Page) => void, interest: (ids: string[]) => string[]) => {
    const child = fork(new URL('worker.js', import.meta.url), [directory], {
      env: {}, stdio: ['ignore', 'ignore', 'ignore', 'ipc'], timeout: 15_000,
    })
    const exit = once(child, 'close')
    let pages: Page[] | undefined
    let acknowledged = false
    child.on('message', (message: Output) => {
      if ('ack' in message) {
        acknowledged = true
        ack(message.ack)
      } else if ('affected' in message) child.send(interest(message.affected))
      else pages = message.pages
    })
    child.send(job)
    const [code] = await exit
    if (code !== 0 || !pages || (job.kind === 'write' && !acknowledged)) throw new Error('Singleton failed')
    return pages
  }
}
