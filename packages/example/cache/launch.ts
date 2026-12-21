import { fork, type Serializable } from 'node:child_process'
import { on } from 'node:events'

// The hypervisor serializes jobs. One child serves a burst. A new wake
// always waits for the previous worker to release SQLite.
export function tenantWorker(database: string, idleMs = 250) {
  let worker: ReturnType<typeof start> | undefined
  let exited = Promise.resolve()
  let timer: NodeJS.Timeout
  let starts = 0
  let idle = () => {}

  function start() {
    const child = fork(new URL('worker.js', import.meta.url), [database], {
      env: {}, execArgv: [], stdio: ['ignore', 'ignore', 'ignore', 'ipc'],
    })
    starts++
    const timeout = setTimeout(() => child.kill(), 15_000)
    exited = new Promise(resolve => child.once('close', () => {
      clearTimeout(timeout)
      if (worker?.child === child) worker = undefined
      resolve()
    }))
    return { child, timeout, replies: on(child, 'message', { close: ['exit', 'close'] }) }
  }

  function sleep() {
    clearTimeout(timer)
    if (!worker) return exited
    if (worker.child.connected) worker.child.send('sleep')
    worker = undefined
    idle()
    return exited
  }

  async function run<T>(job: Serializable): Promise<T> {
    clearTimeout(timer)
    if (!worker) {
      await exited
      worker = start()
    }
    const { child, replies, timeout } = worker
    timeout.refresh()
    try {
      child.send(job)
      const reply = await replies.next()
      if (reply.done) throw new Error('SQLite worker stopped before replying')
      timer = setTimeout(sleep, idleMs)
      return reply.value[0]
    } catch (error) {
      child.kill()
      await exited
      throw error
    }
  }

  return {
    run, sleep,
    onSleep(fn: () => void) { idle = fn },
    get starts() { return starts },
    get running() { return !!worker },
  }
}
