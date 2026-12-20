import { fork, type Serializable } from 'node:child_process'
import { on } from 'node:events'

// The caller serializes requests. One child serves a burst and exits on
// idle. The next request waits for shutdown before reopening SQLite.
export function tenantWorker<Notice extends object = never>(
  script: URL, directory: string, idleMs = 250, spawn = fork,
) {
  let worker: ReturnType<typeof start> | undefined
  let exited = Promise.resolve()
  let timer: NodeJS.Timeout
  let starts = 0
  let lost = () => {}
  let idle = () => {}

  function start() {
    const child = spawn(script, [directory], {
      env: {}, execArgv: [], stdio: ['ignore', 'ignore', 'ignore', 'ipc'],
    })
    starts++
    const timeout = setTimeout(() => child.kill(), 15_000)
    exited = new Promise(resolve => child.once(child.pid ? 'exit' : 'close', code => {
      clearTimeout(timeout)
      if (worker?.child === child || code !== 0) {
        worker = undefined
        lost()
      }
      resolve()
    }))
    return { child, timeout, replies: on(child, 'message', { close: ['exit', 'close'] }) }
  }

  function sleep() {
    clearTimeout(timer)
    if (!worker) return exited
    if (worker.child.connected) {
      worker.timeout.refresh()
      worker.child.send('sleep')
    }
    worker = undefined
    idle()
    return exited
  }

  async function run<T>(job: Serializable, onNotice?: (message: Notice) => Serializable | void): Promise<T> {
    clearTimeout(timer)
    if (!worker) {
      await exited
      worker = start()
    }
    const { child, replies, timeout } = worker
    timeout.refresh()
    try {
      child.send(job)
      for (;;) {
        const next = await replies.next()
        if (next.done) throw new Error('Worker stopped before publishing')
        const message: { result: T } | { reset: true } | Notice = next.value[0]
        if ('result' in message) {
          timer = setTimeout(sleep, idleMs)
          return message.result
        }
        if ('reset' in message) {
          if (starts > 1) lost()
          continue
        }
        if (!onNotice) throw new Error('Unexpected worker notice')
        const reply = onNotice(message)
        if (reply !== undefined) child.send(reply)
      }
    } catch (error) {
      child.kill()
      await exited
      throw error
    }
  }

  return {
    run, sleep,
    onLoss(fn: () => void) { lost = fn },
    onSleep(fn: () => void) { idle = fn },
    get starts() { return starts },
    get running() { return !!worker },
  }
}
