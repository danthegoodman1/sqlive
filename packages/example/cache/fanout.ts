// A small in-process stand-in for one database's ordered, replayable topic.
// A notice without an event is a reset. A restart loses the replay window.
export type Notice = { version: number, event?: string }

export function fanout(version: number) {
  const log: Notice[] = []
  const listeners = new Set<(notice: Notice) => void>()
  return {
    get version() { return version },
    async publish(notice: Notice) {
      if (notice.version <= version) return
      log.push(notice)
      if (log.length > 64) log.shift()
      version = notice.version
      for (const notify of listeners) notify(notice)
    },
    subscribe(notify: (notice: Notice) => void) {
      listeners.add(notify)
      return () => listeners.delete(notify)
    },
    since(after: number) {
      if (after >= version) return []
      const tail = log.filter(entry => entry.version > after)
      return tail.length === version - after ? tail : undefined
    },
  }
}

// Each user of this helper has its own queue. A slow publisher never holds the writer.
export function serial() {
  let tail = Promise.resolve()
  return {
    run<T>(work: () => Promise<T>) {
      const result = tail.then(work)
      tail = result.then(() => {}, () => {})
      return result
    },
    drain: () => tail,
  }
}
