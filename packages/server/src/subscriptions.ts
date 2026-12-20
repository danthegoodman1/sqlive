import { ReadSetIndex, type ChangeStream, type LiveDb, type ReadSet } from '@danthegoodman/sqlive'
import { encode, type Result } from '@danthegoodman/sqlive-protocol'

export interface Evaluation<T = unknown> extends Result<T> {
  /** Server-side only. A read set can include query parameters. */
  readSets: ReadSet[]
}

interface Watch {
  evaluate(): Evaluation
  send(result: Result): void
  fail(error: unknown): void
  // All reads from one evaluation occupy a contiguous range in the index.
  first: number
  count: number
  last?: string
}

/** One indexed change stream per app, regardless of how many sockets are connected. */
export class Subscriptions {
  private readonly db: LiveDb
  private readonly index = new ReadSetIndex<number>()
  private readonly owners = new Map<number, Watch>()
  private readonly watches = new Set<Watch>()
  private nextKey = 0
  private stream?: ChangeStream

  constructor(db: LiveDb) {
    this.db = db
  }

  subscribe(evaluate: Watch['evaluate'], send: Watch['send'], fail: Watch['fail']): () => void {
    const watch: Watch = { evaluate, send, fail, first: 0, count: 0 }
    this.watches.add(watch)
    this.refresh(watch)
    return () => this.remove(watch)
  }

  private clearKeys(watch: Watch) {
    for (let i = 0; i < watch.count; i++) {
      const key = watch.first + i
      this.index.delete(key)
      this.owners.delete(key)
    }
    watch.count = 0
  }

  private remove(watch: Watch) {
    this.clearKeys(watch)
    this.watches.delete(watch)
    if (!this.watches.size) {
      this.stream?.close()
      this.stream = undefined
    }
  }

  private refresh(watch: Watch) {
    if (!this.watches.has(watch)) return
    try {
      const { version, data, readSets } = watch.evaluate()
      const serialized = encode(data)
      // Reuse the same IDs when possible. Even an unchanged result can
      // depend on a different set of rows, so always replace the read sets.
      if (watch.count !== readSets.length) {
        this.clearKeys(watch)
        watch.first = this.nextKey
        watch.count = readSets.length
        this.nextKey += watch.count
        for (let i = 0; i < watch.count; i++) this.owners.set(watch.first + i, watch)
      }
      for (const [i, set] of readSets.entries()) this.index.insert(watch.first + i, set)
      if (!this.stream) this.follow(this.db.changesSince(version))
      if (watch.last !== serialized) {
        watch.last = serialized
        watch.send({ version, data })
      }
    } catch (error) {
      this.remove(watch)
      watch.fail(error)
    }
  }

  private async follow(stream: ChangeStream): Promise<void> {
    this.stream = stream
    try {
      for await (const event of stream) {
        if (this.stream !== stream) return
        // Collect first. Rerunning a query can change its number of reads.
        const affected = new Set(this.index.affected(event).map(key => this.owners.get(key)!))
        for (const watch of affected) this.refresh(watch)
      }
      if (this.stream === stream) this.stop(new Error('Database closed'))
    } catch (error) {
      if (this.stream !== stream) return
      if ((error as { code?: string }).code === 'ERR_SQLIVE_LAGGED' && !this.db.closed) {
        // Establish the new cursor before reading snapshots to avoid losing a commit.
        this.follow(this.db.changes())
        for (const watch of this.watches) this.refresh(watch)
      } else {
        this.stop(error)
      }
    }
  }

  private stop(error: unknown) {
    for (const watch of this.watches) {
      this.remove(watch)
      watch.fail(error)
    }
  }
}
