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
  keys: number[]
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
    const watch: Watch = { evaluate, send, fail, keys: [] }
    this.watches.add(watch)
    this.refresh(watch)
    return () => this.remove(watch)
  }

  private clearKeys(watch: Watch) {
    for (const key of watch.keys) {
      this.index.delete(key)
      this.owners.delete(key)
    }
    watch.keys = []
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
      // Even an unchanged result can depend on a different set of rows.
      this.clearKeys(watch)
      for (const readSet of readSets) {
        const key = ++this.nextKey
        this.index.insert(key, readSet)
        this.owners.set(key, watch)
        watch.keys.push(key)
      }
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
        // Collect first. Rerunning a query replaces all of its keys.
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
