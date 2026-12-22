import { ReadSetIndex, type ChangeStream, type LiveDb, type ReadSet } from '@danthegoodman/sqlive'
import { encode, type Result } from '@danthegoodman/sqlive-protocol'

export interface Evaluation<T = unknown> extends Result<T> {
  /** Server-side only. A read set can include query parameters. */
  readSets: ReadSet[]
}

/** What one run of a query handler returned. */
export interface Run extends Evaluation {
  /**
   * Whether anything has read the caller's request, which makes the result
   * that caller's alone. A getter in `data` can read it as late as encoding.
   */
  personal(): boolean
}

/** A run with its data as JSON. */
interface Output {
  version: number
  serialized: string
  readSets: ReadSet[]
}

interface Watch {
  /** Text that only the same operation and arguments share; undefined to run alone. */
  key: string | undefined
  run(): Run
  send(version: number, serialized: string): void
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

  subscribe(calls: Pick<Watch, 'key' | 'run' | 'send' | 'fail'>): () => void {
    const watch: Watch = { ...calls, first: 0, count: 0 }
    this.watches.add(watch)
    this.refresh([watch])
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

  /**
   * Brings each watch up to date. Watches with the same operation and
   * arguments share one run, unless it read the caller's request.
   */
  private refresh(watches: Iterable<Watch>) {
    const shared = new Map<string, Output>()
    for (const watch of watches) this.update(watch, shared)
  }

  private output(watch: Watch, shared: Map<string, Output>): Output {
    const { key } = watch
    const known = key === undefined ? undefined : shared.get(key)
    if (known) return known
    const run = watch.run()
    const encoded = encode(run.data)
    // An unchanged result keeps the string its watch holds, so a refresh of
    // many large results never holds each one twice.
    const serialized = encoded === watch.last ? watch.last : encoded
    const output = { version: run.version, serialized, readSets: run.readSets }
    if (key !== undefined && !run.personal()) shared.set(key, output)
    return output
  }

  private update(watch: Watch, shared: Map<string, Output>) {
    if (!this.watches.has(watch)) return
    try {
      const { version, serialized, readSets } = this.output(watch, shared)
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
      const changed = watch.last !== serialized
      // Even when equal, so viewers of one result come to hold one string.
      watch.last = serialized
      if (changed) watch.send(version, serialized)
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
        this.refresh(affected)
      }
      if (this.stream === stream) this.stop(new Error('Database closed'))
    } catch (error) {
      if (this.stream !== stream) return
      if ((error as { code?: string }).code === 'ERR_SQLIVE_LAGGED' && !this.db.closed) {
        // Establish the new cursor before reading snapshots to avoid losing a commit.
        this.follow(this.db.changes())
        // A copy, since a watch that joins meanwhile can hold a newer result
        // than a shared one.
        this.refresh([...this.watches])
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
