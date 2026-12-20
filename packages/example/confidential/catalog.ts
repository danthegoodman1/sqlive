import { DatabaseSync } from 'node:sqlite'
import { ReadSet, type CommitEvent } from '@danthegoodman/sqlive'

// Tenant-private sidecar. This candidate index is specific to recentSql,
// where every result depends on exactly one room. SqLive checks the window.
interface Registration {
  id: string
  room: number
  count: number
  dependencies: Uint8Array
}

export function catalog(path: string) {
  const db = new DatabaseSync(path)
  db.exec(`
    PRAGMA journal_mode = WAL;
    PRAGMA synchronous = FULL;
    CREATE TABLE IF NOT EXISTS queries (
      id TEXT NOT NULL, room INTEGER NOT NULL, count INTEGER NOT NULL, dependencies BLOB NOT NULL,
      PRIMARY KEY (room, id)
    ) WITHOUT ROWID;
  `)
  const put = db.prepare('INSERT OR REPLACE INTO queries VALUES (?, ?, ?, ?)')
  const remove = db.prepare('DELETE FROM queries WHERE room = ? AND id = ?')
  const byRoom = db.prepare('SELECT * FROM queries WHERE room = ?')
  const all = db.prepare('SELECT * FROM queries')

  function candidates(event: CommitEvent) {
    if (event.schemaChanged || event.wholeTables.includes('messages')) return all.all()
    const rooms = new Set<number>()
    for (const change of event.changes) {
      if (change.table !== 'messages') continue
      for (const row of [change.old, change.new]) {
        if (!row) continue
        if (typeof row.room !== 'number') return all.all()
        rooms.add(row.room)
      }
    }
    return [...rooms].flatMap(room => byRoom.all(room))
  }

  return {
    save(id: string, args: { room: number, limit: number }, set: ReadSet) {
      put.run(id, args.room, args.limit, set.serialize())
    },
    remove(room: number, id: string) { remove.run(room, id) },
    affected(event: CommitEvent) {
      const rows = candidates(event) as unknown as Registration[]
      return rows.filter(row => ReadSet.deserialize(row.dependencies).intersects(event))
    },
    // A batch of refreshes pays for one sidecar commit.
    batch(write: () => void) {
      db.exec('BEGIN')
      try { write(); db.exec('COMMIT') }
      catch (error) { db.exec('ROLLBACK'); throw error }
    },
    *entries() {
      for (const row of all.iterate()) yield row as unknown as Registration
    },
    close() { db.close() },
  }
}
