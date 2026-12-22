import { createHash } from 'node:crypto'
import { encode } from '@danthegoodman/sqlive-protocol'
import { recentArgs, recentParams, recentSql } from '../app.js'

// Positional bindings give the same bytes for reordered inputs and omitted
// defaults. Preserve the SQL verbatim, including whitespace inside literals.
export function snapshotKey(name: string, sql: string, params: readonly (number | string | null)[]) {
  // SQLite binds -0 as a real and 0 as an integer, and JSON writes both as 0.
  const exact = params.map(value => Object.is(value, -0) ? ['-0'] : value)
  const canonical = encode([1, name, sql, exact])
  return createHash('sha256').update(canonical).digest('base64url')
}

export function recentQuery(input: unknown) {
  const parsed = recentArgs.safeParse(input)
  if (!parsed.success) return
  const args = parsed.data
  return { key: snapshotKey('recent', recentSql, recentParams(args)), args }
}

export type RecentQuery = NonNullable<ReturnType<typeof recentQuery>>
