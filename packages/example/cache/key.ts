import { createHash } from 'node:crypto'
import { encode } from '@danthegoodman/sqlive-protocol'
import { recentArgs, recentParams, recentSql } from '../app.js'

// Positional bindings give the same bytes for reordered inputs and omitted
// defaults. Preserve the SQL verbatim, including whitespace inside literals.
export function snapshotKey(name: string, sql: string, params: readonly (number | string | null)[]) {
  const canonical = encode([1, name, sql, params])
  return createHash('sha256').update(canonical).digest('base64url')
}

export function recentQuery(input: unknown) {
  const parsed = recentArgs.safeParse(input)
  if (!parsed.success) return
  const args = parsed.data
  return { key: snapshotKey('recent', recentSql, recentParams(args)), args }
}

export type RecentQuery = NonNullable<ReturnType<typeof recentQuery>>
