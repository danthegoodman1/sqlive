// The Rust crate, native binding, and all npm packages ship together.
import { execFileSync } from 'node:child_process'
import { readFileSync, writeFileSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { check, setVersion } from '../crates/node/scripts/release.mjs'

const repo = fileURLToPath(new URL('..', import.meta.url))
const versionField = /^(\[workspace\.package\]\n(?:[^\[\n][^\n]*\n)*?version = )"([^"]+)"$/m
const releaseSubject = /^chore\(release\): (\d+\.\d+\.\d+) \[skip release\]$/

export function checkVersions(root = repo) {
  const version = check(join(root, 'crates/node'))
  const manifest = readFileSync(join(root, 'Cargo.toml'), 'utf8')
  if (manifest.match(versionField)?.[2] !== version) {
    throw new Error(`Cargo.toml and npm disagree on version ${version}`)
  }
  for (const dir of ['live', 'node']) {
    const path = join(root, 'crates', dir, 'Cargo.toml')
    if (!/^version\.workspace = true$/m.test(readFileSync(path, 'utf8'))) {
      throw new Error(`${path} must inherit the workspace version`)
    }
  }
  return version
}

export function nextVersion(version, messages, bump = 'auto') {
  if (!/^\d+\.\d+\.\d+$/.test(version)) throw new Error(`Expected a stable release version, got ${version}`)
  const [major, minor, patch] = version.split('.').map(Number)
  if (bump === 'auto') {
    // Match standalone markers, ignoring e.g. documentation in backticks.
    if (/(?:^|\s)#major(?=[\s.,;:!?)]|$)/m.test(messages)) bump = 'major'
    else if (/(?:^|\s)#minor(?=[\s.,;:!?)]|$)/m.test(messages)) bump = 'minor'
    else if (/^\s*(?:[a-z]+(?:\([^\n)]*\))?!:|BREAKING[ -]CHANGE:)/m.test(messages)) {
      bump = major === 0 ? 'minor' : 'major'
    } else bump = 'patch'
  }
  if (bump === 'major') return `${major + 1}.0.0`
  if (bump === 'minor') return `${major}.${minor + 1}.0`
  if (bump === 'patch') return `${major}.${minor}.${patch + 1}`
  throw new Error(`Unknown release bump: ${bump}`)
}

function applyVersion(version, root) {
  const path = join(root, 'Cargo.toml')
  const manifest = readFileSync(path, 'utf8')
  setVersion(version, join(root, 'crates/node'))
  writeFileSync(path, manifest.replace(versionField, `$1"${version}"`))
  execFileSync('cargo', ['update', '--workspace'], { cwd: root, stdio: ['ignore', 'ignore', 'inherit'] })
  checkVersions(root)
}

// HEAD is the commit that triggered the workflow. Only release the tip of
// main, or resume the version commit immediately following this CI build.
export function prepare(bump, root = repo) {
  const git = (...args) => execFileSync('git', args, { cwd: root, encoding: 'utf8' }).trim()
  const head = git('rev-parse', 'HEAD')
  const main = git('rev-parse', 'origin/main')
  const message = git('log', '-1', '--format=%B', main)
  const release = message.match(releaseSubject)
  const source = release ? git('rev-parse', `${main}^`) : main
  if (head !== main && head !== source) return
  if (release) {
    if (head === main && !bump) return
    if (head !== main) git('switch', '--detach', main)
    const version = checkVersions(root)
    if (version !== release[1]) throw new Error('Release commit and manifests disagree')
    return { source, version }
  }
  if (!bump && message.includes('[skip release]')) return

  // Inspect the entire range so merge commits do not hide breaking changes.
  const current = checkVersions(root)
  const previous = git('log', '--first-parent', '-1', '--format=%H', '--grep=^chore(release): ')
    || git('tag', '--list', `node-v${current}`)
  const messages = previous ? git('log', '--format=%B', `${previous}..HEAD`) : message
  const version = nextVersion(current, messages, bump || 'auto')
  applyVersion(version, root)
  return { source, version }
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const [command, bump] = process.argv.slice(2)
  if (command === 'check') console.log(`Rust and npm agree at ${checkVersions()}`)
  else if (command === 'prepare') {
    const release = prepare(bump)
    if (release) console.log(`source=${release.source}\nversion=${release.version}`)
    else console.error('Skipping a superseded or opted-out push')
  } else throw new Error('usage: release-version.mjs check | prepare [auto|patch|minor|major]')
}
