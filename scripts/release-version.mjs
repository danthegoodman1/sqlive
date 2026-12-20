import { execFileSync } from 'node:child_process'
import { readFileSync, writeFileSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { check, setVersion } from '../crates/node/scripts/release.mjs'
import { sdk, sdkVersions, setSdkVersions } from './release-sdk.mjs'

const repo = fileURLToPath(new URL('..', import.meta.url))
const versionField = /^(\[workspace\.package\]\n(?:[^\[\n][^\n]*\n)*?version = )"([^"]+)"$/m
const engine = /^crates\/live\/(src\/|Cargo\.toml$|build\.rs$)/
const binding = /^crates\/node\/(src\/|npm\/|scripts\/build\.mjs$|build\.rs$|Cargo\.toml$|package\.json$|binding\.js$|index\.(js|mjs|d\.ts)$)/
const sdkInput = (name, path) => path === 'packages/tsconfig.json' || path.startsWith(`packages/${name}/src/`) ||
  [`packages/${name}/package.json`, `packages/${name}/tsconfig.json`].includes(path)
const products = {
  rust: path => engine.test(path),
  node: path => engine.test(path) || binding.test(path) || path === '.cargo/config.toml' || path === 'rust-toolchain.toml',
  protocol: path => sdkInput('protocol', path),
  client: path => sdkInput('client', path) || sdkInput('protocol', path),
  server: path => sdkInput('server', path) || sdkInput('protocol', path),
}

export function checkVersions(root = repo) {
  const manifest = readFileSync(join(root, 'Cargo.toml'), 'utf8')
  const rust = manifest.match(versionField)?.[2]
  if (!rust) throw new Error('Missing workspace package version')
  for (const dir of ['live', 'node']) {
    const path = join(root, 'crates', dir, 'Cargo.toml')
    if (!/^version\.workspace = true$/m.test(readFileSync(path, 'utf8'))) {
      throw new Error(`${path} must inherit the workspace version`)
    }
  }
  return { rust, node: check(join(root, 'crates/node')), ...sdkVersions(root) }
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

function applyVersions(versions, root) {
  if (versions.rust) {
    const path = join(root, 'Cargo.toml')
    const manifest = readFileSync(path, 'utf8')
    writeFileSync(path, manifest.replace(versionField, `$1"${versions.rust}"`))
    execFileSync('cargo', ['update', '--workspace'], { cwd: root, stdio: ['ignore', 'ignore', 'inherit'] })
  }
  if (versions.node) setVersion(versions.node, join(root, 'crates/node'))
  setSdkVersions(versions, root)
  const actual = checkVersions(root)
  for (const [name, version] of Object.entries(versions)) {
    if (actual[name] !== version) throw new Error(`Failed to set ${name} version`)
  }
}

// Use the last successful tag on main for each product. The original vX.Y.Z
// releases covered both native products and seed their independent histories.
function changedInputs(name, git, root) {
  const isSdk = sdk.includes(name)
  const base = git('describe', '--tags', '--first-parent', '--abbrev=0', '--always',
    '--match', `${name}-v[0-9]*`, '--match', isSdk ? 'sdk-v[0-9]*' : 'v[0-9]*', 'HEAD')
  if (isSdk && !base.includes('-v')) {
    if (name === 'protocol') console.error('SDK releases start after npm bootstrap creates the sdk-v0.1.0 tag')
    return
  }
  const files = git('diff', '--no-renames', '--name-only', '-z', base, 'HEAD').split('\0')
  const inputs = files.filter(path => products[name](path) || /^LICENSE-(MIT|APACHE)$/.test(path))
  const cargo = files.filter(path => path === 'Cargo.toml' || path === 'Cargo.lock')
  if (!isSdk && cargo.length && JSON.parse(execFileSync('python3', [join(repo, 'scripts/release-cargo.py'), name, base],
    { cwd: root, encoding: 'utf8' }))) inputs.push(...cargo)
  if (!inputs.length) return
  return git('log', '--full-history', '--format=%B', `${base}..HEAD`, '--', ...inputs)
}

export function label(versions) {
  return Object.entries(versions).map(([name, version]) => `${name}@${version}`).join(' ')
}

// HEAD is the commit that triggered the workflow. Only release the tip of
// main, or resume the version commit immediately following this CI build.
export function prepare(bump, root = repo) {
  const git = (...args) => execFileSync('git', args, { cwd: root, encoding: 'utf8' }).trim()
  const head = git('rev-parse', 'HEAD')
  const main = git('rev-parse', 'origin/main')
  const message = git('log', '-1', '--format=%B', main)
  const release = message.match(/^chore\(release\): (.+) \[skip release\]$/)
  if (release) {
    if (head === main && !bump) return
    if (head !== main) {
      if (head !== git('rev-parse', `${main}^`)) return
      git('switch', '--detach', main)
    }
    const actual = checkVersions(root)
    const versions = {}
    for (const entry of release[1].split(' ')) {
      const [name, version] = entry.split('@')
      if (!Object.hasOwn(products, name) || actual[name] !== version || entry !== `${name}@${version}`) {
        throw new Error('Release commit and manifests disagree')
      }
      versions[name] = version
    }
    return versions
  }
  if (head !== main || (!bump && message.includes('[skip release]'))) return

  const current = checkVersions(root)
  const versions = {}
  for (const name of Object.keys(products)) {
    const messages = changedInputs(name, git, root)
    if (messages !== undefined) versions[name] = nextVersion(current[name], messages, bump || 'auto')
  }
  if (!Object.keys(versions).length) return
  applyVersions(versions, root)
  return versions
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const [command, bump] = process.argv.slice(2)
  if (command === 'check') console.log(label(checkVersions()))
  else if (command === 'prepare') {
    const versions = prepare(bump)
    if (versions) {
      for (const [name, version] of Object.entries(versions)) console.log(`${name}=${version}`)
      if (sdk.some(name => versions[name])) console.log('sdk=true')
      console.log(`targets=${label(versions)}`)
    } else console.error('No release for this push')
  } else throw new Error('usage: release-version.mjs check | prepare [auto|patch|minor|major]')
}
