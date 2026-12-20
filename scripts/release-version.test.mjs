import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { cpSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { fileURLToPath } from 'node:url'
import { checkVersions, label, nextVersion, prepare } from './release-version.mjs'

test('automatic bumps follow commit markers and explicit overrides', () => {
  assert.equal(nextVersion('0.1.9', 'fix: handle errors'), '0.1.10')
  assert.equal(nextVersion('0.1.9', 'docs: explain `#major` and #minority'), '0.1.10')
  assert.equal(nextVersion('0.1.9', 'Merge branch\nfeat(db)!: change API'), '0.2.0')
  assert.equal(nextVersion('0.1.9', 'BREAKING CHANGE: incompatible'), '0.2.0')
  assert.equal(nextVersion('1.2.3', 'BREAKING-CHANGE: incompatible'), '2.0.0')
  assert.equal(nextVersion('1.2.3', 'feature #minor.'), '1.3.0')
  assert.equal(nextVersion('0.1.9', 'feature #minor\n#major'), '1.0.0')
  assert.equal(nextVersion('1.2.3', 'fix!: changes behavior', 'patch'), '1.2.4')
  assert.throws(() => nextVersion('1.2.3', '', 'other'), /Unknown release bump/)
  assert.throws(() => nextVersion('1.2.3-rc.1', ''), /stable release/)
})

// Use a real Git history and a dependency-free workspace. Cargo can update
// both local package versions without contacting a registry.
function fixture(t, bootstrapped = true) {
  const root = mkdtempSync(join(tmpdir(), 'sqlive-version-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))
  const git = (...args) => execFileSync('git', args, { cwd: root, encoding: 'utf8' }).trim()
  const commit = (message) => {
    git('add', '.')
    git('commit', '-q', '--allow-empty', '-m', message)
    git('update-ref', 'refs/remotes/origin/main', 'HEAD')
    return git('rev-parse', 'HEAD')
  }
  git('init', '-q', '-b', 'main')
  git('config', 'user.name', 'Release Test')
  git('config', 'user.email', 'test@example.com')
  git('config', 'commit.gpgsign', 'false')
  for (const [dir, name] of [['live', 'sqlive-rs'], ['node', 'sqlive-node']]) {
    const path = join(root, 'crates', dir)
    mkdirSync(join(path, 'src'), { recursive: true })
    writeFileSync(join(path, 'src/lib.rs'), '')
    writeFileSync(join(path, 'Cargo.toml'), `[package]\nname = "${name}"\nversion.workspace = true\nedition = "2024"\n`)
  }
  const node = fileURLToPath(new URL('../crates/node', import.meta.url))
  for (const file of ['package.json', 'package-lock.json', 'npm']) {
    cpSync(join(node, file), join(root, 'crates/node', file), { recursive: true })
  }
  const sdk = fileURLToPath(new URL('../packages', import.meta.url))
  for (const file of ['protocol/package.json', 'client/package.json', 'server/package.json', 'package-lock.json']) {
    cpSync(join(sdk, file), join(root, 'packages', file))
  }
  const version = JSON.parse(readFileSync(join(node, 'package.json'), 'utf8')).version
  writeFileSync(join(root, 'Cargo.toml'), `[workspace]
resolver = "3"
members = ["crates/*"]
[workspace.package]
version = "${version}"
`)
  execFileSync('cargo', ['generate-lockfile', '--offline'], { cwd: root })
  commit('Initial release')
  git('tag', `v${version}`)
  if (bootstrapped) git('tag', 'sdk-v0.1.0')
  function change(path, message, data = message) {
    const file = join(root, path)
    mkdirSync(join(file, '..'), { recursive: true })
    writeFileSync(file, data)
    return commit(message)
  }
  function release(versions) {
    const sha = commit(`chore(release): ${label(versions)} [skip release]`)
    for (const [name, version] of Object.entries(versions)) git('tag', `${name}-v${version}`)
    return sha
  }
  return { root, git, commit, change, release, version }
}

test('an engine change releases both products and retries reuse the committed selection', (t) => {
  const { root, git, commit, change, release, version } = fixture(t)
  change('crates/live/src/lib.rs', 'feat: add an API #minor')
  const source = commit('Merge pull request')
  const next = nextVersion(version, '', 'minor')
  const plan = { rust: next, node: next }
  assert.deepEqual(prepare('', root), plan)
  assert.equal(checkVersions(root).rust, next)
  assert.equal(checkVersions(root).node, next)
  const lock = readFileSync(join(root, 'Cargo.lock'), 'utf8')
  for (const name of ['sqlive-rs', 'sqlive-node']) {
    assert.ok(lock.includes(`name = "${name}"\nversion = "${next}"`))
  }

  const sha = release(plan)
  assert.equal(prepare('', root), undefined)
  assert.deepEqual(prepare('auto', root), plan)
  git('checkout', '-q', '--detach', source)
  assert.deepEqual(prepare('', root), plan)
  assert.equal(git('rev-parse', 'HEAD'), sha)
  assert.equal(git('status', '--porcelain'), '')
})

test('a binding change advances only npm, and later engine bumps start from separate tags', (t) => {
  const { root, change, release, version } = fixture(t)
  change('crates/node/index.d.ts', 'feat: types #minor')
  const node = nextVersion(version, '', 'minor')
  assert.deepEqual(prepare('', root), { node })
  assert.equal(checkVersions(root).rust, version)
  assert.equal(checkVersions(root).node, node)
  release({ node })
  change('crates/live/src/lib.rs', 'fix: read')
  assert.deepEqual(prepare('', root), { rust: nextVersion(version, ''), node: nextVersion(node, '') })
})

test('docs, examples, tests, CI, benchmarks and unrelated workspace dependencies do not publish', (t) => {
  const { root, change, git } = fixture(t)
  for (const path of ['README.md', 'crates/live/tests/read.rs', 'crates/node/test/app.mjs',
    'crates/node/bench/bench.mjs', 'examples/chat/app.ts', '.github/workflows/ci.yml']) {
    change(path, 'docs #major')
  }
  const lock = readFileSync(join(root, 'Cargo.lock'), 'utf8')
  change('Cargo.lock', 'change benchmark', lock + '\n[[package]]\nname = "bench"\nversion = "1.2.3"\n')
  assert.equal(prepare('', root), undefined)
  assert.equal(git('status', '--porcelain'), '')
})

test('a new node-only build dependency releases the addons without the Rust crate', (t) => {
  const { root, change, version } = fixture(t)
  const lock = readFileSync(join(root, 'Cargo.lock'), 'utf8')
  change('Cargo.lock', 'update napi', lock.replace('name = "sqlive-node"', 'name = "sqlive-node"\ndependencies = ["napi"]')
    + '\n[[package]]\nname = "napi"\nversion = "1.2.3"\n')
  assert.deepEqual(prepare('', root), { node: nextVersion(version, '') })
})

test('late runs skip, and manual dispatch can release an opted-out push', (t) => {
  const { root, git, change, version } = fixture(t)
  const old = change('crates/node/index.js', 'Earlier push')
  const source = change('crates/live/src/lib.rs', 'Maintenance [skip release]')
  assert.equal(prepare('', root), undefined)
  git('checkout', '-q', '--detach', old)
  assert.equal(prepare('', root), undefined)
  assert.equal(git('status', '--porcelain'), '')
  git('checkout', '-q', '--detach', source)
  const major = nextVersion(version, '', 'major')
  assert.deepEqual(prepare('major', root), { rust: major, node: major })
})

test('an opted-out change stays pending until the next push', (t) => {
  const { root, change, version } = fixture(t)
  change('crates/node/src/lib.rs', 'new binding [skip release]')
  assert.equal(prepare('', root), undefined)
  change('README.md', 'docs #major')
  assert.deepEqual(prepare('', root), { node: nextVersion(version, '') })
})

test('drift within a product stops a release', (t) => {
  const { root } = fixture(t)
  writeFileSync(join(root, 'crates/live/Cargo.toml'), '[package]\nversion = "1.0.0"\n')
  assert.throws(() => checkVersions(root), /inherit/)
})

test('SDK components advance independently and protocol changes update both dependents', t => {
  const { root, change, release } = fixture(t)
  const initial = checkVersions(root)
  const client = nextVersion(initial.client, '')
  change('packages/client/src/index.ts', 'fix: reconnect')
  assert.deepEqual(prepare('', root), { client })
  release({ client })
  const server = nextVersion(initial.server, '')
  change('packages/server/src/index.ts', 'fix: transaction')
  assert.deepEqual(prepare('', root), { server })
  release({ server })
  change('packages/test/types.ts', 'docs #major')
  assert.equal(prepare('', root), undefined)
  change('packages/protocol/src/index.ts', 'feat: new messages #minor')
  const expected = {
    protocol: nextVersion(initial.protocol, '', 'minor'),
    client: nextVersion(client, '', 'minor'),
    server: nextVersion(server, '', 'minor'),
  }
  assert.deepEqual(prepare('', root), expected)
  assert.deepEqual(checkVersions(root), { ...initial, ...expected })
  release(expected)
  assert.deepEqual(prepare('auto', root), expected)
})

test('before npm bootstrap, SDK changes cannot block or bump the existing packages', t => {
  const { root, change, version } = fixture(t, false)
  change('packages/server/src/index.ts', 'initial server')
  assert.equal(prepare('', root), undefined)
  change('crates/node/index.js', 'binding fix')
  assert.deepEqual(prepare('', root), { node: nextVersion(version, '') })
})
