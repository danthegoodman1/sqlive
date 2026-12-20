import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { cpSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { fileURLToPath } from 'node:url'
import { checkVersions, nextVersion, prepare } from './release-version.mjs'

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
function fixture(t) {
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
  const version = JSON.parse(readFileSync(join(node, 'package.json'), 'utf8')).version
  writeFileSync(join(root, 'Cargo.toml'), `[workspace]
resolver = "3"
members = ["crates/*"]
[workspace.package]
version = "${version}"
`)
  commit('Initial release')
  git('tag', `node-v${version}`)
  return { root, git, commit, version }
}

test('a merged marker bumps all manifests once and retries use the tested parent', (t) => {
  const { root, git, commit, version } = fixture(t)
  commit('feat: add an API #minor')
  const source = commit('Merge pull request')
  const next = nextVersion(version, '', 'minor')
  const plan = { version: next, source }
  assert.deepEqual(prepare('', root), plan)
  assert.equal(checkVersions(root), next)
  const lock = readFileSync(join(root, 'Cargo.lock'), 'utf8')
  for (const name of ['sqlive-rs', 'sqlive-node']) {
    assert.ok(lock.includes(`name = "${name}"\nversion = "${next}"`))
  }

  const release = commit(`chore(release): ${next} [skip release]`)
  assert.equal(prepare('', root), undefined) // bot push
  assert.deepEqual(prepare('auto', root), plan) // manual retry
  git('checkout', '-q', '--detach', source)
  assert.deepEqual(prepare('', root), plan) // rerun of the original build
  assert.equal(git('rev-parse', 'HEAD'), release)
  assert.equal(git('status', '--porcelain'), '')

  commit('fix: another change')
  assert.equal(prepare('', root).version, nextVersion(next, ''))
})

test('late runs and opt-outs skip, and manual dispatch can release a skipped push', (t) => {
  const { root, git, commit, version } = fixture(t)
  const old = commit('Earlier push')
  const source = commit('Maintenance [skip release]')
  assert.equal(prepare('', root), undefined)
  git('checkout', '-q', '--detach', old)
  assert.equal(prepare('', root), undefined)
  assert.equal(git('status', '--porcelain'), '')
  git('checkout', '-q', '--detach', source)
  assert.deepEqual(prepare('major', root), { source, version: nextVersion(version, '', 'major') })
})

test('drift between Cargo and npm stops a release', (t) => {
  const { root } = fixture(t)
  writeFileSync(join(root, 'crates/live/Cargo.toml'), '[package]\nversion = "1.0.0"\n')
  assert.throws(() => checkVersions(root), /inherit/)
  writeFileSync(join(root, 'Cargo.toml'), '[workspace.package]\nversion = "999.0.0"\n')
  assert.throws(() => checkVersions(root), /disagree/)
})
