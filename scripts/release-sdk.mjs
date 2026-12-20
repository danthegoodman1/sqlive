import { execFileSync } from 'node:child_process'
import { readFileSync, writeFileSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'
import { published, publishPackages } from '../crates/node/scripts/release.mjs'

const repo = fileURLToPath(new URL('..', import.meta.url))
export const sdk = ['protocol', 'client', 'server']
const protocol = '@danthegoodman/sqlive-protocol'
const read = path => JSON.parse(readFileSync(path, 'utf8'))
const write = (path, value) => writeFileSync(path, JSON.stringify(value, null, 2) + '\n')

export function sdkVersions(root) {
  const dir = join(root, 'packages')
  const lock = read(join(dir, 'package-lock.json'))
  const versions = {}
  for (const name of sdk) {
    const pkg = read(join(dir, name, 'package.json'))
    const entry = lock.packages[name]
    if (pkg.name !== '@danthegoodman/sqlive-' + name || pkg.name !== entry.name ||
        !/^\d+\.\d+\.\d+$/.test(pkg.version) || pkg.version !== entry.version) {
      throw new Error(`Check the ${name} manifest and package-lock.json`)
    }
    if (name !== 'protocol' && (pkg.dependencies[protocol] !== '^' + versions.protocol ||
        entry.dependencies[protocol] !== pkg.dependencies[protocol])) {
      throw new Error(`${name} must use the workspace protocol version`)
    }
    versions[name] = pkg.version
  }
  return versions
}

export function setSdkVersions(versions, root) {
  const dir = join(root, 'packages')
  const lockPath = join(dir, 'package-lock.json')
  const lock = read(lockPath)
  // The workspace uses the local binding for integration tests.
  if (versions.node) lock.packages['../crates/node'].version = versions.node
  for (const name of sdk) {
    if (!versions[name]) continue
    const path = join(dir, name, 'package.json')
    const pkg = read(path)
    const entry = lock.packages[name]
    entry.version = pkg.version = versions[name]
    if (name !== 'protocol' && versions.protocol) {
      entry.dependencies[protocol] = pkg.dependencies[protocol] = '^' + versions.protocol
    }
    write(path, pkg)
  }
  write(lockPath, lock)
}

function licenses() {
  const text = ['LICENSE-MIT', 'LICENSE-APACHE'].map(name => readFileSync(join(repo, name), 'utf8')).join('\n')
  for (const name of sdk) writeFileSync(join(repo, 'packages', name, 'LICENSE'), text)
}

// npm requires a package to exist before it can trust a workflow. This is
// an explicit, one-time maintainer operation after the first SDK merge.
async function bootstrap(dryRun) {
  const git = (...args) => execFileSync('git', args, { cwd: repo, encoding: 'utf8' }).trim()
  const run = (...args) => execFileSync('npm', args, { cwd: join(repo, 'packages'), stdio: 'inherit' })
  const tag = 'sdk-v0.1.0'
  if (!dryRun) git('fetch', 'origin', 'main', '--tags')
  if (Object.values(sdkVersions(repo)).some(v => v !== '0.1.0') || git('tag', '--list', tag)) {
    throw new Error('Bootstrap applies only to the first SDK release')
  }
  if (!dryRun) {
    if (git('rev-parse', 'HEAD') !== git('rev-parse', 'origin/main') || git('status', '--porcelain')) {
      throw new Error('Publish from a clean checkout of the tip of main')
    }
    run('whoami')
  }
  run('test')
  publishPackages(sdk.map(name => join(repo, 'packages', name)), { dryRun, provenance: false })
  if (dryRun) return
  const repository = 'danthegoodman1/sqlive'
  for (const part of sdk) {
    const name = '@danthegoodman/sqlive-' + part
    const deadline = Date.now() + 5 * 60_000
    while (!published(name, '0.1.0')) {
      if (Date.now() > deadline) throw new Error(`Waiting for ${name} on npm. Retry bootstrap once visible.`)
      await sleep(10_000)
    }
    const existing = execFileSync('npm', ['trust', 'list', name, '--json'], { encoding: 'utf8' }).trim()
    if (existing) {
      const trust = JSON.parse(existing)
      if (trust.type !== 'github' || trust.repository !== repository || trust.file !== 'release.yml' ||
          trust.environment || !trust.permissions?.includes('createPackage')) {
        throw new Error(`Check existing trusted publisher for ${name}`)
      }
      continue
    }
    run('trust', 'github', name, '--repo', repository, '--file', 'release.yml', '--allow-publish')
  }
  git('push', 'origin', 'HEAD:refs/tags/' + tag)
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const [command, arg] = process.argv.slice(2)
  if (command === 'licenses') licenses()
  else if (command === 'bootstrap') await bootstrap(arg !== '--publish')
  else if (command === 'publish') {
    const versions = sdkVersions(repo)
    const selected = sdk.filter(name => arg.split(' ').includes(name + '@' + versions[name]))
    if (!selected.length) throw new Error('No matching SDK versions')
    publishPackages(selected.map(name => join(repo, 'packages', name)))
  } else throw new Error('Expected licenses, bootstrap or publish')
}
