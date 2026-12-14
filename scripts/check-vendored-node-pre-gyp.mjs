#!/usr/bin/env node
/**
 * Verifies that the committed `patches/mapbox-node-pre-gyp-2.0.4.tgz`
 * is exactly a fresh `npm pack` of the vendored source in
 * `patches/node-pre-gyp/`.
 *
 * The tarball is what npm installs (root `file:` devDependency — see
 * `patches/README.md`); the directory is its human-auditable source.
 * Without this check the two can silently drift apart: edits to the
 * source would not reach installs, or the tarball could be replaced
 * without a corresponding source change. The lockfile integrity hash
 * is checked against the tarball too: `npm install` does not rehash a
 * `file:` tarball whose path is unchanged, and `npm ci` does not
 * verify it, so a repack without a lock refresh would otherwise pass
 * silently. Regenerate with:
 *
 *   npm pack ./patches/node-pre-gyp --pack-destination patches
 *
 * then delete the `node_modules/@mapbox/node-pre-gyp` entry from
 * `package-lock.json`, run `npm install` to re-resolve it (fresh
 * integrity hash), and commit tarball + lockfile together.
 */
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, relative } from 'node:path';
import { fileURLToPath } from 'node:url';
import { extract } from 'tar';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const committed = join(root, 'patches', 'mapbox-node-pre-gyp-2.0.4.tgz');
const tmp = mkdtempSync(join(tmpdir(), 'vendored-node-pre-gyp-'));

function listFiles(dir, base = dir, out = []) {
  for (const name of readdirSync(dir)) {
    const path = join(dir, name);
    if (statSync(path).isDirectory()) listFiles(path, base, out);
    else out.push(relative(base, path));
  }
  return out.sort();
}

try {
  mkdirSync(join(tmp, 'packed'), { recursive: true });
  execFileSync('npm', ['pack', './patches/node-pre-gyp', '--pack-destination', join(tmp, 'packed')], {
    cwd: root,
    stdio: 'pipe',
    shell: process.platform === 'win32',
  });
  const fresh = readdirSync(join(tmp, 'packed')).find((n) => n.endsWith('.tgz'));
  if (!fresh) throw new Error('npm pack produced no tarball');

  for (const [archive, dest] of [
    [committed, join(tmp, 'committed')],
    [join(tmp, 'packed', fresh), join(tmp, 'fresh')],
  ]) {
    mkdirSync(dest, { recursive: true });
    await extract({ file: archive, cwd: dest });
  }

  const tree = (sub) => listFiles(join(tmp, sub, 'package'));
  const committedFiles = tree('committed');
  const freshFiles = tree('fresh');
  const failures = [];

  for (const file of new Set([...committedFiles, ...freshFiles])) {
    if (!committedFiles.includes(file)) failures.push(`${file}: missing from committed tarball`);
    else if (!freshFiles.includes(file)) failures.push(`${file}: missing from vendored source pack`);
    else if (
      !readFileSync(join(tmp, 'committed', 'package', file)).equals(
        readFileSync(join(tmp, 'fresh', 'package', file)),
      )
    ) {
      failures.push(`${file}: content differs`);
    }
  }

  const lock = JSON.parse(readFileSync(join(root, 'package-lock.json'), 'utf8'));
  const lockedIntegrity = lock.packages?.['node_modules/@mapbox/node-pre-gyp']?.integrity;
  const actualIntegrity = `sha512-${createHash('sha512').update(readFileSync(committed)).digest('base64')}`;
  if (lockedIntegrity !== actualIntegrity) {
    failures.push(
      `package-lock.json: node-pre-gyp integrity ${lockedIntegrity ?? '(missing)'} does not match committed tarball ${actualIntegrity}`,
    );
  }

  if (failures.length > 0) {
    console.error('vendored node-pre-gyp tarball drift detected:');
    for (const failure of failures) console.error(`  - ${failure}`);
    console.error(
      'Regenerate: npm pack ./patches/node-pre-gyp --pack-destination patches, refresh the lock entry (see header), commit both',
    );
    process.exit(1);
  }

  console.log(`vendored node-pre-gyp OK (tarball matches patches/node-pre-gyp, ${committedFiles.length} files)`);
} finally {
  rmSync(tmp, { recursive: true, force: true });
}
