#!/usr/bin/env node
/**
 * Verifies that every `allowScripts` entry in package.json still matches
 * the version in package-lock.json.
 *
 * `allowScripts` is the repo's install-script policy record (which native
 * install scripts are sanctioned). Native `npm ci` does not enforce it,
 * but drift between the list and the lockfile silently invalidates the
 * record — this check fails CI when a bumped dependency's version no
 * longer matches its allowlisted entry.
 */
import { readFileSync } from 'node:fs';

const manifest = JSON.parse(readFileSync('package.json', 'utf8'));
const lock = JSON.parse(readFileSync('package-lock.json', 'utf8'));

const allowScripts = manifest.allowScripts ?? {};
const failures = [];

for (const key of Object.keys(allowScripts)) {
  const at = key.lastIndexOf('@');
  const name = key.slice(0, at);
  const expected = key.slice(at + 1);
  // Exact root location first, then any nested copy (e.g. tsx's esbuild).
  const locked =
    lock.packages?.[`node_modules/${name}`]?.version ??
    Object.entries(lock.packages ?? {}).find(
      ([path]) => path.endsWith(`/node_modules/${name}`),
    )?.[1]?.version;
  if (locked === undefined) {
    failures.push(`${key}: not present in package-lock.json`);
  } else if (locked !== expected) {
    failures.push(`${key}: lockfile has ${name}@${locked} (allowScripts out of sync)`);
  }
}

if (failures.length > 0) {
  console.error('allowScripts drift detected:');
  for (const failure of failures) console.error(`  - ${failure}`);
  console.error('Update the allowScripts versions in package.json to match package-lock.json.');
  process.exit(1);
}

console.log(`allowScripts OK (${Object.keys(allowScripts).length} entries match the lockfile)`);
