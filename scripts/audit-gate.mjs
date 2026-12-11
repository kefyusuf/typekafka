#!/usr/bin/env node
/**
 * CI security gate over `npm audit` findings.
 *
 * Fails (exit 1) when any high/critical vulnerability is present EXCEPT
 * allowlisted packages with a documented reason. Currently allowlisted:
 *
 * - `tar` (high): advisories are fixed only in tar 8.x, which breaks
 *   @mapbox/node-pre-gyp@2.0.3's extraction API (`dest.on is not a
 *   function`) used by @confluentinc/kafka-javascript's install script.
 *   tar is pinned to the latest 7.x (7.5.24) via the root devDependency
 *   + `overrides: { "tar": "$tar" }`, and is exercised only at install
 *   time to extract the official prebuilt binary — never at runtime.
 *   Revisit when node-pre-gyp ships tar-8-compatible extraction (or
 *   kafka-javascript drops node-pre-gyp).
 *
 * Moderate findings in the dev-only testcontainers chain
 * (glob/minimatch/archiver) do not fail the gate; they are tracked via
 * Dependabot alerts and do not ship in runtime images.
 */
import { execFileSync } from 'node:child_process';

const TAR_REASON =
  'flagged only via vulnerable tar (build-time install extraction); see script header';
const ALLOWLIST = new Map([
  [
    'tar',
    'build-time only via node-pre-gyp; fixed only in tar 8 which breaks node-pre-gyp@2 extraction (see script header)',
  ],
  ['@confluentinc/kafka-javascript', TAR_REASON],
  ['@mapbox/node-pre-gyp', TAR_REASON],
]);

let output;
try {
  // shell:true so `npm` resolves to npm.cmd on Windows as well as the
  // npm binary on POSIX CI runners.
  output = execFileSync('npm', ['audit', '--json'], {
    encoding: 'utf8',
    shell: process.platform === 'win32',
  });
} catch (error) {
  // npm audit exits non-zero when vulnerabilities exist; stdout still has JSON.
  output = error.stdout?.toString() ?? '';
}

let report;
try {
  report = JSON.parse(output);
} catch {
  console.error('audit-gate: could not parse npm audit JSON output');
  process.exit(1);
}

const vulnerabilities = report.vulnerabilities ?? {};
const failures = [];
const allowed = [];

for (const [name, vuln] of Object.entries(vulnerabilities)) {
  if (vuln.severity !== 'high' && vuln.severity !== 'critical') continue;
  if (ALLOWLIST.has(name)) {
    allowed.push(`${name} (${vuln.severity}): ${ALLOWLIST.get(name)}`);
  } else {
    failures.push(`${name} (${vuln.severity}): ${vuln.range ?? 'unknown range'}`);
  }
}

for (const line of allowed) console.warn(`audit-gate ALLOWLISTED: ${line}`);

if (failures.length > 0) {
  console.error('audit-gate FAILED on high/critical vulnerabilities:');
  for (const failure of failures) console.error(`  - ${failure}`);
  process.exit(1);
}

console.log('audit-gate OK (no non-allowlisted high/critical vulnerabilities)');
