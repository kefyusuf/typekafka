#!/usr/bin/env node
/**
 * CI security gate over `npm audit` findings.
 *
 * Fails (exit 1) when any high/critical vulnerability is present. There is
 * deliberately no allowlist.
 *
 * The one historical exception — `tar` advisories fixed only in tar 8,
 * which broke @mapbox/node-pre-gyp@2's stream-based extraction used by
 * @confluentinc/kafka-javascript's install script — is fixed at the
 * root instead of waived: the whole tree runs tar 8 (root devDependency
 * + `overrides: { "tar": "$tar" }`), and node-pre-gyp is shadowed by a
 * vendored copy patched to the tar 8 API (`patches/node-pre-gyp/`,
 * packed to `patches/mapbox-node-pre-gyp-2.0.4.tgz` and installed via
 * a root `file:` devDependency — see `patches/README.md`). That patch
 * is the upstream port (mapbox/node-pre-gyp#1032, merged 2026-12-08,
 * fixes #1031/#1033); upstream has not published a tar-8-compatible
 * release yet. Remove `patches/` and the shadow dependency when a
 * fixed node-pre-gyp release ships, and bump to it in the same change.
 *
 * Moderate findings in the dev-only testcontainers chain
 * (glob/minimatch/archiver) do not fail the gate; they are tracked via
 * Dependabot alerts and do not ship in runtime images.
 */
import { execFileSync } from 'node:child_process';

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

for (const [name, vuln] of Object.entries(vulnerabilities)) {
  if (vuln.severity !== 'high' && vuln.severity !== 'critical') continue;
  failures.push(`${name} (${vuln.severity}): ${vuln.range ?? 'unknown range'}`);
}

if (failures.length > 0) {
  console.error('audit-gate FAILED on high/critical vulnerabilities:');
  for (const failure of failures) console.error(`  - ${failure}`);
  process.exit(1);
}

console.log('audit-gate OK (no high/critical vulnerabilities)');
