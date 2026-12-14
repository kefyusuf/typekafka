# Patched `@mapbox/node-pre-gyp` (vendored)

Two committed artifacts, from one source:

- `node-pre-gyp/` — vendored source: a copy of the published
  `@mapbox/node-pre-gyp@2.0.3` package (registry tarball, minus
  upstream's `.github/` configs) with the tar 8 API port applied.
- `mapbox-node-pre-gyp-2.0.4.tgz` — `npm pack` of that directory. This
  is what npm installs, via the root `package.json`:

```json
"devDependencies": { "@mapbox/node-pre-gyp": "file:./patches/mapbox-node-pre-gyp-2.0.4.tgz" }
```

npm extracts it like a registry tarball to
`node_modules/@mapbox/node-pre-gyp` (single copy, version 2.0.4
satisfies kafka-javascript's `^2.0.3`, nothing nests its own), records
its integrity hash in the lockfile, and links its `node-pre-gyp` bin
before any install script runs.

`scripts/check-vendored-node-pre-gyp.mjs` (run in CI) verifies the
tarball is exactly a fresh pack of the vendored source and that the
lockfile integrity hash matches the tarball, so the three cannot
drift apart. After editing anything under `node-pre-gyp/`:

```sh
npm pack ./patches/node-pre-gyp --pack-destination patches
# delete the node_modules/@mapbox/node-pre-gyp entry from package-lock.json
npm install   # re-resolve just that entry: fresh integrity hash
```

(`npm install` alone does not rehash a `file:` tarball whose path is
unchanged, and `npm ci` does not verify the hash — both verified
empirically; the CI check is what catches a stale lock.)

## Why

`@confluentinc/kafka-javascript` downloads its prebuilt native binary
through node-pre-gyp's install script. tar 8 removed the Node.js stream
API node-pre-gyp@2 was written against, so with tar 8 in the tree the
install fails (`dest.on is not a function` / `extract needs input or
file`). tar 7.x has no fix for the tar advisories (17 GHSA entries at
the time of writing), so staying on tar 7 is not an option we accept.

## Deviations from the published 2.0.3

The upstream tar-8 port — mapbox/node-pre-gyp#1032 ("Support tar 8",
merged 2026-12-08, fixes #1031/#1033), which upstream has not yet
published to npm — plus two one-line CodeQL fixes in the vendored code
(last two bullets):

- `lib/install.js`: pass the download/local stream as `input` to
  `tar.extract()` and settle on its promise (creating the target
  directory first, as tar 8 expects it to exist); `onentry` → `onEntry`.
  This also fixes the resolve-before-flush race from #1009: completion
  is now reported when extraction finishes, not when the download
  stream ends.
- `lib/package.js`: `tar.create()` promise instead of a callback.
- `lib/testpackage.js`: `onentry` → `onEntry`.
- `lib/install.js` (`place_binary`): `uri.replace(...)` →
  `uri.replaceAll(...)` — with a string pattern, `replace` only
  encodes the first `+` in the download URI (CodeQL alert on the
  vendored code; every occurrence needs encoding).
- `lib/testbinary.js`: the `--eval` snippet now embeds the module
  path via `JSON.stringify(...)` instead of upstream's
  `replace(/'/g, '\'')` — upstream's replacement value is a bare `'`,
  so its escape was a no-op (CodeQL alert) and a module path
  containing `'` or `\` produced invalid eval code. JSON quoting
  escapes both correctly; paths without either (every realistic
  consumer) are unaffected.
- `package.json`: `version` 2.0.3 → 2.0.4 (local patched release;
  still satisfies kafka-javascript's `^2.0.3`), `tar` `^7.4.0` →
  `^8.0.2`, `engines.node` `>=18` → `>=22` (tar 8's floor),
  `repository.url` `git://` → `git+https://` (packaging), and the
  upstream-only `devDependencies`/`scripts`/`nyc`/`overrides` blocks
  dropped (a packed install resolves the vendored manifest in full,
  and upstream's dev toolchain is not installable from the registry
  anymore — it is not needed to run the installer).

## Why a tarball vendoring, not patch-package / override / dir symlink

All three alternatives were tried and fail on a clean `npm ci`
(verified empirically, hosts and Docker):

- `patch-package` from root `postinstall`: npm runs dependency install
  scripts *before* the root postinstall, and the consumer of
  node-pre-gyp is exactly such a script (kafka-javascript's
  `node-pre-gyp install`) — the patch lands too late.
- npm `overrides` with a `file:` spec: not honored; the registry copy
  is kept.
- `file:` to the vendored *directory*: installed as a link, and npm
  links linked packages' bins only after install scripts have run —
  kafka-javascript's script then fails with `node-pre-gyp: not found`.

A tarball `file:` dependency is extracted and bin-linked in the same
fetch phase as a registry package, which is what the install-time
consumer needs. The Dockerfiles copy `patches/` into the build stage
before `npm ci` because the tarball must exist at install time.
`.gitattributes` pins the vendor tree to LF: its `bin/node-pre-gyp`
shebang must survive a Windows checkout into a Linux build.

## Removal condition

When upstream publishes a node-pre-gyp release that depends on tar 8:
delete `patches/` (source + tarball), drop the root devDependency
(and the CI drift-check step + script), bump to the published
release, and verify a clean `npm ci` still installs the Confluent
prebuilt binary (native binding loads). Until then, recheck upstream
releases whenever kafka-javascript is bumped.
