# Qualification status & evidence matrix

This document separates five claims that are often conflated:

1. **Implemented** — the code exists and is wired into the apps.
2. **Unit-tested** — in-memory/mocked tests exercise it (`npm test`).
3. **Real-Kafka verified** — exercised against a real broker via Docker.
4. **Package-installable** — a fresh consumer can install the packed tarballs
   and use the public API (`examples/hello-roundtrip`, CI `examples` job).
5. **Production-qualified** — an independent external consumer runs it under
   real operating conditions. **No capability in this repo has this.**
   Green CI and feature presence do not imply it.

## Revision binding

| Item | Value |
|---|---|
| Matrix revision | `main` @ `a1a4ce5` (2027-01-02, CI run `53220830179`) |
| Evidence date | 2027-01-02 |
| Unit suite at this revision | 303 tests / 38 files, plus coverage gate (88% statements) |
| Integration suite at this revision | 3 Docker-gated tests vs compose-parity `apache/kafka:3.7.0` |
| Security alerts at this revision | Dependabot 0 open · CodeQL 0 open · Secret scanning 0 open (`npm audit`: 0 critical, 0 high, no allowlist — tar 8 throughout via vendored `node-pre-gyp`) |
| Scope status | **Reference implementation only** (see ADR-0005). No external production consumer exists; no production qualification is claimed or implied. |

Historical results (earlier counts in ADRs/README history) are preserved as
dated snapshots; they are not current evidence. Re-run the gate below
before citing this matrix for any reuse decision.

## Capability / evidence matrix

Legend: ✅ verified at this revision · ◐ partial (see note) · — no evidence

| Capability | Implemented | Unit (mock/in-memory) | Real Kafka (Docker) | Package install | External use | Production qualified |
|---|---|---|---|---|---|---|
| Broker port + in-memory driver (`IMessageBroker`) | ✅ | ✅ `in-memory.test.ts`, `codec.test.ts` | n/a (is the fake) | ✅ hello-roundtrip | — | — |
| Confluent produce/consume (manual commit, cooperative-sticky, BigInt offsets) | ✅ | ✅ mocked driver (`confluent.test.ts`) | ✅ integration suite (happy path) | ✅ via apps' peer deps | — | — |
| Transactions + transactional outbox relay (at-least-once, `read_committed`) | ✅ | ✅ outbox recovery suites; verified-then-marked ordering | ◐ happy/DLQ/restart integration; full TX abort/retry paths are unit-level | ◐ via web app image | — | — |
| Schema Registry Avro codec (pinned writer schema id, tombstones, reader defaults) | ✅ | ✅ `avro.test.ts` incl. v1→v2 defaults + boundary round-trips | ◐ codec logic vs MockClient; live-registry round-trip via compose profile spot-checks | ◐ subpath loads without SR client for JSON users | — | — |
| Consumer pipeline parse → retry → tier → DLQ → commit | ✅ | ✅ pipeline + DLQ-failure suites | ✅ integration (happy + DLQ paths) | ✅ via consumer image | — | — |
| Tiered retry topics (`orders.retry.2s/.10s/.60s`) | ✅ | ✅ scheduler + runner suites | ✅ live probe: 2s → 10s escalation observed on kafka-b mirror + base stack | — (driver-level) | — | — |
| DLQ enrichment (true origin topic, headers, stack/cause, group) | ✅ | ✅ `dlq.test.ts` | ◐ via integration DLQ path | — | — | — |
| Idempotent consumption | ◐ async store contract + in-memory reference impl | ✅ scoped claims, TTL, atomicity suite | ◐ in-memory filter only; **restart loses dedupe memory** (durable store not implemented) | ◐ interface ships; durable adapters are consumer-supplied | — | — |
| Customer-view compacted read model (ephemeral replay, `/readyz`) | ✅ | ✅ change-handler + server suites | ✅ live restart-replay verified in Docker (state rebuilt, was lost pre-fix) | ✅ via image | — | — |
| Web UI + SSE flow tracker | ✅ | ✅ server/SSE-hub/contrast suites | ◐ compose smoke (headers, streaming); no browser E2E | ✅ via web image | — | — |
| Observability (manual OTel spans, Prometheus, Grafana) | ✅ | ✅ span/propagation/metrics suites | ◐ profile boot verified (collector healthy, Prometheus scrape up, dashboard provisioned) | ◐ | — | — |
| Security profile (SASL_SSL, cert isolation, least-privilege ACLs) | ✅ | ◐ ACL provisioning logic is script-level | ✅ `scripts/verify-security.sh` end-to-end (denials proven) | — (compose-level) | — | — |
| MirrorMaker 2 replication (identity naming) | ✅ | ◐ config-level (no unit harness for MM2 itself) | ✅ live probe message replicated to kafka-b under original name | — (compose-level) | — | — |
| Packaging (subpath exports, optional peers) | ✅ | ✅ packed-tarball example builds in CI | n/a | ✅ fresh-install verified: in-memory consumer pulls **zero** `@confluentinc/*` | — (synthetic consumer only) | — |

Reading notes:

- "Real Kafka" evidence is Docker-local (single-node KRaft), not a managed
  cluster; claims are limited to what that exercises.
- Idempotency durability across restarts is **not** provided by the
  reference in-memory store. End-to-end exactly-once *effects* are never
  claimed anywhere in this repo (see ADR-0005 and the outbox contract).
- The synthetic consumer (`examples/hello-roundtrip`) is independently
  wired (own manifest, tarball install, in-memory driver) but is not an
  external production consumer and exercises no real broker.

## Audit-issue triage record (#44–#63)

Categories: **LS** local-reference safety · **DI** delivery/data integrity ·
**PQ** package-consumer qualification · **DP** demo/profile work.
Original severities are preserved in each issue's history; a closed issue
records the fixing PR as evidence, not a re-severity. All rows below are
Closed at this revision.

| Issue | Category | Disposition (fix PR) |
|---|---|---|
| #44 cert-volume secret leak + ACLs | LS | Closed (#74): certs-init broker-only volume, least-privilege ACLs, localhost ports, scoped `ui` principal |
| #45 compose profiles failed to boot | DP | Closed (#75): quorum, read_only, healthchecks, MM2 image, verify script |
| #46 web auth bypass + HTTP hardening | LS | Closed (#76): auth-before-static, HMAC credentials, OWASP headers, Zod ingress, pagination |
| #47 Avro tombstones + poison-pill loop | DI | Closed (#71): tombstone pass-through, deserialization-to-DLQ delivery, pinned writer schema |
| #48 outbox relay livelock / tx abort | DI | Closed (#72): no suppression set, `txCommitted` tracking, quarantine, tx serialization |
| #49 customer-view restart data loss | DI | Closed (#77): ephemeral-group replay, readiness gating, SQLite aggregate persistence |
| #50 adapter concurrency/parity | DI | Closed (#73): BigInt offsets, connect coalescing, FIFO pump, lifecycle |
| #51 retry requeue storms | DI | Closed (#78): tiered retry topics, single-consumer dispatch, scoped async idempotency |
| #52 shutdown order + config fail-fast | LS | Closed (#79): isolated LIFO drain (tracing last), strict env validation, consumer probes |
| #53 OTel/logging/metrics correctness | DP | Closed (#80): W3C propagation, SemConv spans, redaction, dashboard fixes |
| #54 SSE hub + UI/WCAG | DP | Closed (#81): bounded hub + replay, lifecycle fixes, AA contrast |
| #55 CI/supply-chain/Dockerfiles | PQ | Closed (#82): pinned actions, audit gate, layer-cached images, repo settings |
| #56 package architecture/domain | PQ | Closed (#88): optional peers + subpaths, domain invariants, barrel purity |
| #57 test rigor/typecheck/lint/coverage | PQ | Closed (#89): test-inclusive typecheck, type-aware ESLint, coverage gate, deterministic integration |
| #58 documentation drift | PQ | Closed (#90): guides/README/env/community files reconciled; link audit clean |
| #61 wire-contract numeric domain | DI | Closed (#91): int32/safe-money bounds, exact aggregates, relay validation boundary, compat fixture |
| #62 outbox operating contract | DI+PQ | Closed (#92): checked same-connection invariant, ownership/capacity/restore contract, ADR-0005 assessment |
| #63 this qualification gate | PQ | Closed (this change) |

Dependency order that was followed: integrity core (#47–#51) → security
(#44–#46) → consumer/observability/UI (#49/#51–#54) → qualification
(#55/#56/#57/#58) → contract qualification (#61/#62) → this gate (#63).

## Bounded release / consumer gate

Before *any* reuse recommendation, run this gate at an exact revision and
record SHA + CI run id + date next to the matrix revision line above.
**A skipped check is a failed gate, not a pass** (in particular the
integration suite must run, not skip).

1. **Pin**: record full commit SHA of the candidate revision.
2. **Build & static checks**: `npm ci && npm run build && npm run typecheck && npm run lint` — all clean.
3. **Unit + coverage**: `npm test` green (record exact count) and
   `npm run test:coverage` passes thresholds.
4. **Security gate**: `node scripts/audit-gate.mjs` passes with zero
   high/critical findings and no allowlist (tar 8 throughout the tree;
   node-pre-gyp carries the tar-8 port via `patches/` — see
   `scripts/audit-gate.mjs`). Negative control: an introduced
   high-severity advisory must fail this gate.
5. **Real-Kafka integration (required, Docker)**: `REQUIRE_DOCKER=true npm run test:integration`
   — 3/3 PASS, zero skips.
6. **Fresh package install**: clean `.pack`, `npm run pack:packages`, then
   in a *clean* directory install the tarballs and run the synthetic
   consumer (build + test + run). Negative control: an in-memory-only
   consumer's tree must contain no `@confluentinc/*` packages.
7. **Security profile (when claiming it)**: `scripts/verify-security.sh`
   exits 0 — including both denial probes failing closed.
8. **Negative controls for the delivery path**: invalid stored outbox
   payload quarantines without publishing (unit-covered); wrong-password
   and off-whitelist topic accesses are denied (step 7).

Outcome labels: **Reference** (current state) → **Package-candidate**
(gate fully green at a pinned revision) → **Production-qualified**
(requires a real external consumer + explicit owner approval; cannot be
granted by this repo's CI alone).

## ADR-0005 revisit — decision template (not a decision)

ADR-0005's deferral stands until a concrete consumer exists. When it does,
its ADR must answer, with evidence from that consumer's context:

1. **Datastore/commit boundary** — can domain + outbox writes share one
   local SQLite connection/transaction (the checked invariant), or does
   the consumer's datastore force its own relay (→ own-relay track)?
2. **Stable event identity** — are `eventId`s stable across the consumer's
   write/replay paths (outbox rows, backups, retries)?
3. **Side-effect idempotency atomicity** — is the consumer's effect +
   dedupe record committed atomically (durable `IdempotencyStore` or a
   unique constraint in the same transaction as the effect)? The
   in-memory reference filter does **not** satisfy this across restarts.
4. **Ordering** — partition-key ordering assumptions for aggregates.
5. **Retry/recovery** — tiered-retry + DLQ operating posture, poison-row
   handling, restore drills.
6. **Tenancy/operations** — single-host file scope, backup ownership,
   capacity/alerting on pending depth and oldest-pending age.

Permitted outcomes: **reuse** (criteria met), **own relay** (cite which
criterion failed), or **defer** (keep reference-only scope). Copying the
relay code remains forbidden. Until that decision exists, this repo stays
reference-only: no publication, no money-path integration, no production
claims.
