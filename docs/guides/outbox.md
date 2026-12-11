# Transactional outbox — operating contract

This guide defines the **operating contract** for the SQLite transactional
outbox (`packages/infra/src/outbox.ts`, composed in `apps/web`): what is
guaranteed, what the caller must provide, capacity/ownership rules, and
backup/restore semantics. The contract is deliberately local-scope: this is
a single-node SQLite reference implementation, not a distributed queue.

## The same-connection invariant (checked, not just documented)

Domain writes and outbox writes are atomic **only** when both stores share
one `DatabaseSync` connection and its transaction:

```ts
const db = new DatabaseSync(path);
const orderStore = new OrderStore(db);
const outboxStore = new OutboxStore(db); // SAME connection
orderStore.createOrderWithOutbox(order, payment, outboxStore);
```

`createOrderWithOutbox` enforces this at runtime:

- An `OutboxStore` built over a *different* connection is rejected before
  `BEGIN` — nothing is written anywhere (a weaker "two-phase" illusion of
  atomicity across connections is exactly the bug this prevents).
- Calling inside an already-open transaction on that connection is rejected
  (no implicit nesting/savepoints).

Two connections to the same *file* are also not atomic with each other:
each sees only its own transaction boundaries. There is no supported mode
for that; `WAL` + `busy_timeout` only make concurrent *reads/one-writer*
interleavings safe, they do not create cross-connection atomicity.

## Relay ownership

- **Exactly one relay per (store, broker) pair.** `OutboxRelay` has no
  leasing/heartbeat: two relays polling the same store can both select the
  same pending rows and double-publish (at-least-once tolerates this for
  idempotent consumers, but it wastes broker writes and defeats attempt
  accounting). Run one relay process per outbox database.
- Sequential `runOnce()` calls on a second relay instance are safe (the
  first marks rows published); concurrent relay processes are the
  unsupported case.
- The relay never discards an accepted pending row: rows leave the pending
  set only by being marked published, by the retention purge (published
  rows only, opt-in), or by quarantine (below).

## Capacity & admission

- **Storage capacity is the disk's.** There is no schema-level row cap and
  no admission rejection: `insertPending` succeeds while the file accepts
  writes. Backpressure is the caller's responsibility — monitor
  `countPending()` and oldest-pending age, and alert before the disk does.
- **Disk exhaustion** surfaces as a write error inside the caller's
  transaction (the whole order + outbox write rolls back; the web API
  returns 500). Accepted-then-lost events cannot happen silently: either
  the transaction commits (all rows present) or it does not.
- **Broker outage (transactional mode, the default)**: `beginTransaction`
  failures charge **no** attempts — rows stay pending and eligible; the
  queue drains when the broker returns. (In `transactional: false` mode,
  send failures *do* charge attempts; a long outage can therefore
  quarantine healthy rows — that mode trades durability for simplicity and
  is not the recommended production posture.)
- **Poison rows**: publish-stage failures (oversized, unauthorized topic,
  schema validation via the relay's `validateEvent` boundary) back off
  exponentially and quarantine into `peekFailed()` after
  `maxPublishAttempts` (default 5) so they cannot starve healthy rows.
  Quarantined rows are never auto-deleted; inspect and repair manually,
  then they can be re-driven by clearing `failed_at` (manual SQL).

## Backup & restore

- **Back up by copying the database file while the writer is stopped**
  (or checkpoint first: `PRAGMA wal_checkpoint(TRUNCATE)` then copy the
  `.db` file; copying only the `.db` while WAL has uncheckpointed frames
  loses them).
- **Restore = replace the file and restart.** Semantics on restart:
  - rows marked published before the snapshot stay published (not resent);
  - rows pending (or acked-by-broker-but-unmarked) at snapshot time are
    (re)published — **at-least-once**: duplicates are expected and safe
    *only* where consumers deduplicate;
  - `eventId`/`orderId` identities are stored in the rows and are stable
    across backup/restore — consumer dedupe by `eventId` keeps working
    for events the consumer already recorded;
  - the in-memory idempotency filter itself does **not** survive process
    restart: cross-restart deduplication requires the durable store
    contract (`IdempotencyStore` over SQLite/Redis — see
    `packages/infra/src/idempotency.ts`) or a downstream unique constraint.
- **No exactly-once claim anywhere in this design**: crash windows between
  broker commit and SQLite mark (and restore replays) can always produce
  duplicates; consumers must be idempotent on `eventId`.

## Explicitly unsupported

- Multiple relay processes/instances sharing one outbox store.
- Sharing one SQLite file across hosts/containers concurrently (network
  filesystems included).
- Exactly-once delivery, distributed leasing, or treating this file as a
  general-purpose queue with competing consumers.
- Automatic destructive cleanup: retention purge (`purgePublished`) only
  ever removes *published* rows older than the configured cutoff, and only
  when the operator opts in (`publishedRetentionMs`).

## Verification evidence

- Same-connection misuse, nested-transaction rejection, closed-store
  atomicity, and snapshot-restore identity stability are covered in
  `apps/web/test/order-store.test.ts`.
- Relay/quarantine/retention behavior: `packages/infra/test/outbox.test.ts`
  and `outbox-transaction-recovery.test.ts`.
- The reuse-vs-own-relay decision criteria (including these operating
  assumptions) live in `docs/adr/0005-consumer-deferred-with-criteria.md`.
