import { DatabaseSync, type StatementSync } from 'node:sqlite';
import { context, propagation, trace } from '@opentelemetry/api';
import type {
  Disposer,
  IMessageBroker,
  MessageTransaction,
  ProduceResult,
} from '@typekafka/broker';
import type { AppLogger } from './logger.js';

export interface OutboxRow {
  id: number;
  topic: string;
  payload: unknown;
  key: string | null;
  createdAt: string;
  /** Publish-stage failure count so far (poison-row quarantine accounting). */
  attempts: number;
  /** W3C trace context captured at insert time (ADR-0001), when available. */
  traceparent: string | null;
  tracestate: string | null;
}

export interface OutboxInsert {
  topic: string;
  payload: unknown;
  key?: string | null;
  /**
   * Explicit W3C trace context to persist with the row. When omitted, the
   * active OpenTelemetry context at insert time is captured automatically
   * (this is the HTTP request span in the web app), so the trace survives
   * the asynchronous relay hop.
   */
  traceparent?: string | null;
  tracestate?: string | null;
}

export interface FailedOutboxRow {
  id: number;
  topic: string;
  rawPayload: string;
  key: string | null;
  createdAt: string;
  failedAt: string;
  attempts: number;
  lastError: string | null;
}

interface RawOutboxRow {
  id: number | bigint;
  topic: string;
  payload: string;
  key: string | null;
  created_at: string;
  attempts: number | bigint;
  traceparent: string | null;
  tracestate: string | null;
}

interface RawFailedOutboxRow extends RawOutboxRow {
  failed_at: string;
  last_error: string | null;
}

/** Columns added after the original schema; migrated in place on open. */
const OUTBOX_COLUMN_MIGRATIONS: Array<[name: string, definition: string]> = [
  ['failed_at', 'TEXT'],
  ['attempts', 'INTEGER NOT NULL DEFAULT 0'],
  ['next_attempt_at', 'TEXT'],
  ['last_error', 'TEXT'],
  ['traceparent', 'TEXT'],
  ['tracestate', 'TEXT'],
];

/**
 * SQLite-backed outbox table. `insertPending` is meant to be called inside the
 * same local transaction that writes the domain row, so the app gets atomic
 * write-then-publish semantics. Rows stay pending until the relay marks them
 * published; a row with an unparseable payload is quarantined (`failed_at`)
 * so it can never starve the healthy rows behind it, and stays inspectable
 * via `peekFailed` for manual re-processing. Publish-stage poison rows
 * (oversized messages, unauthorized topics, schema failures) are quarantined
 * the same way by the relay after `maxPublishAttempts` failures, with
 * exponential backoff between attempts (`next_attempt_at`).
 */
export class OutboxStore {
  /**
   * The connection this store writes through. Composition roots that pair
   * an OutboxStore with domain writes (e.g. OrderStore) MUST verify both
   * stores share this exact connection — atomicity across domain + outbox
   * rows exists only within one connection's transaction (see the outbox
   * operating contract in docs/guides/outbox.md).
   */
  get database(): DatabaseSync {
    return this.db;
  }

  private readonly insertStmt: StatementSync;
  private readonly peekStmt: StatementSync;
  private readonly countStmt: StatementSync;
  private readonly markFailedStmt: StatementSync;
  private readonly peekFailedStmt: StatementSync;
  private readonly attemptsStmt: StatementSync;
  private readonly recordFailureStmt: StatementSync;
  private readonly quarantineStmt: StatementSync;
  private readonly purgeStmt: StatementSync;

  constructor(private readonly db: DatabaseSync) {
    // WAL + busy_timeout: the relay and the HTTP write path share one SQLite
    // file; without them concurrent access surfaces as SQLITE_BUSY instead
    // of being waited out.
    db.exec('PRAGMA journal_mode = WAL');
    db.exec('PRAGMA busy_timeout = 5000');
    db.exec('PRAGMA synchronous = NORMAL');
    db.exec(`
      CREATE TABLE IF NOT EXISTS outbox (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        topic TEXT NOT NULL,
        payload TEXT NOT NULL,
        key TEXT,
        created_at TEXT NOT NULL,
        published_at TEXT,
        failed_at TEXT,
        attempts INTEGER NOT NULL DEFAULT 0,
        next_attempt_at TEXT,
        last_error TEXT,
        traceparent TEXT,
        tracestate TEXT
      );
    `);
    // Databases created before a column existed need it added in place;
    // CREATE TABLE IF NOT EXISTS does not touch them. This must run BEFORE
    // the partial index below, which references failed_at.
    const columns = db.prepare('PRAGMA table_info(outbox)').all() as Array<{ name: string }>;
    for (const [name, definition] of OUTBOX_COLUMN_MIGRATIONS) {
      if (!columns.some((c) => c.name === name)) {
        db.exec(`ALTER TABLE outbox ADD COLUMN ${name} ${definition}`);
      }
    }
    db.exec(`
      DROP INDEX IF EXISTS outbox_pending_idx;
      CREATE INDEX IF NOT EXISTS outbox_pending_idx
        ON outbox (id)
        WHERE published_at IS NULL AND failed_at IS NULL;
    `);
    this.insertStmt = db.prepare(
      'INSERT INTO outbox (topic, payload, key, created_at, traceparent, tracestate) VALUES (?, ?, ?, ?, ?, ?)',
    );
    this.peekStmt = db.prepare(
      `SELECT id, topic, payload, key, created_at, attempts, traceparent, tracestate
         FROM outbox
        WHERE published_at IS NULL
          AND failed_at IS NULL
          AND (next_attempt_at IS NULL OR next_attempt_at <= ?)
        ORDER BY id
        LIMIT ?`,
    );
    this.countStmt = db.prepare(
      'SELECT COUNT(*) AS c FROM outbox WHERE published_at IS NULL AND failed_at IS NULL',
    );
    this.markFailedStmt = db.prepare('UPDATE outbox SET failed_at = ? WHERE id = ?');
    this.peekFailedStmt = db.prepare(
      `SELECT id, topic, payload, key, created_at, failed_at, attempts, traceparent, tracestate, last_error
         FROM outbox WHERE failed_at IS NOT NULL ORDER BY id LIMIT ?`,
    );
    this.attemptsStmt = db.prepare('SELECT attempts FROM outbox WHERE id = ?');
    this.recordFailureStmt = db.prepare(
      'UPDATE outbox SET attempts = ?, last_error = ?, next_attempt_at = ? WHERE id = ?',
    );
    this.quarantineStmt = db.prepare(
      'UPDATE outbox SET failed_at = ?, attempts = ?, last_error = ?, next_attempt_at = NULL WHERE id = ?',
    );
    this.purgeStmt = db.prepare(
      'DELETE FROM outbox WHERE published_at IS NOT NULL AND published_at < ?',
    );
  }

  insertPending(insert: OutboxInsert): number {
    // Capture the active W3C trace context unless the caller pinned one, so
    // HTTP -> outbox -> Kafka trace continuity (ADR-0001) survives the relay
    // polling outside the request context. No active span = no headers.
    let traceparent = insert.traceparent ?? null;
    let tracestate = insert.tracestate ?? null;
    if (traceparent === null) {
      const carrier: Record<string, string> = {};
      propagation.inject(context.active(), carrier);
      traceparent = carrier['traceparent'] ?? null;
      tracestate = carrier['tracestate'] ?? null;
      if (traceparent === null) {
        // No propagator may be registered (plain @opentelemetry/api usage
        // without an SDK): fall back to formatting the active span context
        // directly, mirroring the broker's injectTraceContext format.
        const sc = trace.getActiveSpan()?.spanContext();
        if (sc && sc.traceId && sc.spanId) {
          traceparent = `00-${sc.traceId}-${sc.spanId}-${sc.traceFlags
            .toString(16)
            .padStart(2, '0')}`;
          tracestate = sc.traceState?.serialize() ?? null;
        }
      }
    }
    const result = this.insertStmt.run(
      insert.topic,
      JSON.stringify(insert.payload),
      insert.key ?? null,
      new Date().toISOString(),
      traceparent,
      tracestate,
    );
    return Number(result.lastInsertRowid);
  }

  peekPending(limit = 10): OutboxRow[] {
    const rows = this.peekStmt.all(new Date().toISOString(), limit) as unknown as RawOutboxRow[];
    const pending: OutboxRow[] = [];
    for (const row of rows) {
      let payload: unknown;
      try {
        payload = JSON.parse(row.payload);
      } catch {
        // Quarantine poison rows so a batch of them cannot starve the healthy
        // rows behind them; the raw payload stays available via peekFailed.
        this.markFailedStmt.run(new Date().toISOString(), row.id);
        continue;
      }
      pending.push({
        id: Number(row.id),
        topic: row.topic,
        payload,
        key: row.key,
        createdAt: row.created_at,
        attempts: Number(row.attempts),
        traceparent: row.traceparent,
        tracestate: row.tracestate,
      });
    }
    return pending;
  }

  peekFailed(limit = 10): FailedOutboxRow[] {
    const rows = this.peekFailedStmt.all(limit) as unknown as RawFailedOutboxRow[];
    return rows.map((row) => ({
      id: Number(row.id),
      topic: row.topic,
      rawPayload: row.payload,
      key: row.key,
      createdAt: row.created_at,
      failedAt: row.failed_at,
      attempts: Number(row.attempts),
      lastError: row.last_error,
    }));
  }

  markPublished(ids: number[]): void {
    if (ids.length === 0) return;
    const placeholders = ids.map(() => '?').join(', ');
    this.db
      .prepare(`UPDATE outbox SET published_at = ? WHERE id IN (${placeholders})`)
      .run(new Date().toISOString(), ...ids);
  }

  /**
   * Account for one failed publish attempt against a row. Increments the
   * attempt counter and either schedules the next try at `now + delayMs`
   * (backoff) or, once `maxAttempts` is reached, quarantines the row into
   * `peekFailed` so it can never block the healthy rows behind it.
   */
  recordPublishFailure(
    id: number,
    error: unknown,
    options: { maxAttempts: number; retryDelayMs: number },
  ): 'scheduled' | 'quarantined' {
    const current = this.attemptsStmt.get(id) as unknown as
      | { attempts: number | bigint }
      | undefined;
    const attempts = Number(current?.attempts ?? 0) + 1;
    const message = error instanceof Error ? error.message : String(error);
    if (attempts >= options.maxAttempts) {
      this.quarantineStmt.run(new Date().toISOString(), attempts, message, id);
      return 'quarantined';
    }
    const nextAttemptAt = new Date(Date.now() + options.retryDelayMs).toISOString();
    this.recordFailureStmt.run(attempts, message, nextAttemptAt, id);
    return 'scheduled';
  }

  /** Delete published rows older than the given ISO timestamp. Returns the count removed. */
  purgePublished(beforeIso: string): number {
    const result = this.purgeStmt.run(beforeIso);
    return Number(result.changes);
  }

  countPending(): number {
    const row = this.countStmt.get() as unknown as { c: number | bigint } | undefined;
    return Number(row?.c ?? 0);
  }
}

export interface OutboxRelayOptions {
  broker: IMessageBroker;
  store: OutboxStore;
  logger: AppLogger;
  /** Rows per batch. Default 10. */
  batchSize?: number;
  /** Delay between polls. Default 250ms. */
  pollIntervalMs?: number;
  /** Publish via a broker transaction (all-or-nothing per batch). Default true. */
  transactional?: boolean;
  /**
   * Publish-stage failures tolerated per row before it is quarantined to the
   * failed table. Default 5.
   */
  maxPublishAttempts?: number;
  /** First retry delay after a publish failure; doubles per attempt. Default 1000ms. */
  publishRetryBaseDelayMs?: number;
  /** Upper bound for the exponential publish-retry delay. Default 60000ms. */
  publishRetryMaxDelayMs?: number;
  /**
   * When set, `start()` first deletes published rows older than this
   * retention window so the table does not grow without bound.
   */
  publishedRetentionMs?: number;
  /**
   * Optional ingress validation boundary for stored payloads: invoked with
   * (topic, payload) before every publish; THROWING marks the row as a
   * publish failure (backoff → quarantine) and nothing invalid is ever
   * published. Wire apps pass the domain schema registry here
   * (`parseEvent` via `eventSchemas`) so the outbox replay path enforces
   * the same contract as the typed publisher — stored payloads are not
   * trusted just because they were once written. Direct `broker.produce`
   * calls remain the intentionally untyped escape hatch.
   */
  validateEvent?: (topic: string, payload: unknown) => unknown;
  onPublished?: (published: { row: OutboxRow; result: ProduceResult }) => void | Promise<void>;
}

/**
 * Polls the outbox store and publishes pending rows through the broker. With
 * `transactional` the whole batch commits atomically via `beginTransaction`;
 * on any failure the batch is aborted and the rows stay pending so the next
 * poll retries them.
 *
 * Failure accounting (no in-process suppression state — a failed durable
 * mark can never livelock the relay):
 * - Transaction mode: a produce failure is attributed to the exact row that
 *   threw and recorded against it (backoff, then quarantine); a commit
 *   failure is broker-level and blames no row. `tx.abort()` runs only while
 *   the transaction is uncommitted; marking rows published and `onPublished`
 *   hooks run after a successful commit in their own guarded blocks, so a
 *   post-commit error can neither abort a committed transaction nor stall
 *   the batch. If the durable mark fails after commit, the rows stay pending
 *   and are re-published next poll (at-least-once; consumers are idempotent
 *   on `eventId`).
 * - Non-transactional mode: each acknowledged send is marked before the next
 *   row is attempted; a failed send records an attempt against that row and
 *   the loop moves on, so healthy rows behind a poison row still flow.
 *
 * W3C trace context persisted on the row at insert time is propagated as
 * Kafka headers on publish, restoring ADR-0001 end-to-end continuity across
 * the asynchronous relay hop.
 */
export class OutboxRelay {
  private readonly broker: IMessageBroker;
  private readonly store: OutboxStore;
  private readonly logger: AppLogger;
  private readonly batchSize: number;
  private readonly pollIntervalMs: number;
  private readonly transactional: boolean;
  private readonly maxPublishAttempts: number;
  private readonly publishRetryBaseDelayMs: number;
  private readonly publishRetryMaxDelayMs: number;
  private readonly publishedRetentionMs?: number;
  private readonly validateEvent?: (topic: string, payload: unknown) => unknown;
  private readonly onPublished?: (
    published: { row: OutboxRow; result: ProduceResult },
  ) => void | Promise<void>;

  constructor(options: OutboxRelayOptions) {
    this.broker = options.broker;
    this.store = options.store;
    this.logger = options.logger;
    this.batchSize = options.batchSize ?? 10;
    this.pollIntervalMs = options.pollIntervalMs ?? 250;
    this.transactional = options.transactional ?? true;
    this.maxPublishAttempts = options.maxPublishAttempts ?? 5;
    this.publishRetryBaseDelayMs = options.publishRetryBaseDelayMs ?? 1000;
    this.publishRetryMaxDelayMs = options.publishRetryMaxDelayMs ?? 60_000;
    this.publishedRetentionMs = options.publishedRetentionMs;
    this.validateEvent = options.validateEvent;
    this.onPublished = options.onPublished;
  }

  /** Run the ingress validation boundary for one row (no-op when unset). */
  private validate(row: OutboxRow): void {
    this.validateEvent?.(row.topic, row.payload);
  }

  private retryDelayFor(row: OutboxRow): number {
    const exponential = this.publishRetryBaseDelayMs * 2 ** row.attempts;
    return Math.min(exponential, this.publishRetryMaxDelayMs);
  }

  private headersFor(row: OutboxRow): Record<string, string> | undefined {
    const headers: Record<string, string> = {};
    if (row.traceparent) headers['traceparent'] = row.traceparent;
    if (row.tracestate) headers['tracestate'] = row.tracestate;
    return Object.keys(headers).length > 0 ? headers : undefined;
  }

  private recordFailure(row: OutboxRow, err: unknown): void {
    const outcome = this.store.recordPublishFailure(row.id, err, {
      maxAttempts: this.maxPublishAttempts,
      retryDelayMs: this.retryDelayFor(row),
    });
    this.logger[outcome === 'quarantined' ? 'error' : 'warn'](
      { id: row.id, topic: row.topic, attempts: row.attempts + 1, outcome, err },
      outcome === 'quarantined'
        ? 'outbox row quarantined after repeated publish failures'
        : 'outbox publish failed; row scheduled for retry',
    );
  }

  private async notifyPublished(published: Array<{ row: OutboxRow; result: ProduceResult }>): Promise<void> {
    for (const p of published) {
      try {
        await this.onPublished?.(p);
      } catch (err) {
        // Hooks are observational; a throwing hook must never stall the relay
        // or corrupt already-committed state.
        this.logger.error(
          { err, id: p.row.id, topic: p.row.topic },
          'onPublished hook failed (non-fatal)',
        );
      }
    }
  }

  async runOnce(): Promise<number> {
    const rows = this.store.peekPending(this.batchSize);
    if (rows.length === 0) return 0;
    return this.transactional ? this.runTransactional(rows) : this.runSequential(rows);
  }

  private async runTransactional(rows: OutboxRow[]): Promise<number> {
    let tx: MessageTransaction | undefined;
    let txCommitted = false;
    let culprit: OutboxRow | undefined;
    const published: Array<{ row: OutboxRow; result: ProduceResult }> = [];
    try {
      tx = await this.broker.beginTransaction();
      for (const row of rows) {
        let result: ProduceResult;
        try {
          this.validate(row);
          result = await tx.produce(row.topic, row.payload, {
            key: row.key,
            headers: this.headersFor(row),
          });
        } catch (error) {
          culprit = row;
          throw error;
        }
        published.push({ row, result });
      }
      // Commit the Kafka transaction FIRST. Only after it resolves may the
      // rows be marked published; `txCommitted` guarantees the catch block
      // below never aborts an already-committed transaction.
      await tx.commit();
      txCommitted = true;
    } catch (err) {
      this.logger.error({ err, count: rows.length }, 'outbox relay batch failed');
      if (tx && !txCommitted) await tx.abort().catch(() => {});
      // Only a produce-stage failure is attributable to a specific row; a
      // commit/begin failure is broker-level and must not burn row attempts.
      if (culprit) this.recordFailure(culprit, err);
      return 0;
    }

    // Post-commit bookkeeping is non-fatal per step: failing to persist the
    // durable mark leaves rows pending for an at-least-once re-publish next
    // poll instead of livelocking, and hook errors are logged and swallowed.
    try {
      this.store.markPublished(rows.map((r) => r.id));
    } catch (err) {
      this.logger.error(
        { err, count: rows.length },
        'markPublished failed after transaction commit; rows stay pending and will be re-published',
      );
    }
    await this.notifyPublished(published);
    return rows.length;
  }

  private async runSequential(rows: OutboxRow[]): Promise<number> {
    let dispatched = 0;
    for (const row of rows) {
      let result: ProduceResult;
      try {
        this.validate(row);
        result = await this.broker.produce(row.topic, row.payload, {
          key: row.key,
          headers: this.headersFor(row),
        });
      } catch (err) {
        this.recordFailure(row, err);
        continue;
      }
      dispatched++;
      try {
        this.store.markPublished([row.id]);
      } catch (err) {
        // The send was acknowledged but the durable mark failed: the row
        // stays pending and is re-sent next poll (at-least-once duplicate).
        // No in-process suppression is retained, so a transient SQLITE_BUSY
        // can never starve this row — or the rows behind it — forever.
        this.logger.error(
          { err, id: row.id, topic: row.topic },
          'markPublished failed after acknowledged send; row stays pending for re-publish',
        );
        continue;
      }
      await this.notifyPublished([{ row, result }]);
    }
    return dispatched;
  }

  async start(): Promise<Disposer> {
    if (this.publishedRetentionMs !== undefined) {
      try {
        const removed = this.store.purgePublished(
          new Date(Date.now() - this.publishedRetentionMs).toISOString(),
        );
        if (removed > 0) {
          this.logger.info({ removed }, 'purged published outbox rows past retention');
        }
      } catch (err) {
        this.logger.error({ err }, 'published-row retention purge failed (non-fatal)');
      }
    }

    let running = false;
    let stopped = false;
    let inFlight: Promise<number> | null = null;

    const tick = async () => {
      if (running || stopped) return;
      running = true;
      try {
        inFlight = this.runOnce();
        await inFlight;
      } finally {
        running = false;
      }
    };

    await tick();

    const handle = setInterval(() => void tick(), this.pollIntervalMs);
    handle.unref?.();

    return async () => {
      stopped = true;
      clearInterval(handle);
      if (inFlight) await inFlight.catch(() => {});
    };
  }
}
