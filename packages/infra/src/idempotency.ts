/**
 * Pluggable, scoped idempotency for at-least-once consumers.
 *
 * Kafka delivery is at-least-once: a message can be redelivered after a
 * commit failure, and the transactional outbox can re-publish the same
 * logical event if its `markPublished` write fails. A consumer must
 * therefore tolerate seeing the same event more than once without
 * repeating effects.
 *
 * Lifecycle per (consumerGroup, topic, eventId) key:
 *   absent ──tryAcquire──▶ in-flight ──complete──▶ completed (duplicates skipped)
 *      ▲                      │
 *      └──────release─────────┘  (handler failed permanently for this
 *                                 delivery: schedule retry/DLQ, then release
 *                                 so the redelivery can acquire again)
 *
 * `tryAcquire` is the atomic check-and-set: exactly one concurrent caller
 * wins (in-flight counts as taken, closing the old check-then-mark race
 * where two consumers could both pass `isDuplicate` and both execute).
 *
 * The in-memory reference store is process-local (single-threaded JS makes
 * its check-and-set atomic). For cross-instance/cross-restart guarantees,
 * implement {@link IdempotencyStore} over a durable backend, e.g.:
 * - SQLite/Postgres: `INSERT ... ON CONFLICT DO NOTHING` on a
 *   (consumer_group, topic, event_id) primary key returning whether a row
 *   was inserted; `complete` = set state, `release` = delete the row.
 * - Redis: `SET key 1 NX PX <ttl>` for acquire, `DEL` for release.
 * The contract is deliberately tiny so those adapters stay trivial.
 */

export interface IdempotencyStore {
  /** Atomically claim `key`. Resolves true if claimed, false if already present. */
  tryAcquire(key: string): Promise<boolean>;
  /** Mark a claimed key as successfully processed. */
  complete(key: string): Promise<void>;
  /** Drop a claimed key (processing failed; a redelivery may re-acquire). */
  release(key: string): Promise<void>;
}

export interface InMemoryIdempotencyStoreOptions {
  /** Max remembered keys (completed evicted first, then FIFO). Default 100k. */
  maxEntries?: number;
  /** Optional TTL (ms); entries older than this are treated as absent. Default 0 (no expiry). */
  ttlMs?: number;
  /** Clock injection for deterministic tests. */
  now?: () => number;
}

type Entry = { state: 'in-flight' | 'completed'; updatedAt: number };

export class InMemoryIdempotencyStore implements IdempotencyStore {
  private readonly entries = new Map<string, Entry>();
  private readonly maxEntries: number;
  private readonly ttlMs: number;
  private readonly now: () => number;

  constructor(options: InMemoryIdempotencyStoreOptions = {}) {
    this.maxEntries = options.maxEntries ?? 100_000;
    this.ttlMs = options.ttlMs ?? 0;
    this.now = options.now ?? Date.now;
  }

  private pruneExpired(key: string): void {
    if (this.ttlMs <= 0) return;
    const entry = this.entries.get(key);
    if (entry && this.now() - entry.updatedAt > this.ttlMs) {
      this.entries.delete(key);
    }
  }

  private evictOverflow(): void {
    while (this.entries.size > this.maxEntries) {
      // Prefer evicting a completed entry (in-flight ones are active work);
      // fall back to the oldest inserted overall.
      let victim: string | undefined;
      for (const [key, entry] of this.entries) {
        if (entry.state === 'completed') {
          victim = key;
          break;
        }
      }
      victim ??= this.entries.keys().next().value;
      if (victim === undefined) return;
      this.entries.delete(victim);
    }
  }

  tryAcquire(key: string): Promise<boolean> {
    this.pruneExpired(key);
    if (this.entries.has(key)) return Promise.resolve(false);
    this.entries.set(key, { state: 'in-flight', updatedAt: this.now() });
    this.evictOverflow();
    return Promise.resolve(true);
  }

  complete(key: string): Promise<void> {
    // Delete-then-set refreshes recency so freshly completed keys are not
    // the first eviction candidates.
    this.entries.delete(key);
    this.entries.set(key, { state: 'completed', updatedAt: this.now() });
    this.evictOverflow();
    return Promise.resolve();
  }

  release(key: string): Promise<void> {
    this.entries.delete(key);
    return Promise.resolve();
  }
}

export class IdempotencyFilter {
  constructor(private readonly store: IdempotencyStore = new InMemoryIdempotencyStore()) {}

  /** Storage key scoping a claim to one consumer pipeline and source topic. */
  static key(consumerGroup: string, topic: string, eventId: string): string {
    return `${consumerGroup}|${topic}|${eventId}`;
  }

  /**
   * Atomically claim (consumerGroup, topic, eventId) for processing.
   * Resolves `true` if this caller now owns the claim; `false` means the
   * event is already in-flight or completed elsewhere — skip it.
   */
  tryAcquire(consumerGroup: string, topic: string, eventId: string): Promise<boolean> {
    return this.store.tryAcquire(IdempotencyFilter.key(consumerGroup, topic, eventId));
  }

  /** Mark a claimed event as successfully processed (future deliveries skip). */
  complete(consumerGroup: string, topic: string, eventId: string): Promise<void> {
    return this.store.complete(IdempotencyFilter.key(consumerGroup, topic, eventId));
  }

  /** Release a claim whose processing failed before completion. */
  release(consumerGroup: string, topic: string, eventId: string): Promise<void> {
    return this.store.release(IdempotencyFilter.key(consumerGroup, topic, eventId));
  }
}

export type IdempotencyFilterOptions = InMemoryIdempotencyStoreOptions;

/**
 * Build a filter over the in-memory reference store. Pass a custom
 * {@link IdempotencyStore} (durable DB/Redis) to `new IdempotencyFilter`
 * directly for cross-instance guarantees.
 */
export function createIdempotencyFilter(
  options: IdempotencyFilterOptions = {},
): IdempotencyFilter {
  return new IdempotencyFilter(new InMemoryIdempotencyStore(options));
}
