import { describe, expect, it, vi } from 'vitest';
import {
  createIdempotencyFilter,
  IdempotencyFilter,
  InMemoryIdempotencyStore,
} from '../src/idempotency.js';

describe('IdempotencyFilter (async store contract)', () => {
  it('claims an unseen key and reports in-flight as taken', async () => {
    const filter = createIdempotencyFilter();
    await expect(filter.tryAcquire('g', 'orders.created', 'evt-1')).resolves.toBe(true);
    // Second concurrent claim loses (atomic check-and-set).
    await expect(filter.tryAcquire('g', 'orders.created', 'evt-1')).resolves.toBe(false);
  });

  it('completed keys stay taken; scoping separates group/topic/event', async () => {
    const filter = createIdempotencyFilter();
    await filter.tryAcquire('g1', 'orders.created', 'evt-1');
    await filter.complete('g1', 'orders.created', 'evt-1');
    await expect(filter.tryAcquire('g1', 'orders.created', 'evt-1')).resolves.toBe(false);
    // Different group or topic or event -> independent claim.
    await expect(filter.tryAcquire('g2', 'orders.created', 'evt-1')).resolves.toBe(true);
    await expect(filter.tryAcquire('g1', 'payments.completed', 'evt-1')).resolves.toBe(true);
    await expect(filter.tryAcquire('g1', 'orders.created', 'evt-2')).resolves.toBe(true);
  });

  it('release drops the claim so a redelivery can re-acquire', async () => {
    const filter = createIdempotencyFilter();
    await expect(filter.tryAcquire('g', 't', 'e1')).resolves.toBe(true);
    await filter.release('g', 't', 'e1');
    await expect(filter.tryAcquire('g', 't', 'e1')).resolves.toBe(true);
  });

  it('evicts completed entries beyond maxEntries (bounded store)', async () => {
    const filter = createIdempotencyFilter({ maxEntries: 2 });
    for (const id of ['a', 'b']) {
      await filter.tryAcquire('g', 't', id);
      await filter.complete('g', 't', id);
    }
    await filter.tryAcquire('g', 't', 'c');
    await filter.complete('g', 't', 'c');
    // Oldest completed (a) evicted; b and c still held.
    await expect(filter.tryAcquire('g', 't', 'a')).resolves.toBe(true);
    await expect(filter.tryAcquire('g', 't', 'c')).resolves.toBe(false);
  });

  it('treats entries older than ttlMs (by injected clock) as absent', async () => {
    let now = 1_000;
    const filter = new IdempotencyFilter(
      new InMemoryIdempotencyStore({ ttlMs: 10, now: () => now }),
    );
    await filter.tryAcquire('g', 't', 'e1');
    await filter.complete('g', 't', 'e1');
    await expect(filter.tryAcquire('g', 't', 'e1')).resolves.toBe(false);
    now += 11;
    await expect(filter.tryAcquire('g', 't', 'e1')).resolves.toBe(true);
  });

  it('expires entries after ttlMs (fake timers)', async () => {
    vi.useFakeTimers();
    try {
      vi.setSystemTime(1_000_000);
      const filter = createIdempotencyFilter({ ttlMs: 10 });
      await filter.tryAcquire('g', 't', 'e1');
      await filter.complete('g', 't', 'e1');
      await expect(filter.tryAcquire('g', 't', 'e1')).resolves.toBe(false);

      vi.advanceTimersByTime(11);
      await expect(filter.tryAcquire('g', 't', 'e1')).resolves.toBe(true);
    } finally {
      vi.useRealTimers();
    }
  });

  it('concurrent Promise.all claims have exactly one winner', async () => {
    const filter = createIdempotencyFilter();
    const results = await Promise.all(
      Array.from({ length: 10 }, () => filter.tryAcquire('g', 't', 'e1')),
    );
    expect(results.filter(Boolean)).toHaveLength(1);
  });
});
