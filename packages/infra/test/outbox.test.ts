import { describe, expect, it } from 'vitest';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { context, trace } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';

// Without an SDK-registered context manager `context.with` is a no-op in
// tests; enable ALS propagation (as the tracing bootstrap does in apps) so
// the active-span capture path is exercised.
context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
import { createBroker } from '@typekafka/broker';
import type {
  IMessageBroker,
  KafkaMessage,
  MessageTransaction,
  ProduceResult,
} from '@typekafka/broker';
import { OutboxRelay, OutboxStore } from '../src/outbox.js';
import type { OutboxRow } from '../src/outbox.js';
import { createLogger } from '../src/logger.js';

const logger = createLogger('silent');

function memoryStore() {
  return new OutboxStore(new DatabaseSync(':memory:'));
}

describe('OutboxStore', () => {
  it('insertPending/peekPending round-trips topic, key, and payload', () => {
    const store = memoryStore();
    const payload = { orderId: 'ORD-00001', items: ['a', 'b'], total: 12.5 };
    const id = store.insertPending({ topic: 'orders.created', payload, key: 'ORD-00001' });

    const rows = store.peekPending();
    expect(rows).toHaveLength(1);
    expect(rows[0]!.id).toBe(id);
    expect(rows[0]!.topic).toBe('orders.created');
    expect(rows[0]!.key).toBe('ORD-00001');
    expect(rows[0]!.payload).toEqual(payload);
    expect(Number.isNaN(Date.parse(rows[0]!.createdAt))).toBe(false);
    expect(store.countPending()).toBe(1);
  });

  it('markPublished clears rows from peekPending and updates countPending', () => {
    const store = memoryStore();
    const id1 = store.insertPending({ topic: 'orders.created', payload: { n: 1 } });
    const id2 = store.insertPending({ topic: 'payments.completed', payload: { n: 2 } });

    expect(store.countPending()).toBe(2);
    store.markPublished([id1]);

    const rows = store.peekPending();
    expect(rows.map((r) => r.id)).toEqual([id2]);
    expect(store.countPending()).toBe(1);

    store.markPublished([id2]);
    expect(store.peekPending()).toHaveLength(0);
    expect(store.countPending()).toBe(0);
  });

  it('markPublished with an empty id list is a no-op', () => {
    const store = memoryStore();
    store.insertPending({ topic: 'orders.created', payload: { n: 1 } });
    store.markPublished([]);
    expect(store.countPending()).toBe(1);
  });

  it('peekPending limits the batch to the given limit', () => {
    const store = memoryStore();
    for (let i = 1; i <= 3; i++) {
      store.insertPending({ topic: 'orders.created', payload: { n: i } });
    }

    const batch = store.peekPending(2);
    expect(batch).toHaveLength(2);
    expect(batch.map((r) => r.id)).toEqual([1, 2]);
  });

  it('peekPending quarantines a corrupt payload row instead of leaving it pending', () => {
    const db = new DatabaseSync(':memory:');
    const store = new OutboxStore(db);
    db.prepare(
      'INSERT INTO outbox (topic, payload, key, created_at) VALUES (?, ?, ?, ?)',
    ).run('orders.created', '{ not json', 'BAD', new Date().toISOString());
    store.insertPending({ topic: 'payments.completed', payload: { ok: true } });

    const rows = store.peekPending();
    expect(rows).toHaveLength(1);
    expect(rows[0]!.topic).toBe('payments.completed');
    expect(store.countPending()).toBe(1);

    const failed = store.peekFailed();
    expect(failed).toHaveLength(1);
    expect(failed[0]!.topic).toBe('orders.created');
    expect(failed[0]!.rawPayload).toBe('{ not json');
    expect(Number.isNaN(Date.parse(failed[0]!.failedAt))).toBe(false);
    db.close();
  });

  it('reopening an existing database migrates the failed_at column', () => {
    const db = new DatabaseSync(':memory:');
    db.exec(`
      CREATE TABLE outbox (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        topic TEXT NOT NULL,
        payload TEXT NOT NULL,
        key TEXT,
        created_at TEXT NOT NULL,
        published_at TEXT
      );
    `);
    db.prepare(
      'INSERT INTO outbox (topic, payload, key, created_at) VALUES (?, ?, ?, ?)',
    ).run('orders.created', '{ not json', 'BAD', new Date().toISOString());

    const store = new OutboxStore(db);
    expect(store.peekPending()).toHaveLength(0);
    expect(store.peekFailed()).toHaveLength(1);
    expect(store.countPending()).toBe(0);
    db.close();
  });
});

describe('OutboxRelay', () => {
  it('runOnce publishes the batch through a transaction and marks it published', async () => {
    const store = memoryStore();
    store.insertPending({
      topic: 'orders.created',
      payload: { orderId: 'ORD-00001' },
      key: 'ORD-00001',
    });
    store.insertPending({
      topic: 'payments.completed',
      payload: { paymentId: 'PAY-00001', orderId: 'ORD-00001' },
      key: 'ORD-00001',
    });

    const produced: Array<{ topic: string; value: unknown; key: string | null }> = [];
    let committed = 0;
    let aborted = 0;
    const tx: MessageTransaction = {
      produce: async (topic, value, options) => {
        produced.push({ topic, value, key: options?.key ?? null });
        return { topic, partition: 0, offset: String(produced.length) };
      },
      commit: async () => {
        committed += 1;
      },
      abort: async () => {
        aborted += 1;
      },
    };

    const fakeBroker: IMessageBroker = {
      isConnected: false,
      connect: async () => {
        throw new Error('unexpected');
      },
      disconnect: async () => {
        throw new Error('unexpected');
      },
      createTopics: async () => {
        throw new Error('unexpected');
      },
      listTopics: async () => {
        throw new Error('unexpected');
      },
      produce: async () => {
        throw new Error('unexpected');
      },
      consume: async () => {
        throw new Error('unexpected');
      },
      consumeFromNow: async () => {
        throw new Error('unexpected');
      },
      beginTransaction: async () => tx,
    };

    const publishedEvents: Array<{ row: OutboxRow; result: ProduceResult }> = [];
    const relay = new OutboxRelay({
      broker: fakeBroker,
      store,
      logger,
      onPublished: (p) => {
        publishedEvents.push(p);
      },
    });

    const count = await relay.runOnce();

    expect(count).toBe(2);
    expect(produced).toHaveLength(2);
    expect(produced[0]).toEqual({
      topic: 'orders.created',
      value: { orderId: 'ORD-00001' },
      key: 'ORD-00001',
    });
    expect(produced[1]).toEqual({
      topic: 'payments.completed',
      value: { paymentId: 'PAY-00001', orderId: 'ORD-00001' },
      key: 'ORD-00001',
    });
    expect(committed).toBe(1);
    expect(aborted).toBe(0);
    expect(store.countPending()).toBe(0);
    expect(publishedEvents).toHaveLength(2);
    expect(publishedEvents[0]!.result).toEqual({ topic: 'orders.created', partition: 0, offset: '1' });
    expect(publishedEvents[1]!.result).toEqual({ topic: 'payments.completed', partition: 0, offset: '2' });
  });

  it('runOnce on an empty store returns 0 and produces nothing', async () => {
    const store = memoryStore();
    const produced: Array<{ topic: string; value: unknown }> = [];
    const tx: MessageTransaction = {
      produce: async (topic, value) => {
        produced.push({ topic, value });
        return { topic, partition: 0, offset: '1' };
      },
      commit: async () => {},
      abort: async () => {},
    };
    const fakeBroker: IMessageBroker = {
      isConnected: false,
      connect: async () => {
        throw new Error('unexpected');
      },
      disconnect: async () => {
        throw new Error('unexpected');
      },
      createTopics: async () => {
        throw new Error('unexpected');
      },
      listTopics: async () => {
        throw new Error('unexpected');
      },
      produce: async () => {
        throw new Error('unexpected');
      },
      consume: async () => {
        throw new Error('unexpected');
      },
      consumeFromNow: async () => {
        throw new Error('unexpected');
      },
      beginTransaction: async () => tx,
    };

    const onPublished = (() => {}) as (p: { row: OutboxRow; result: ProduceResult }) => void;
    const relay = new OutboxRelay({ broker: fakeBroker, store, logger, onPublished });

    const count = await relay.runOnce();

    expect(count).toBe(0);
    expect(produced).toHaveLength(0);
  });

  it('runOnce leaves rows pending when beginTransaction rejects', async () => {
    const store = memoryStore();
    store.insertPending({ topic: 'orders.created', payload: { orderId: 'ORD-00001' } });

    const fakeBroker: IMessageBroker = {
      isConnected: false,
      connect: async () => {
        throw new Error('unexpected');
      },
      disconnect: async () => {
        throw new Error('unexpected');
      },
      createTopics: async () => {
        throw new Error('unexpected');
      },
      listTopics: async () => {
        throw new Error('unexpected');
      },
      produce: async () => {
        throw new Error('unexpected');
      },
      consume: async () => {
        throw new Error('unexpected');
      },
      consumeFromNow: async () => {
        throw new Error('unexpected');
      },
      beginTransaction: async () => {
        throw new Error('no transaction support');
      },
    };

    const publishedEvents: Array<{ row: OutboxRow; result: ProduceResult }> = [];
    const relay = new OutboxRelay({
      broker: fakeBroker,
      store,
      logger,
      onPublished: (p) => {
        publishedEvents.push(p);
      },
    });

    const count = await relay.runOnce();

    expect(count).toBe(0);
    expect(store.countPending()).toBe(1);
    expect(publishedEvents).toHaveLength(0);
  });

  it('runOnce with transactional: false publishes through the real in-memory broker', async () => {
    const store = memoryStore();
    store.insertPending({
      topic: 'orders.created',
      payload: { orderId: 'ORD-00002' },
      key: 'ORD-00002',
    });
    store.insertPending({
      topic: 'payments.completed',
      payload: { paymentId: 'PAY-00002' },
      key: 'ORD-00002',
    });

    const broker = createBroker({
      driver: 'in-memory',
      connection: { brokers: ['in-memory://'], clientId: 'outbox-relay-test' },
    });
    await broker.connect();
    await broker.createTopics([{ name: 'orders.created' }, { name: 'payments.completed' }]);

    const received: KafkaMessage[] = [];
    await broker.consume(
      ['orders.created', 'payments.completed'],
      (message, ctx) => {
        received.push(message);
        return ctx.commit();
      },
      { fromBeginning: false },
    );

    const relay = new OutboxRelay({ broker, store, logger, transactional: false });
    const count = await relay.runOnce();
    await new Promise((r) => setTimeout(r, 10));

    expect(count).toBe(2);
    expect(store.countPending()).toBe(0);
    expect(received).toHaveLength(2);
    const orders = received.find((m) => m.topic === 'orders.created');
    const payments = received.find((m) => m.topic === 'payments.completed');
    expect(orders?.key).toBe('ORD-00002');
    expect(orders?.value).toEqual({ orderId: 'ORD-00002' });
    expect(payments?.key).toBe('ORD-00002');
    expect(payments?.value).toEqual({ paymentId: 'PAY-00002' });

    await broker.disconnect();
  });

  it('start publishes rows on subsequent polls and the disposer resolves', async () => {
    const store = memoryStore();
    const broker = createBroker({
      driver: 'in-memory',
      connection: { brokers: ['in-memory://'], clientId: 'outbox-relay-start' },
    });
    await broker.connect();
    await broker.createTopics([{ name: 'orders.created' }]);

    const received: KafkaMessage[] = [];
    await broker.consume(
      ['orders.created'],
      (message, ctx) => {
        received.push(message);
        return ctx.commit();
      },
      { fromBeginning: false },
    );

    const relay = new OutboxRelay({
      broker,
      store,
      logger,
      transactional: false,
      pollIntervalMs: 25,
    });
    const disposer = await relay.start();

    store.insertPending({
      topic: 'orders.created',
      payload: { orderId: 'ORD-00003' },
      key: 'ORD-00003',
    });
    await new Promise((r) => setTimeout(r, 100));

    await disposer();
    expect(store.countPending()).toBe(0);
    expect(received).toHaveLength(1);
    expect(received[0]!.value).toEqual({ orderId: 'ORD-00003' });

    await broker.disconnect();
  });
  it('persists acknowledged rows when a later non-transactional send fails', async () => {
    const db = new DatabaseSync(':memory:');
    try {
      const store = new OutboxStore(db);
      store.insertPending({ topic: 'orders.created', payload: { n: 1 } });
      store.insertPending({ topic: 'payments.completed', payload: { n: 2 } });

      const produced: string[] = [];
      const publishedEvents: string[] = [];
      let failPaymentOnce = true;
      const broker = {
        produce: async (topic: string): Promise<ProduceResult> => {
          produced.push(topic);
          if (topic === 'payments.completed' && failPaymentOnce) {
            failPaymentOnce = false;
            throw new Error('temporary broker failure');
          }
          return { topic, partition: 0, offset: String(produced.length) };
        },
      } as unknown as IMessageBroker;

      const relay = new OutboxRelay({
        broker,
        store,
        logger,
        transactional: false,
        // Zero backoff: this test asserts immediate next-poll recovery; the
        // backoff/quarantine timing itself is covered by dedicated tests.
        publishRetryBaseDelayMs: 0,
        onPublished: ({ row }) => { publishedEvents.push(row.topic); },
      });

      // One row was dispatched and durably marked before the failure.
      expect(await relay.runOnce()).toBe(1);
      // The first send was acknowledged; the failed second send is the only
      // row that should remain pending for the next poll.
      expect(store.peekPending().map((row) => row.topic)).toEqual(['payments.completed']);
      expect(publishedEvents).toEqual(['orders.created']);

      expect(await relay.runOnce()).toBe(1);
      expect(produced).toEqual(['orders.created', 'payments.completed', 'payments.completed']);
      expect(publishedEvents).toEqual(['orders.created', 'payments.completed']);
      expect(store.countPending()).toBe(0);
    } finally {
      db.close();
    }
  });

  it('a full batch of corrupt rows does not starve healthy rows behind them', async () => {
    const db = new DatabaseSync(':memory:');
    try {
      const store = new OutboxStore(db);
      const insertCorrupt = db.prepare(
        'INSERT INTO outbox (topic, payload, key, created_at) VALUES (?, ?, ?, ?)',
      );
      for (let i = 0; i < 10; i++) {
        insertCorrupt.run('orders.created', '{ not json', `BAD-${i}`, new Date().toISOString());
      }
      store.insertPending({ topic: 'orders.created', payload: { ok: true }, key: 'GOOD' });

      const broker = createBroker({
        driver: 'in-memory',
        connection: { brokers: ['in-memory://'], clientId: 'outbox-poison-test' },
      });
      await broker.connect();
      await broker.createTopics([{ name: 'orders.created' }]);

      const received: KafkaMessage[] = [];
      await broker.consume(
        ['orders.created'],
        (message, ctx) => {
          received.push(message);
          return ctx.commit();
        },
        { fromBeginning: false },
      );

      const relay = new OutboxRelay({ broker, store, logger, transactional: false });
      // First poll quarantines the corrupt batch; the next poll must reach the
      // healthy row instead of re-reading the same poison rows forever.
      await relay.runOnce();
      expect(await relay.runOnce()).toBe(1);
      await new Promise((r) => setTimeout(r, 10));

      expect(received).toHaveLength(1);
      expect(received[0]!.key).toBe('GOOD');
      expect(store.countPending()).toBe(0);
      expect(store.peekFailed()).toHaveLength(10);

      await broker.disconnect();
    } finally {
      db.close();
    }
  });

  it('marks rows published exactly once on the happy path', async () => {
    const store = memoryStore();
    store.insertPending({ topic: 'orders.created', payload: { n: 1 } });

    const broker = createBroker({
      driver: 'in-memory',
      connection: { brokers: ['in-memory://'], clientId: 'outbox-ids-test' },
    });
    await broker.connect();
    await broker.createTopics([{ name: 'orders.created' }]);

    const relay = new OutboxRelay({ broker, store, logger, transactional: false });
    expect(await relay.runOnce()).toBe(1);
    expect(await relay.runOnce()).toBe(0);
    expect(store.countPending()).toBe(0);

    await broker.disconnect();
  });

  it('retries cleanly after a transient markPublished failure without livelocking', async () => {
    const store = memoryStore();
    // Fill a whole batch worth of rows whose durable marks will fail once:
    // the old in-process suppression set livelocked the relay forever here.
    for (let i = 1; i <= 3; i++) {
      store.insertPending({ topic: 'orders.created', payload: { n: i } });
    }

    const produced: unknown[] = [];
    const broker = {
      produce: async (topic: string, value: unknown): Promise<ProduceResult> => {
        produced.push(value);
        return { topic, partition: 0, offset: String(produced.length) };
      },
    } as unknown as IMessageBroker;

    const originalMark = store.markPublished.bind(store);
    let markFails = true;
    store.markPublished = (ids: number[]) => {
      if (markFails) throw new Error('SQLITE_BUSY: database is locked');
      originalMark(ids);
    };

    const relay = new OutboxRelay({ broker, store, logger, transactional: false, batchSize: 3 });
    // Dispatched, but nothing could be marked: rows stay pending (retryable),
    // not suppressed.
    expect(await relay.runOnce()).toBe(3);
    expect(store.countPending()).toBe(3);

    // A newer row queued behind them must not starve either.
    store.insertPending({ topic: 'orders.created', payload: { n: 4 } });

    markFails = false;
    expect(await relay.runOnce()).toBe(3);
    expect(await relay.runOnce()).toBe(1);
    expect(store.countPending()).toBe(0);
    // At-least-once: the first three rows were re-sent after mark recovery.
    expect(produced).toHaveLength(7);

    store.markPublished = originalMark;
  });

  it('does not abort a committed transaction when onPublished throws', async () => {
    const store = memoryStore();
    store.insertPending({ topic: 'orders.created', payload: { n: 1 } });

    let commits = 0;
    let aborts = 0;
    const tx: MessageTransaction = {
      produce: async (topic) => ({ topic, partition: 0, offset: '1' }),
      commit: async () => { commits++; },
      abort: async () => { aborts++; },
    };
    const broker = {
      beginTransaction: async () => tx,
    } as unknown as IMessageBroker;

    const relay = new OutboxRelay({
      broker,
      store,
      logger,
      onPublished: () => {
        throw new Error('telemetry sink exploded');
      },
    });

    expect(await relay.runOnce()).toBe(1);
    expect(commits).toBe(1);
    expect(aborts).toBe(0);
    expect(store.countPending()).toBe(0);
  });

  it('re-publishes after a post-commit markPublished failure without aborting', async () => {
    const store = memoryStore();
    store.insertPending({ topic: 'orders.created', payload: { n: 1 } });

    let commits = 0;
    let aborts = 0;
    const tx: MessageTransaction = {
      produce: async (topic) => ({ topic, partition: 0, offset: '1' }),
      commit: async () => { commits++; },
      abort: async () => { aborts++; },
    };
    const broker = {
      beginTransaction: async () => tx,
    } as unknown as IMessageBroker;

    const originalMark = store.markPublished.bind(store);
    let markFails = true;
    store.markPublished = (ids: number[]) => {
      if (markFails) throw new Error('SQLITE_BUSY');
      originalMark(ids);
    };

    const relay = new OutboxRelay({ broker, store, logger });
    expect(await relay.runOnce()).toBe(1);
    expect(store.countPending()).toBe(1);
    expect(aborts).toBe(0);

    markFails = false;
    expect(await relay.runOnce()).toBe(1);
    expect(commits).toBe(2);
    expect(aborts).toBe(0);
    expect(store.countPending()).toBe(0);

    store.markPublished = originalMark;
  });

  it('quarantines a publish-stage poison row after max attempts while healthy rows flow', async () => {
    const store = memoryStore();
    store.insertPending({ topic: 'bad.topic', payload: { poison: true } });
    store.insertPending({ topic: 'orders.created', payload: { ok: true } });

    const producedTopics: string[] = [];
    const broker = {
      produce: async (topic: string): Promise<ProduceResult> => {
        if (topic === 'bad.topic') throw new Error('message too large');
        producedTopics.push(topic);
        return { topic, partition: 0, offset: '1' };
      },
    } as unknown as IMessageBroker;

    const relay = new OutboxRelay({
      broker,
      store,
      logger,
      transactional: false,
      maxPublishAttempts: 3,
      publishRetryBaseDelayMs: 0,
    });

    expect(await relay.runOnce()).toBe(1); // good row flows despite poison ahead of it
    expect(await relay.runOnce()).toBe(0);
    expect(await relay.runOnce()).toBe(0);

    expect(store.countPending()).toBe(0);
    expect(producedTopics).toEqual(['orders.created']);
    const failed = store.peekFailed();
    expect(failed).toHaveLength(1);
    expect(failed[0]!.topic).toBe('bad.topic');
    expect(failed[0]!.attempts).toBe(3);
    expect(failed[0]!.lastError).toContain('message too large');
  });

  it('quarantines the culprit row of an aborted transactional batch', async () => {
    const store = memoryStore();
    store.insertPending({ topic: 'bad.topic', payload: { poison: true } });
    store.insertPending({ topic: 'orders.created', payload: { ok: true } });

    let aborts = 0;
    const broker = {
      beginTransaction: async (): Promise<MessageTransaction> => ({
        produce: async (topic: string) => {
          if (topic === 'bad.topic') throw new Error('unauthorized topic');
          return { topic, partition: 0, offset: '1' };
        },
        commit: async () => {},
        abort: async () => { aborts++; },
      }),
    } as unknown as IMessageBroker;

    const relay = new OutboxRelay({
      broker,
      store,
      logger,
      maxPublishAttempts: 2,
      publishRetryBaseDelayMs: 0,
    });

    expect(await relay.runOnce()).toBe(0);
    expect(await relay.runOnce()).toBe(0);
    // Culprit quarantined after 2 culprit-only failures; the healthy row was
    // never blamed and now commits cleanly.
    expect(await relay.runOnce()).toBe(1);
    expect(aborts).toBe(2);
    expect(store.peekFailed().map((r) => r.topic)).toEqual(['bad.topic']);
    expect(store.countPending()).toBe(0);
  });

  it('validation boundary: invalid stored payloads are quarantined, never published', async () => {
    const store = memoryStore();
    store.insertPending({ topic: 'orders.created', payload: { schema: 'invalid', n: 1 } });
    store.insertPending({ topic: 'orders.created', payload: { schema: 'valid', n: 2 } });

    const produced: unknown[] = [];
    const broker = {
      produce: async (topic: string, value: unknown): Promise<ProduceResult> => {
        produced.push(value);
        return { topic, partition: 0, offset: '1' };
      },
    } as unknown as IMessageBroker;

    const relay = new OutboxRelay({
      broker,
      store,
      logger,
      transactional: false,
      maxPublishAttempts: 2,
      publishRetryBaseDelayMs: 0,
      validateEvent: (_topic, payload) => {
        const schema = (payload as { schema?: string }).schema;
        if (schema !== 'valid') throw new Error(`invalid stored payload (schema=${schema})`);
      },
    });

    expect(await relay.runOnce()).toBe(1); // good row flows
    expect(await relay.runOnce()).toBe(0); // bad row attempt 2 -> quarantine
    expect(produced).toEqual([{ schema: 'valid', n: 2 }]); // bad never published
    expect(store.countPending()).toBe(0);
    const failed = store.peekFailed();
    expect(failed).toHaveLength(1);
    expect(failed[0]!.attempts).toBe(2);
    expect(failed[0]!.lastError).toContain('invalid stored payload');
  });
});

describe('OutboxStore durability settings', () => {
  it('configures WAL and busy_timeout on file-backed databases', () => {
    const dir = mkdtempSync(join(tmpdir(), 'typekafka-outbox-'));
    const path = join(dir, 'outbox.db');
    const db = new DatabaseSync(path);
    try {
      const store = new OutboxStore(db);
      const journalMode = db.prepare('PRAGMA journal_mode').get() as { journal_mode: string };
      const busyTimeout = db.prepare('PRAGMA busy_timeout').get() as { timeout: number };
      expect(journalMode.journal_mode).toBe('wal');
      expect(busyTimeout.timeout).toBe(5000);
      expect(store.countPending()).toBe(0);
    } finally {
      db.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('backs off a failed row until next_attempt_at, then quarantines at max attempts', () => {
    const store = memoryStore();
    const id = store.insertPending({ topic: 'orders.created', payload: { n: 1 } });

    const outcome = store.recordPublishFailure(id, new Error('broker down'), {
      maxAttempts: 3,
      retryDelayMs: 60_000,
    });
    expect(outcome).toBe('scheduled');
    expect(store.peekPending()).toHaveLength(0); // backed off, not yet due
    expect(store.countPending()).toBe(1); // still pending (not quarantined)

    expect(
      store.recordPublishFailure(id, new Error('broker down'), {
        maxAttempts: 3,
        retryDelayMs: 0,
      }),
    ).toBe('scheduled');
    expect(store.peekPending()).toHaveLength(1); // due again immediately

    expect(
      store.recordPublishFailure(id, new Error('broker down'), {
        maxAttempts: 3,
        retryDelayMs: 0,
      }),
    ).toBe('quarantined');
    expect(store.countPending()).toBe(0);
    expect(store.peekFailed()[0]).toMatchObject({ id, attempts: 3, lastError: 'broker down' });
  });

  it('purges published rows older than the retention cutoff only', () => {
    const db = new DatabaseSync(':memory:');
    try {
      const store = new OutboxStore(db);
      const oldId = store.insertPending({ topic: 'orders.created', payload: { n: 1 } });
      const freshId = store.insertPending({ topic: 'orders.created', payload: { n: 2 } });
      const pendingId = store.insertPending({ topic: 'orders.created', payload: { n: 3 } });
      store.markPublished([oldId, freshId]);
      const oldIso = new Date(Date.now() - 60_000).toISOString();
      db.prepare('UPDATE outbox SET published_at = ? WHERE id = ?').run(oldIso, oldId);

      const removed = store.purgePublished(new Date(Date.now() - 1000).toISOString());
      expect(removed).toBe(1);
      expect(store.countPending()).toBe(1); // pending row untouched
      const remaining = db
        .prepare('SELECT id FROM outbox ORDER BY id')
        .all() as Array<{ id: number }>;
      expect(remaining.map((r) => Number(r.id))).toEqual([freshId, pendingId]);
    } finally {
      db.close();
    }
  });

  it('persists explicit trace context and propagates it as relay headers', async () => {
    const store = memoryStore();
    const traceparent = '00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01';
    store.insertPending({
      topic: 'orders.created',
      payload: { n: 1 },
      traceparent,
      tracestate: 'vendor=value',
    });
    const [row] = store.peekPending();
    expect(row!.traceparent).toBe(traceparent);
    expect(row!.tracestate).toBe('vendor=value');

    const seenHeaders: Array<Record<string, string> | undefined> = [];
    const tx: MessageTransaction = {
      produce: async (_topic, _value, options) => {
        seenHeaders.push(options?.headers as Record<string, string> | undefined);
        return { topic: _topic, partition: 0, offset: '1' };
      },
      commit: async () => {},
      abort: async () => {},
    };
    const broker = { beginTransaction: async () => tx } as unknown as IMessageBroker;
    const relay = new OutboxRelay({ broker, store, logger });
    expect(await relay.runOnce()).toBe(1);
    expect(seenHeaders).toEqual([{ traceparent, tracestate: 'vendor=value' }]);
  });

  it('captures the active W3C trace context at insert time', () => {
    const store = memoryStore();
    const traceId = 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa';
    const spanId = 'bbbbbbbbbbbbbbbb';
    const ctx = trace.setSpanContext(context.active(), {
      traceId,
      spanId,
      traceFlags: 1,
      isRemote: true,
    });
    context.with(ctx, () => {
      store.insertPending({ topic: 'orders.created', payload: { n: 1 } });
    });
    const [row] = store.peekPending();
    expect(row!.traceparent).toBe(`00-${traceId}-${spanId}-01`);
  });
});
