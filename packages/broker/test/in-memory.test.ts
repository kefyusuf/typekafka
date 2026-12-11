import { describe, expect, it } from 'vitest';
import { createBroker } from '../src/index.js';
import type { BrokerConfig } from '../src/config.js';
import { BrokerStateError } from '../src/errors.js';

function makeBroker(): ReturnType<typeof createBroker> {
  return createBroker({
    driver: 'in-memory',
    connection: { brokers: ['in-memory://'], clientId: 'test' },
  } satisfies BrokerConfig);
}

describe('InMemoryBrokerAdapter', () => {
  it('produces and consumes a roundtrip message', async () => {
    const broker = makeBroker();
    await broker.connect();
    await broker.createTopics([{ name: 'orders.created', numPartitions: 3 }]);

    const received: Array<{ key: string | null; value: unknown; offset: string }> = [];
    await broker.consume(['orders.created'], (message, ctx) => {
      received.push({ key: message.key, value: message.value, offset: message.offset });
      return ctx.commit();
    });

    const result = await broker.produce('orders.created', { orderId: 'ORD-00001' }, { key: 'ORD-00001' });

    await new Promise((r) => setTimeout(r, 10));

    expect(result.topic).toBe('orders.created');
    expect(received).toHaveLength(1);
    expect(received[0]?.value).toEqual({ orderId: 'ORD-00001' });
    expect(received[0]?.key).toBe('ORD-00001');
    expect(received[0]?.offset).toBe('0');

    await broker.disconnect();
  });

  it('round-trips a tombstone (null value) for a compacted topic', async () => {
    const broker = makeBroker();
    await broker.connect();
    await broker.createTopics([{ name: 'customers', numPartitions: 1 }]);

    const received: Array<{ key: string | null; value: unknown; offset: string }> = [];
    await broker.consume(['customers'], (message, ctx) => {
      received.push({ key: message.key, value: message.value, offset: message.offset });
      return ctx.commit();
    });

    await broker.produce<string | null>('customers', null, { key: 'CUST-1001' });

    await new Promise((r) => setTimeout(r, 10));

    expect(received).toHaveLength(1);
    expect(received[0]?.value).toBeNull();
    expect(received[0]?.key).toBe('CUST-1001');
    expect(received[0]?.offset).toBe('0');

    await broker.disconnect();
  });

  it('assigns the same partition for the same key', async () => {
    const broker = makeBroker();
    await broker.connect();
    await broker.createTopics([{ name: 't', numPartitions: 3 }]);

    const partitions = new Set<number>();
    for (let i = 0; i < 10; i++) {
      const r = await broker.produce('t', { i }, { key: 'stable-key' });
      partitions.add(r.partition);
    }

    expect(partitions.size).toBe(1);

    await broker.disconnect();
  });

  it('does not deliver messages written before consumeFromNow', async () => {
    const broker = makeBroker();
    await broker.connect();
    await broker.createTopics([{ name: 't', numPartitions: 1 }]);

    await broker.produce('t', { seq: 1 });

    const received: unknown[] = [];
    await broker.consumeFromNow(['t'], (message) => {
      received.push(message.value);
    });

    await new Promise((r) => setTimeout(r, 10));

    expect(received).toHaveLength(0);

    await broker.produce('t', { seq: 2 });
    await new Promise((r) => setTimeout(r, 10));

    expect(received).toHaveLength(1);

    await broker.disconnect();
  });

  it('disposer stops future deliveries', async () => {
    const broker = makeBroker();
    await broker.connect();
    await broker.createTopics([{ name: 't', numPartitions: 1 }]);

    let count = 0;
    const dispose = await broker.consume(['t'], () => {
      count++;
    });

    await broker.produce('t', { seq: 1 });
    await new Promise((r) => setTimeout(r, 10));
    expect(count).toBe(1);

    await dispose();
    await broker.produce('t', { seq: 2 });
    await new Promise((r) => setTimeout(r, 10));
    expect(count).toBe(1);

    await broker.disconnect();
  });

  it('throws when producing to a non-existent topic', async () => {
    const broker = makeBroker();
    await broker.connect();

    await expect(broker.produce('missing', {})).rejects.toThrow(BrokerStateError);

    await broker.disconnect();
  });

  it('lists topics after creation', async () => {
    const broker = makeBroker();
    await broker.connect();
    await broker.createTopics([{ name: 'a', numPartitions: 1 }, { name: 'b', numPartitions: 2 }]);

    expect(await broker.listTopics()).toEqual(expect.arrayContaining(['a', 'b']));

    await broker.disconnect();
  });

  it('rejects beginTransaction with a driver-guidance error', async () => {
    const broker = makeBroker();
    await broker.connect();

    await expect(broker.beginTransaction()).rejects.toThrow(/confluent/);

    await broker.disconnect();
  });

  it('serializes dispatch FIFO at concurrency 1 (per-partition order, no parallel fan-out)', async () => {
    const broker = makeBroker();
    await broker.connect();
    await broker.createTopics([{ name: 't', numPartitions: 1 }]);

    const events: string[] = [];
    let active = 0;
    let maxActive = 0;
    const dispose = await broker.consume(
      ['t'],
      async (message) => {
        const n = (message.value as { n: number }).n;
        active++;
        maxActive = Math.max(maxActive, active);
        events.push(`start:${n}`);
        // Earlier messages are SLOWER: under unbounded parallel dispatch
        // they would finish last and reorder completions.
        await new Promise((r) => setTimeout(r, (6 - n) * 10));
        events.push(`end:${n}`);
        active--;
      },
      { concurrency: 1 },
    );

    for (let n = 1; n <= 5; n++) {
      await broker.produce('t', { n });
    }
    await new Promise((r) => setTimeout(r, 300));

    expect(maxActive).toBe(1);
    expect(events).toEqual([
      'start:1', 'end:1',
      'start:2', 'end:2',
      'start:3', 'end:3',
      'start:4', 'end:4',
      'start:5', 'end:5',
    ]);

    await dispose();
    await broker.disconnect();
  });

  it('drops queued records after dispose instead of delivering them', async () => {
    const broker = makeBroker();
    await broker.connect();
    await broker.createTopics([{ name: 't', numPartitions: 1 }]);

    let releaseFirst!: () => void;
    const gate = new Promise<void>((r) => { releaseFirst = r; });
    const handled: number[] = [];
    const dispose = await broker.consume(
      ['t'],
      async (message) => {
        const n = (message.value as { n: number }).n;
        if (n === 1) await gate;
        handled.push(n);
      },
      { concurrency: 1 },
    );

    await broker.produce('t', { n: 1 });
    await broker.produce('t', { n: 2 });
    await broker.produce('t', { n: 3 });
    await new Promise((r) => setTimeout(r, 10));

    await dispose();
    releaseFirst();
    await new Promise((r) => setTimeout(r, 30));

    expect(handled).toEqual([1]);

    await broker.disconnect();
  });

  it('stamps messages with epoch-millisecond timestamps like the real driver', async () => {
    const broker = makeBroker();
    await broker.connect();
    await broker.createTopics([{ name: 't', numPartitions: 1 }]);

    let timestamp = '';
    const dispose = await broker.consume(['t'], async (message) => {
      timestamp = message.timestamp;
    });
    const before = Date.now();
    await broker.produce('t', { n: 1 });
    await new Promise((r) => setTimeout(r, 20));
    const after = Date.now();

    expect(timestamp).toMatch(/^\d{13}$/);
    const parsed = Number(timestamp);
    expect(parsed).toBeGreaterThanOrEqual(before);
    expect(parsed).toBeLessThanOrEqual(after);

    await dispose();
    await broker.disconnect();
  });

  it('enforces connect()/autoConnect like the confluent adapter', async () => {
    const strict = makeBroker();
    await expect(strict.produce('t', { n: 1 })).rejects.toBeInstanceOf(BrokerStateError);
    await expect(strict.consume(['t'], async () => {})).rejects.toBeInstanceOf(BrokerStateError);
    await strict.disconnect();

    const lax = createBroker({
      driver: 'in-memory',
      connection: { brokers: ['in-memory://'], clientId: 'test' },
      autoConnect: true,
    } satisfies BrokerConfig);
    await lax.createTopics([{ name: 't', numPartitions: 1 }]);
    const result = await lax.produce('t', { n: 1 });
    expect(lax.isConnected).toBe(true);
    expect(result.offset).toBe('0');
    await lax.disconnect();
  });

  it('reports partition end offsets matching produced counts', async () => {
    const broker = makeBroker();
    await broker.connect();
    await broker.createTopics([{ name: 't', numPartitions: 2 }]);

    expect(await broker.fetchPartitionEndOffsets?.('t')).toEqual(
      new Map([[0, '0'], [1, '0']]),
    );

    await broker.produce('t', { n: 1 }, { key: 'a' });
    await broker.produce('t', { n: 2 }, { key: 'a' });
    await broker.produce('t', { n: 3 }, { key: 'b' });

    const ends = await broker.fetchPartitionEndOffsets?.('t');
    expect(ends?.get(0)).toBeDefined();
    const total = [...(ends?.values() ?? [])].reduce((sum, v) => sum + Number(v), 0);
    expect(total).toBe(3);

    await expect(broker.fetchPartitionEndOffsets?.('nope')).rejects.toBeInstanceOf(
      BrokerStateError,
    );

    await broker.disconnect();
  });

  it('healthCheck reflects lifecycle state', async () => {
    const broker = makeBroker();
    expect(await broker.healthCheck?.()).toBe(false);
    await broker.connect();
    expect(await broker.healthCheck?.()).toBe(true);
    await broker.disconnect();
    expect(await broker.healthCheck?.()).toBe(false);
  });

  it('assigns sequential per-partition offsets across many produces', async () => {
    const broker = makeBroker();
    await broker.connect();
    await broker.createTopics([{ name: 't', numPartitions: 2 }]);

    const offsetsByPartition: string[][] = [[], []];
    for (let i = 0; i < 50; i++) {
      const result = await broker.produce('t', { n: i }, { key: i % 2 === 0 ? 'a' : 'b' });
      offsetsByPartition[result.partition]!.push(result.offset);
    }

    for (const offsets of offsetsByPartition) {
      expect(offsets).toEqual(offsets.map((_, index) => String(index)));
    }

    await broker.disconnect();
  });
});
