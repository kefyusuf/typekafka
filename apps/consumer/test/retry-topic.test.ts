import { describe, expect, it } from 'vitest';
import { createBroker, type KafkaMessage } from '@typekafka/broker';
import { DLQ_TOPIC, TOPIC_ORDER_CREATED, TOPIC_PAYMENT_COMPLETED, parseEvent, type OrderCreated, type PaymentCompleted } from '@typekafka/domain';
import { createSampleOrder, createSamplePayment } from '@typekafka/domain/testing';
import {
  createMetrics,
  DlqManager,
  RetryTopicScheduler,
  TypedPublisher,
  type AppLogger,
} from '@typekafka/infra';
import type { Counter, Histogram } from 'prom-client';
import { createHandlerRunner } from '../src/handler-runner.js';
import { createRetryTopicRunner } from '../src/retry-runner.js';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function counterValue(metric: Counter<string>, topic: string): Promise<number> {
  const values = (await metric.get()).values;
  return values.find((v) => v.labels['topic'] === topic)?.value ?? 0;
}

async function handlerObservations(
  metric: Histogram<string>,
  topic: string,
): Promise<number> {
  return (await metric.get()).values.find(
    (v) => v.labels['topic'] === topic && v.labels['le'] === '+Inf',
  )?.value ?? 0;
}

const noopLogger = {
  info: () => {},
  warn: () => {},
  error: () => {},
  debug: () => {},
  trace: () => {},
  fatal: () => {},
  silent: () => {},
  child: () => noopLogger,
} as unknown as AppLogger;

// Short tier delays keep the suite fast; tier topic names derive from them:
// orders.retry.50ms (delivery 1) and orders.retry.100ms (delivery 2, max).
const RETRY_POLICY = { delaysMs: [50, 100], maxDeliveries: 2 };
const TIER_1 = 'orders.retry.50ms';
const TIER_2 = 'orders.retry.100ms';

async function createRetryHarness() {
  const broker = createBroker({
    driver: 'in-memory',
    connection: { brokers: ['in-memory://'], clientId: 'test' },
    memoryAutoCommit: false,
  });
  await broker.connect();
  await broker.createTopics([
    { name: TOPIC_ORDER_CREATED, numPartitions: 3 },
    { name: DLQ_TOPIC, numPartitions: 3 },
  ]);

  const dlq = new DlqManager(broker);
  await dlq.ensureTopic();
  const scheduler = new RetryTopicScheduler(broker, { policy: RETRY_POLICY });
  await scheduler.ensureTopic();

  return { broker, dlq, scheduler };
}

function retryMessage(overrides?: Partial<KafkaMessage>): KafkaMessage<unknown> {
  return {
    topic: TIER_1,
    key: 'ORD-00001',
    value: createSampleOrder(1),
    headers: {
      'retry-count': '1',
      'next-deliver-at': new Date(Date.now() + 5).toISOString(),
    },
    partition: 0,
    offset: '0',
    timestamp: new Date().toISOString(),
    ...overrides,
  };
}

describe('consumer retry topic pipeline (tiered topics -> parse -> retry -> schedule/DLQ -> commit)', () => {
  it('processes a tier delivery immediately (no parking)', async () => {
    const { broker, dlq, scheduler } = await createRetryHarness();

    const handled: string[] = [];
    const deadLettered: KafkaMessage[] = [];

    const runner = createRetryTopicRunner(
      scheduler,
      dlq,
      {
        parse: (value) => parseEvent('orders.created', value),
        handler: async (order: OrderCreated) => {
          handled.push(order.orderId);
        },
        attempts: 2,
        baseDelayMs: 1,
      },
      noopLogger,
    );
    await broker.consume([TIER_1], runner, { manualCommit: true });
    await broker.consume([DLQ_TOPIC], (message, ctx) => {
      deadLettered.push(message);
      return ctx.commit();
    });

    const msg = retryMessage();
    await broker.produce(TIER_1, msg.value, { key: msg.key, headers: msg.headers });
    await sleep(30);

    expect(handled).toEqual(['ORD-00001']);
    expect(deadLettered).toHaveLength(0);

    await broker.disconnect();
  });

  it('does not park on a future next-deliver-at (tier encodes the wait, no requeue loop)', async () => {
    const { broker, dlq, scheduler } = await createRetryHarness();

    const handled: string[] = [];
    const observed: KafkaMessage[] = [];

    const runner = createRetryTopicRunner(
      scheduler,
      dlq,
      {
        parse: (value) => parseEvent('orders.created', value),
        handler: async (order: OrderCreated) => {
          handled.push(order.orderId);
        },
        attempts: 2,
        baseDelayMs: 1,
      },
      noopLogger,
    );
    await broker.consume([TIER_1], runner, { manualCommit: true });
    // Observer group watches for any requeue copies (there must be none).
    await broker.consume([TIER_1], (message, ctx) => {
      observed.push(message);
      return ctx.commit();
    }, { fromBeginning: false });

    const farFuture = new Date(Date.now() + 3_600_000).toISOString();
    const msg = retryMessage({
      headers: { 'retry-count': '1', 'next-deliver-at': farFuture },
    });
    await broker.produce(TIER_1, msg.value, { key: msg.key, headers: msg.headers });
    await sleep(60);

    // Processed immediately on its tier (the old design parked/requeued
    // ~once per second for an hour — bounded by nothing).
    expect(handled).toEqual(['ORD-00001']);
    expect(observed).toHaveLength(1); // only the original produce, no requeues

    await broker.disconnect();
  });

  it('dead-letters immediately at max deliveries even with a future timestamp (bounded)', async () => {
    const { broker, dlq, scheduler } = await createRetryHarness();

    const deadLettered: KafkaMessage[] = [];
    const runner = createRetryTopicRunner(
      scheduler,
      dlq,
      {
        parse: (value) => parseEvent('orders.created', value),
        handler: async () => {
          throw new Error('provider timed out');
        },
        attempts: 2,
        baseDelayMs: 1,
      },
      noopLogger,
    );
    await broker.consume([TIER_2], runner, { manualCommit: true });
    await broker.consume([DLQ_TOPIC], (message, ctx) => {
      deadLettered.push(message);
      return ctx.commit();
    });

    const msg = retryMessage({
      topic: TIER_2,
      headers: {
        'retry-count': '2',
        'next-deliver-at': new Date(Date.now() + 3_600_000).toISOString(),
        'retry.original-topic': TOPIC_ORDER_CREATED,
      },
    });
    await broker.produce(TIER_2, msg.value, { key: msg.key, headers: msg.headers });
    await sleep(40);

    expect(deadLettered).toHaveLength(1);
    const entry = deadLettered[0]!.value as { attempts: number; originTopic?: string; topic: string };
    expect(entry.attempts).toBe(2);
    // True originating topic, not the tier topic it happened to arrive on.
    expect(entry.originTopic).toBe(TOPIC_ORDER_CREATED);
    expect(deadLettered[0]!.headers?.['dlq.original-topic']).toBe(TOPIC_ORDER_CREATED);

    await broker.disconnect();
  });

  it('re-schedules an exhausted retry message onto the NEXT tier', async () => {
    const { broker, dlq, scheduler } = await createRetryHarness();

    const runner = createRetryTopicRunner(
      scheduler,
      dlq,
      {
        parse: (value) => parseEvent('orders.created', value),
        handler: async () => {
          throw new Error('provider timed out');
        },
        attempts: 2,
        baseDelayMs: 1,
      },
      noopLogger,
    );
    await broker.consume([TIER_1], runner, { manualCommit: true });

    const rescheduled: KafkaMessage[] = [];
    await broker.consume([TIER_2], (message, ctx) => {
      rescheduled.push(message);
      return ctx.commit();
    }, { fromBeginning: false });

    const msg = retryMessage({
      headers: {
        'retry-count': '1',
        'next-deliver-at': new Date(Date.now() - 5).toISOString(),
        'retry.original-topic': TOPIC_ORDER_CREATED,
      },
    });
    await broker.produce(TIER_1, msg.value, { key: msg.key, headers: msg.headers });
    await sleep(40);

    expect(rescheduled).toHaveLength(1);
    expect(rescheduled[0]!.topic).toBe(TIER_2);
    expect(rescheduled[0]!.headers?.['retry-count']).toBe('2');
    expect(rescheduled[0]!.headers?.['retry.original-topic']).toBe(TOPIC_ORDER_CREATED);
    expect(rescheduled[0]!.headers?.['retry.error']).toContain('provider timed out');

    await broker.disconnect();
  });

  it('dead-letters a retry message at max deliveries', async () => {
    const { broker, dlq, scheduler } = await createRetryHarness();

    const deadLettered: KafkaMessage[] = [];

    const runner = createRetryTopicRunner(
      scheduler,
      dlq,
      {
        parse: (value) => parseEvent('orders.created', value),
        handler: async () => {
          throw new Error('provider timed out');
        },
        attempts: 2,
        baseDelayMs: 1,
      },
      noopLogger,
    );
    await broker.consume([TIER_2], runner, { manualCommit: true });
    await broker.consume([DLQ_TOPIC], (message, ctx) => {
      deadLettered.push(message);
      return ctx.commit();
    });

    const msg = retryMessage({
      topic: TIER_2,
      headers: { 'retry-count': '2', 'next-deliver-at': new Date(Date.now() - 5).toISOString() },
    });
    await broker.produce(TIER_2, msg.value, { key: msg.key, headers: msg.headers });
    await sleep(30);

    expect(deadLettered).toHaveLength(1);
    expect(deadLettered[0]!.value).toMatchObject({ attempts: 2 });

    await broker.disconnect();
  });

  it('records retry runner metrics when metrics are provided', async () => {
    const { broker, dlq, scheduler } = await createRetryHarness();

    const metrics = createMetrics();

    const runner = createRetryTopicRunner(
      scheduler,
      dlq,
      {
        parse: (value) => parseEvent('orders.created', value),
        handler: async () => {
          throw new Error('provider timed out');
        },
        attempts: 2,
        baseDelayMs: 1,
        metrics,
      },
      noopLogger,
    );
    await broker.consume([TIER_2], runner, { manualCommit: true });

    const msg = retryMessage({
      topic: TIER_2,
      headers: {
        'retry-count': '2',
        'next-deliver-at': new Date(Date.now() - 5).toISOString(),
      },
    });
    await broker.produce(TIER_2, msg.value, { key: msg.key, headers: msg.headers });
    await sleep(30);

    expect(await counterValue(metrics.messagesConsumed, TIER_2)).toBe(1);
    expect(await counterValue(metrics.retriesTotal, TIER_2)).toBe(1);
    expect(await counterValue(metrics.dlqTotal, TIER_2)).toBe(1);
    expect(await handlerObservations(metrics.handlerDurationSeconds, TIER_2)).toBe(2);

    await broker.disconnect();
  });

  it('routes a tiered payment to the payment handler via original-topic', async () => {
    const { broker, dlq, scheduler } = await createRetryHarness();

    const paymentsHandled: string[] = [];
    const ordersHandled: string[] = [];
    const deadLettered: KafkaMessage[] = [];

    const runner = createRetryTopicRunner<OrderCreated | PaymentCompleted>(
      scheduler,
      dlq,
      {
        parse: (value, originalTopic) =>
          originalTopic === TOPIC_PAYMENT_COMPLETED
            ? parseEvent('payments.completed', value)
            : parseEvent('orders.created', value),
        handler: async (payload) => {
          if (payload.type === 'payment.completed') {
            paymentsHandled.push(payload.orderId);
            return;
          }
          ordersHandled.push(payload.orderId);
        },
        attempts: 2,
        baseDelayMs: 1,
      },
      noopLogger,
    );
    await broker.consume([TIER_1], runner, { manualCommit: true });
    await broker.consume([DLQ_TOPIC], (message, ctx) => {
      deadLettered.push(message);
      return ctx.commit();
    });

    const samplePayment = createSamplePayment(createSampleOrder(2));
    const msg = retryMessage({
      key: samplePayment.orderId,
      value: samplePayment,
      headers: {
        'retry-count': '1',
        'next-deliver-at': new Date(Date.now() - 5).toISOString(),
        'retry.original-topic': TOPIC_PAYMENT_COMPLETED,
      },
    });
    await broker.produce(TIER_1, msg.value, { key: msg.key, headers: msg.headers });
    await sleep(30);

    expect(paymentsHandled).toEqual([samplePayment.orderId]);
    expect(ordersHandled).toEqual([]);
    expect(deadLettered).toHaveLength(0);

    await broker.disconnect();
  });

  it('source runner with retryScheduler schedules to the first tier instead of DLQ', async () => {
    const { broker, dlq, scheduler } = await createRetryHarness();

    const runner = createHandlerRunner(
      broker,
      dlq,
      {
        parse: (value) => parseEvent('orders.created', value),
        handler: async () => {
          throw new Error('provider timed out');
        },
        attempts: 2,
        baseDelayMs: 1,
        retryScheduler: scheduler,
      },
      noopLogger,
    );
    await broker.consume([TOPIC_ORDER_CREATED], runner, { manualCommit: true });

    const scheduled: KafkaMessage[] = [];
    await broker.consume([TIER_1], (message, ctx) => {
      scheduled.push(message);
      return ctx.commit();
    }, { fromBeginning: false });

    const deadLettered: KafkaMessage[] = [];
    await broker.consume([DLQ_TOPIC], (message, ctx) => {
      deadLettered.push(message);
      return ctx.commit();
    });

    const publisher = new TypedPublisher(broker);
    const oversized = createSampleOrder(3);
    await publisher.publishOrder(oversized, { key: oversized.orderId });

    await sleep(50);

    expect(scheduled).toHaveLength(1);
    expect(scheduled[0]!.topic).toBe(TIER_1);
    expect(scheduled[0]!.headers?.['retry-count']).toBe('1');
    expect(scheduled[0]!.value).toMatchObject({ orderId: oversized.orderId });
    expect(deadLettered).toHaveLength(0);

    await broker.disconnect();
  });
});
