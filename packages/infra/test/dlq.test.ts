import { describe, expect, it } from 'vitest';
import { createBroker, type KafkaMessage } from '@typekafka/broker';
import { DLQ_TOPIC } from '@typekafka/domain';
import { DlqManager } from '../src/dlq.js';

function brokerWithTopic() {
  const broker = createBroker({
    driver: 'in-memory',
    connection: { brokers: ['in-memory://'], clientId: 'test' },
  });
  return broker;
}

describe('DlqManager', () => {
  it('writes a dead-letter entry with diagnostics', async () => {
    const broker = brokerWithTopic();
    await broker.connect();
    await broker.createTopics([{ name: DLQ_TOPIC, numPartitions: 3 }]);
    const dlq = new DlqManager(broker);
    await dlq.ensureTopic();

    const deadLettered: KafkaMessage[] = [];
    await broker.consume([DLQ_TOPIC], (message, ctx) => {
      deadLettered.push(message);
      return ctx.commit();
    });

    const original: KafkaMessage = {
      topic: 'orders.created',
      key: 'ORD-00003',
      value: { orderId: 'ORD-00003' },
      partition: 1,
      offset: '4',
      timestamp: new Date().toISOString(),
    };
    const error = new Error('provider timed out');

    await dlq.deadLetter(original, error, 3);
    await new Promise((r) => setTimeout(r, 10));

    expect(deadLettered).toHaveLength(1);
    const entry = deadLettered[0]!.value as {
      topic: string;
      offset: string;
      error: string;
      errorType: string;
      attempts: number;
      original: { orderId: string };
    };
    expect(entry.topic).toBe('orders.created');
    expect(entry.offset).toBe('4');
    expect(entry.error).toBe('provider timed out');
    expect(entry.errorType).toBe('Error');
    expect(entry.attempts).toBe(3);
    expect(entry.original).toEqual({ orderId: 'ORD-00003' });
    expect(deadLettered[0]!.headers?.['dlq.original-topic']).toBe('orders.created');

    await broker.disconnect();
  });

  it('records origin topic, headers, timestamp, group and sanitized stack/cause', async () => {
    const broker = brokerWithTopic();
    await broker.connect();
    await broker.createTopics([{ name: DLQ_TOPIC, numPartitions: 1 }]);
    const dlq = new DlqManager(broker);

    const deadLettered: KafkaMessage[] = [];
    await broker.consume([DLQ_TOPIC], (message, ctx) => {
      deadLettered.push(message);
      return ctx.commit();
    });

    const cause = new Error('connection reset');
    const error = new Error('provider timed out', { cause });
    await dlq.deadLetter(
      {
        topic: 'orders.retry.60s',
        key: 'ORD-5',
        value: { orderId: 'ORD-5' },
        headers: { 'retry-count': '3', 'x-correlation-id': 'corr-9' },
        partition: 2,
        offset: '41',
        timestamp: '1796990000000',
      },
      error,
      3,
      { consumerGroup: 'notification-service', originTopic: 'orders.created' },
    );
    await new Promise((r) => setTimeout(r, 10));

    expect(deadLettered).toHaveLength(1);
    const entry = deadLettered[0]!.value as Record<string, unknown>;
    expect(entry['originTopic']).toBe('orders.created');
    expect(entry['timestamp']).toBe('1796990000000');
    expect(entry['headers']).toEqual({ 'retry-count': '3', 'x-correlation-id': 'corr-9' });
    expect(entry['consumerGroup']).toBe('notification-service');
    expect(entry['errorCause']).toBe('connection reset');
    expect(String(entry['errorStack'])).toContain('provider timed out');
    expect(deadLettered[0]!.headers?.['dlq.original-topic']).toBe('orders.created');
    expect(deadLettered[0]!.headers?.['dlq.consumer-group']).toBe('notification-service');

    await broker.disconnect();
  });

  it('embeds raw bytes that failed deserialization as a base64 marker', async () => {
    const broker = brokerWithTopic();
    await broker.connect();
    await broker.createTopics([{ name: DLQ_TOPIC, numPartitions: 1 }]);
    const dlq = new DlqManager(broker);

    const deadLettered: KafkaMessage[] = [];
    await broker.consume([DLQ_TOPIC], (message, ctx) => {
      deadLettered.push(message);
      return ctx.commit();
    });

    const raw = Buffer.from([0x00, 0xff, 0x10]);
    await dlq.deadLetter(
      {
        topic: 'orders.created',
        key: 'ORD-9',
        value: raw,
        partition: 0,
        offset: '7',
        timestamp: new Date().toISOString(),
        deserializationError: new Error('corrupt avro bytes'),
      },
      new Error('avro deserialization failed'),
      0,
    );
    await new Promise((r) => setTimeout(r, 10));

    expect(deadLettered).toHaveLength(1);
    const entry = deadLettered[0]!.value as { original: unknown; errorType: string };
    expect(entry.original).toEqual({ __raw: 'base64', data: raw.toString('base64') });
    expect(entry.errorType).toBe('Error');

    await broker.disconnect();
  });

  it('degrades unserializable originals instead of failing the DLQ write', async () => {
    const broker = brokerWithTopic();
    await broker.connect();
    await broker.createTopics([{ name: DLQ_TOPIC, numPartitions: 1 }]);
    const dlq = new DlqManager(broker);

    const deadLettered: KafkaMessage[] = [];
    await broker.consume([DLQ_TOPIC], (message, ctx) => {
      deadLettered.push(message);
      return ctx.commit();
    });

    const circular: Record<string, unknown> = { orderId: 'ORD-1' };
    circular['self'] = circular;
    await expect(
      dlq.deadLetter(
        {
          topic: 'orders.created',
          key: null,
          value: circular,
          partition: 0,
          offset: '1',
          timestamp: new Date().toISOString(),
        },
        new Error('boom'),
        1,
      ),
    ).resolves.toBeUndefined();
    await new Promise((r) => setTimeout(r, 10));

    expect(deadLettered).toHaveLength(1);
    const entry = deadLettered[0]!.value as { original: unknown };
    expect(typeof entry.original).toBe('string');
    expect(entry.original).toContain('unserializable');

    await broker.disconnect();
  });
});
