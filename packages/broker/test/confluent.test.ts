import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { BrokerConfig } from '../src/config.js';
import { BrokerError, BrokerStateError } from '../src/errors.js';
import { createBroker } from '../src/index.js';

const mocks = vi.hoisted(() => {
  const kafkaInstances: Array<{ config: unknown }> = [];
  const producerCreate = vi.fn();
  const consumerCreate = vi.fn();
  const adminCreate = vi.fn();
  return { kafkaInstances, producerCreate, consumerCreate, adminCreate };
});

vi.mock('@confluentinc/kafka-javascript', () => {
  class FakeKafka {
    constructor(readonly config: unknown) {
      mocks.kafkaInstances.push({ config: this.config });
    }

    producer(...args: unknown[]) {
      return mocks.producerCreate(...args);
    }

    consumer(...args: unknown[]) {
      return mocks.consumerCreate(...args);
    }

    admin(...args: unknown[]) {
      return mocks.adminCreate(...args);
    }
  }

  return {
    KafkaJS: {
      Kafka: FakeKafka,
      logLevel: { NOTHING: 0, ERROR: 1, WARN: 2, INFO: 3, DEBUG: 4 },
    },
  };
});

function fakeProducer(overrides: Record<string, unknown> = {}) {
  return {
    connect: vi.fn().mockResolvedValue(undefined),
    disconnect: vi.fn().mockResolvedValue(undefined),
    flush: vi.fn().mockResolvedValue(undefined),
    send: vi
      .fn()
      .mockResolvedValue([{ topicName: 'orders.created', partition: 1, baseOffset: '42' }]),
    transaction: vi.fn(),
    ...overrides,
  };
}

function fakeAdmin(overrides: Record<string, unknown> = {}) {
  return {
    connect: vi.fn().mockResolvedValue(undefined),
    disconnect: vi.fn().mockResolvedValue(undefined),
    createTopics: vi.fn().mockResolvedValue(true),
    listTopics: vi.fn().mockResolvedValue(['a', 'b']),
    fetchTopicOffsets: vi.fn().mockResolvedValue([]),
    ...overrides,
  };
}

function fakeConsumer(overrides: Record<string, unknown> = {}) {
  return {
    connect: vi.fn().mockResolvedValue(undefined),
    disconnect: vi.fn().mockResolvedValue(undefined),
    subscribe: vi.fn().mockResolvedValue(undefined),
    run: vi.fn().mockResolvedValue(undefined),
    stop: vi.fn().mockResolvedValue(undefined),
    commitOffsets: vi.fn().mockResolvedValue(undefined),
    ...overrides,
  };
}

function makeBroker(config: Partial<BrokerConfig> = {}) {
  return createBroker({
    driver: 'confluent',
    connection: { brokers: ['kafka:9092'], clientId: 'test-app' },
    ...config,
  } satisfies BrokerConfig);
}

describe('ConfluentKafkaAdapter', () => {
  beforeEach(() => {
    mocks.kafkaInstances.length = 0;
    mocks.producerCreate.mockReset();
    mocks.consumerCreate.mockReset();
    mocks.adminCreate.mockReset();
  });

  it('maps connection config to the driver global config', async () => {
    const broker = makeBroker({
      connection: {
        brokers: ['k1:9092', 'k2:9092'],
        clientId: 'svc',
        sasl: { username: 'user', password: 'pass' },
      },
    });

    await broker.connect();

    expect(mocks.kafkaInstances).toHaveLength(1);
    expect(mocks.kafkaInstances[0]?.config).toMatchObject({
      'bootstrap.servers': 'k1:9092,k2:9092',
      'client.id': 'svc',
      'security.protocol': 'sasl_plaintext',
      'sasl.mechanisms': 'PLAIN',
      'sasl.username': 'user',
      'sasl.password': 'pass',
    });
    expect(mocks.kafkaInstances[0]?.config).not.toHaveProperty('kafkaJS.logger');

    await broker.disconnect();
  });

  it('uses plaintext when no SASL credentials are given', async () => {
    const broker = makeBroker();
    await broker.connect();

    expect(mocks.kafkaInstances[0]?.config).toMatchObject({
      'security.protocol': 'plaintext',
    });

    await broker.disconnect();
  });

  it('maps sasl + ssl to sasl_ssl and sets the ssl locations', async () => {
    const broker = makeBroker({
      connection: {
        brokers: ['kafka:9093'],
        clientId: 'svc',
        sasl: { username: 'user', password: 'pass' },
        ssl: { ca: '/certs/ca.pem', cert: '/certs/cert.pem', key: '/certs/key.pem' },
      },
    });

    await broker.connect();

    expect(mocks.kafkaInstances[0]?.config).toMatchObject({
      'security.protocol': 'sasl_ssl',
      'sasl.mechanisms': 'PLAIN',
      'sasl.username': 'user',
      'sasl.password': 'pass',
      'ssl.ca.location': '/certs/ca.pem',
      'ssl.certificate.location': '/certs/cert.pem',
      'ssl.key.location': '/certs/key.pem',
    });

    await broker.disconnect();
  });

  it('only sets ssl locations that are provided', async () => {
    const broker = makeBroker({
      connection: {
        brokers: ['kafka:9093'],
        clientId: 'svc',
        ssl: { ca: '/certs/ca.pem' },
      },
    });

    await broker.connect();

    const config = mocks.kafkaInstances[0]?.config as Record<string, unknown>;
    expect(config['security.protocol']).toBe('ssl');
    expect(config['ssl.ca.location']).toBe('/certs/ca.pem');
    expect(config).not.toHaveProperty('ssl.certificate.location');
    expect(config).not.toHaveProperty('ssl.key.location');

    await broker.disconnect();
  });

  it('uses ssl without sasl', async () => {
    const broker = makeBroker({
      connection: {
        brokers: ['kafka:9093'],
        clientId: 'svc',
        ssl: { ca: '/certs/ca.pem' },
      },
    });

    await broker.connect();

    expect(mocks.kafkaInstances[0]?.config).toMatchObject({
      'security.protocol': 'ssl',
      'ssl.ca.location': '/certs/ca.pem',
    });
    expect(mocks.kafkaInstances[0]?.config).not.toHaveProperty('sasl.mechanisms');

    await broker.disconnect();
  });

  it('keeps sasl_plaintext and omits ssl keys when sasl is set without ssl', async () => {
    const broker = makeBroker({
      connection: {
        brokers: ['kafka:9092'],
        clientId: 'svc',
        sasl: { username: 'user', password: 'pass' },
      },
    });

    await broker.connect();

    const config = mocks.kafkaInstances[0]?.config as Record<string, unknown>;
    expect(config['security.protocol']).toBe('sasl_plaintext');
    expect(Object.keys(config)).not.toEqual(
      expect.arrayContaining([expect.stringMatching(/^ssl\./)]),
    );

    await broker.disconnect();
  });

  it('produces with idempotence and maps value/key/headers/partition', async () => {
    const producer = fakeProducer();
    mocks.producerCreate.mockReturnValue(producer);

    const broker = makeBroker();
    await broker.connect();

    const result = await broker.produce(
      'orders.created',
      { orderId: 'ORD-1' },
      {
        key: 'ORD-1',
        headers: { 'event.type': 'order.created' },
        partition: 1,
      },
    );

    const [producerConfig] = mocks.producerCreate.mock.calls[0] ?? [];
    expect(producerConfig).toMatchObject({
      kafkaJS: { idempotent: true, acks: -1, allowAutoTopicCreation: false },
    });
    expect(producer.connect).toHaveBeenCalledOnce();
    expect(producer.send).toHaveBeenCalledWith({
      topic: 'orders.created',
      messages: [
        {
          value: JSON.stringify({ orderId: 'ORD-1' }),
          key: 'ORD-1',
          headers: { 'event.type': 'order.created' },
          partition: 1,
        },
      ],
    });
    expect(result).toEqual({ topic: 'orders.created', partition: 1, offset: '42' });

    await broker.disconnect();
  });

  it('produces a tombstone as a null message value', async () => {
    const producer = fakeProducer();
    mocks.producerCreate.mockReturnValue(producer);

    const broker = makeBroker();
    await broker.connect();

    await broker.produce<string | null>('customers.deleted', null, { key: 'CUST-1001' });

    expect(producer.send).toHaveBeenCalledWith({
      topic: 'customers.deleted',
      messages: [
        {
          value: null,
          key: 'CUST-1001',
          headers: undefined,
          partition: undefined,
        },
      ],
    });

    await broker.disconnect();
  });

  it('falls back to record.offset when baseOffset is absent', async () => {
    const producer = fakeProducer({
      send: vi
        .fn()
        .mockResolvedValue([{ topicName: 'orders.created', partition: 0, offset: '7' }]),
    });
    mocks.producerCreate.mockReturnValue(producer);

    const broker = makeBroker();
    await broker.connect();

    const result = await broker.produce('orders.created', { orderId: 'ORD-1' });
    expect(result.offset).toBe('7');

    await broker.disconnect();
  });

  it('throws a BrokerStateError when producing before connect', async () => {
    const broker = makeBroker();
    await expect(broker.produce('t', {})).rejects.toBeInstanceOf(BrokerStateError);
  });

  it('creates topics via the admin client', async () => {
    const admin = fakeAdmin();
    mocks.adminCreate.mockReturnValue(admin);

    const broker = makeBroker();
    await broker.connect();

    await broker.createTopics([
      {
        name: 'orders.created',
        numPartitions: 3,
        replicationFactor: 2,
        configEntries: { 'retention.ms': '60000' },
      },
      { name: 'payments.completed' },
    ]);

    expect(admin.connect).toHaveBeenCalledOnce();
    expect(admin.createTopics).toHaveBeenCalledWith({
      topics: [
        {
          topic: 'orders.created',
          numPartitions: 3,
          replicationFactor: 2,
          configEntries: [{ name: 'retention.ms', value: '60000' }],
        },
        {
          topic: 'payments.completed',
          numPartitions: 1,
          // Omitted -> broker default applies (no forced replicationFactor: 1).
          replicationFactor: undefined,
          configEntries: undefined,
        },
      ],
    });

    await broker.disconnect();
  });

  it('lists topics via the admin client', async () => {
    const admin = fakeAdmin({ listTopics: vi.fn().mockResolvedValue(['orders.created']) });
    mocks.adminCreate.mockReturnValue(admin);

    const broker = makeBroker();
    await broker.connect();

    expect(await broker.listTopics()).toEqual(['orders.created']);

    await broker.disconnect();
  });

  it('maps eachMessage payloads to KafkaMessage and commits offset + 1', async () => {
    const consumer = fakeConsumer();
    mocks.consumerCreate.mockReturnValue(consumer);

    const broker = makeBroker();
    await broker.connect();

    const received: Array<{
      key: string | null;
      value: unknown;
      headers?: Record<string, string | string[]>;
      offset: string;
      partition: number;
      timestamp: string;
    }> = [];

    const dispose = await broker.consume(
      ['orders.created'],
      async (message, context) => {
        received.push({
          key: message.key,
          value: message.value,
          headers: message.headers,
          offset: message.offset,
          partition: message.partition,
          timestamp: message.timestamp,
        });
        await context.commit();
      },
      { groupId: 'notification-service', manualCommit: true },
    );

    const [consumerConfig] = mocks.consumerCreate.mock.calls[0] ?? [];
    expect(consumerConfig).toMatchObject({
      'isolation.level': 'read_committed',
      kafkaJS: {
        groupId: 'notification-service',
        fromBeginning: true,
        autoCommit: false,
        allowAutoTopicCreation: false,
      },
    });
    expect(consumer.connect).toHaveBeenCalledOnce();
    expect(consumer.subscribe).toHaveBeenCalledWith({ topics: ['orders.created'] });

    const [runConfig] = consumer.run.mock.calls[0] ?? [];
    await runConfig.eachMessage({
      topic: 'orders.created',
      partition: 2,
      message: {
        key: Buffer.from('ORD-1'),
        value: Buffer.from(JSON.stringify({ orderId: 'ORD-1' })),
        headers: {
          'event.type': Buffer.from('order.created'),
          multi: [Buffer.from('a'), 'b'],
        },
        offset: '7',
        timestamp: '1234567890',
      },
    });

    expect(received[0]).toEqual({
      key: 'ORD-1',
      value: { orderId: 'ORD-1' },
      headers: { 'event.type': 'order.created', multi: ['a', 'b'] },
      offset: '7',
      partition: 2,
      timestamp: '1234567890',
    });
    expect(consumer.commitOffsets).toHaveBeenCalledWith([
      { topic: 'orders.created', partition: 2, offset: '8' },
    ]);

    await dispose();
    expect(consumer.disconnect).toHaveBeenCalledOnce();
  });

  it('delivers a null driver value as a tombstone message', async () => {
    const consumer = fakeConsumer();
    mocks.consumerCreate.mockReturnValue(consumer);

    const broker = makeBroker();
    await broker.connect();

    let value: unknown;
    let key: string | null = null;
    const dispose = await broker.consume(
      ['customers.deleted'],
      async (message, context) => {
        value = message.value;
        key = message.key;
        await context.commit();
      },
      { groupId: 'g', manualCommit: true },
    );

    const [runConfig] = consumer.run.mock.calls[0] ?? [];
    await runConfig.eachMessage({
      topic: 'customers.deleted',
      partition: 0,
      message: {
        key: Buffer.from('CUST-1001'),
        value: null,
        headers: undefined,
        offset: '1',
        timestamp: '1',
      },
    });

    expect(value).toBeNull();
    expect(key).toBe('CUST-1001');
    expect(consumer.commitOffsets).toHaveBeenCalledWith([
      { topic: 'customers.deleted', partition: 0, offset: '2' },
    ]);

    await dispose();
  });

  it('leaves a failed JSON payload as raw text so Zod can route it to the DLQ', async () => {
    const consumer = fakeConsumer();
    mocks.consumerCreate.mockReturnValue(consumer);

    const broker = makeBroker();
    await broker.connect();

    let value: unknown;
    const dispose = await broker.consume(
      ['orders.created'],
      async (message) => {
        value = message.value;
      },
      { groupId: 'g', manualCommit: true },
    );

    const [runConfig] = consumer.run.mock.calls[0] ?? [];
    await runConfig.eachMessage({
      topic: 'orders.created',
      partition: 0,
      message: {
        key: null,
        value: Buffer.from('not-json'),
        headers: undefined,
        offset: '1',
        timestamp: '1',
      },
    });

    expect(value).toBe('not-json');
    await dispose();
  });

  it('delivers deserialization failures to the handler instead of looping on the poison offset', async () => {
    const consumer = fakeConsumer();
    mocks.consumerCreate.mockReturnValue(consumer);

    const corrupt = Buffer.from([0x00, 0xff, 0xfe, 0x01]);
    const failingCodec = {
      kind: 'avro' as const,
      serialize: vi.fn(async () => corrupt),
      deserialize: vi.fn(async () => {
        throw new Error('avro deserialization failed');
      }),
    };
    const broker = makeBroker({ codec: failingCodec });
    await broker.connect();

    let received: { value: unknown; deserializationError?: Error } | undefined;
    const dispose = await broker.consume(
      ['orders.created'],
      async (message, context) => {
        received = message;
        await context.commit();
      },
      { groupId: 'g', manualCommit: true },
    );

    const [runConfig] = consumer.run.mock.calls[0] ?? [];
    // Must resolve (not throw): throwing out of eachMessage would seek back
    // to this offset and retry the poison record forever.
    await expect(
      runConfig.eachMessage({
        topic: 'orders.created',
        partition: 0,
        message: {
          key: null,
          value: corrupt,
          headers: undefined,
          offset: '3',
          timestamp: '1',
        },
      }),
    ).resolves.toBeUndefined();

    expect(received?.deserializationError?.message).toBe('avro deserialization failed');
    expect(received?.value).toBe(corrupt);
    expect(consumer.commitOffsets).toHaveBeenCalledWith([
      { topic: 'orders.created', partition: 0, offset: '4' },
    ]);

    await dispose();
  });

  it('auto-commits when manualCommit is disabled (commit is a no-op)', async () => {
    const consumer = fakeConsumer();
    mocks.consumerCreate.mockReturnValue(consumer);

    const broker = makeBroker();
    await broker.connect();

    let committed = 0;
    await broker.consume(
      ['t'],
      async (_message, context) => {
        await context.commit();
        committed++;
      },
      { groupId: 'g' },
    );

    const [consumerConfig] = mocks.consumerCreate.mock.calls[0] ?? [];
    expect(consumerConfig).toMatchObject({
      kafkaJS: { autoCommit: true },
    });

    const [runConfig] = consumer.run.mock.calls[0] ?? [];
    await runConfig.eachMessage({
      topic: 't',
      partition: 0,
      message: {
        key: null,
        value: Buffer.from('{}'),
        headers: undefined,
        offset: '3',
        timestamp: '1',
      },
    });

    expect(committed).toBe(1);
    expect(consumer.commitOffsets).not.toHaveBeenCalled();
  });

  it('consumeFromNow forces fromBeginning = false', async () => {
    const consumer = fakeConsumer();
    mocks.consumerCreate.mockReturnValue(consumer);

    const broker = makeBroker();
    await broker.connect();

    await broker.consumeFromNow(['t'], async () => {}, { groupId: 'g' });

    const [consumerConfig] = mocks.consumerCreate.mock.calls[0] ?? [];
    expect(consumerConfig).toMatchObject({
      kafkaJS: { fromBeginning: false },
    });

    await broker.disconnect();
  });

  it('disconnect tears down consumers, producer and admin', async () => {
    const producer = fakeProducer();
    const admin = fakeAdmin();
    const consumer = fakeConsumer();
    mocks.producerCreate.mockReturnValue(producer);
    mocks.adminCreate.mockReturnValue(admin);
    mocks.consumerCreate.mockReturnValue(consumer);

    const broker = makeBroker();
    await broker.connect();

    await broker.produce('t', { a: 1 });
    await broker.createTopics([{ name: 't' }]);
    await broker.consume(['t'], async () => {}, { groupId: 'g' });

    await broker.disconnect();

    expect(consumer.disconnect).toHaveBeenCalledOnce();
    expect(producer.flush).toHaveBeenCalledOnce();
    expect(producer.disconnect).toHaveBeenCalledOnce();
    expect(admin.disconnect).toHaveBeenCalledOnce();
  });

  it('disconnect waits for the producer flush to finish before disconnecting', async () => {
    const events: string[] = [];
    const producer = fakeProducer({
      flush: vi.fn(async () => {
        events.push('flush:start');
        await new Promise((r) => setTimeout(r, 20));
        events.push('flush:end');
      }),
      disconnect: vi.fn(async () => {
        events.push('disconnect');
      }),
    });
    mocks.producerCreate.mockReturnValue(producer);

    const broker = makeBroker();
    await broker.connect();
    await broker.produce('t', { a: 1 });
    await broker.disconnect();

    expect(events).toEqual(['flush:start', 'flush:end', 'disconnect']);
  });

  it('disconnect waits for the transactional producer flush before disconnecting', async () => {
    const events: string[] = [];
    const txProducer = fakeProducer({
      transaction: vi.fn().mockResolvedValue({
        send: vi.fn().mockResolvedValue([
          { topicName: 't', partition: 0, baseOffset: '1' },
        ]),
        commit: vi.fn().mockResolvedValue(undefined),
        abort: vi.fn().mockResolvedValue(undefined),
      }),
      flush: vi.fn(async () => {
        events.push('flush:start');
        await new Promise((r) => setTimeout(r, 20));
        events.push('flush:end');
      }),
      disconnect: vi.fn(async () => {
        events.push('disconnect');
      }),
    });
    mocks.producerCreate.mockReturnValue(txProducer);

    const broker = makeBroker();
    await broker.connect();
    const tx = await broker.beginTransaction();
    await tx.produce('t', { a: 1 });
    await tx.commit();
    await broker.disconnect();

    expect(events).toEqual(['flush:start', 'flush:end', 'disconnect']);
  });

  it('disconnect still tears down the producer when flush rejects', async () => {
    const producer = fakeProducer({
      flush: vi.fn().mockRejectedValue(new Error('flush timed out')),
    });
    mocks.producerCreate.mockReturnValue(producer);

    const broker = makeBroker();
    await broker.connect();
    await broker.produce('t', { a: 1 });
    await broker.disconnect();

    expect(producer.disconnect).toHaveBeenCalledOnce();
  });

  it('defaults the consumer group id when none is provided', async () => {
    const consumer = fakeConsumer();
    mocks.consumerCreate.mockReturnValue(consumer);

    const broker = makeBroker();
    await broker.connect();

    await broker.consume(['t'], async () => {}, {});

    const [consumerConfig] = mocks.consumerCreate.mock.calls[0] ?? [];
    expect(consumerConfig).toMatchObject({ kafkaJS: { groupId: 'test-app-consumer' } });
  });

  it('fetches partition end offsets (high watermarks) via the admin client', async () => {
    const admin = fakeAdmin({
      fetchTopicOffsets: vi.fn().mockResolvedValue([
        { partition: 0, offset: '7', high: '7', low: '0' },
        { partition: 1, offset: '0', high: '0', low: '0' },
      ]),
    });
    mocks.adminCreate.mockReturnValue(admin);
    const broker = makeBroker();
    await broker.connect();

    const ends = await broker.fetchPartitionEndOffsets?.('customers');
    expect(ends).toEqual(new Map([[0, '7'], [1, '0']]));
    expect(admin.fetchTopicOffsets).toHaveBeenCalledWith('customers');

    await broker.disconnect();
  });

  describe('adapter hardening (#50)', () => {
    it('commits offsets with 64-bit precision beyond Number.MAX_SAFE_INTEGER', async () => {
      const consumer = fakeConsumer();
      mocks.consumerCreate.mockReturnValue(consumer);
      const broker = makeBroker();
      await broker.connect();

      const dispose = await broker.consume(['t'], async (_m, ctx) => {
        await ctx.commit();
      }, { groupId: 'g', manualCommit: true });

      const [runConfig] = consumer.run.mock.calls[0] ?? [];
      await runConfig.eachMessage({
        topic: 't',
        partition: 0,
        message: {
          key: null,
          value: Buffer.from('{}'),
          headers: undefined,
          offset: '9007199254740993', // 2^53 + 1: Number() would round this
          timestamp: '1',
        },
      });

      expect(consumer.commitOffsets).toHaveBeenCalledWith([
        { topic: 't', partition: 0, offset: '9007199254740994' },
      ]);
      await dispose();
    });

    it('surfaces consumer.run() startup failures and cleans up the dead handle', async () => {
      const consumer = fakeConsumer({
        run: vi.fn().mockRejectedValue(new Error('run blew up')),
      });
      mocks.consumerCreate.mockReturnValue(consumer);
      const broker = makeBroker();
      await broker.connect();

      await expect(broker.consume(['t'], async () => {})).rejects.toThrow(
        /consumer run failed: run blew up/,
      );
      expect(consumer.disconnect).toHaveBeenCalled();
    });

    it('defaults to cooperative-sticky assignors and stops the consumer on dispose', async () => {
      const events: string[] = [];
      const consumer = fakeConsumer({
        stop: vi.fn(async () => { events.push('stop'); }),
        disconnect: vi.fn(async () => { events.push('disconnect'); }),
      });
      mocks.consumerCreate.mockReturnValue(consumer);
      const broker = makeBroker();
      await broker.connect();

      const dispose = await broker.consume(['t'], async () => {}, { groupId: 'g' });
      const [consumerConfig] = mocks.consumerCreate.mock.calls[0] ?? [];
      expect(consumerConfig.kafkaJS.partitionAssignors).toEqual(['cooperative-sticky']);

      await dispose();
      expect(events).toEqual(['stop', 'disconnect']);
    });

    it('coalesces concurrent first-use producer connects into one native connect', async () => {
      let releaseConnect!: () => void;
      const gate = new Promise<void>((r) => { releaseConnect = r; });
      const producer = fakeProducer({
        connect: vi.fn(async () => { await gate; }),
      });
      mocks.producerCreate.mockReturnValue(producer);
      const broker = makeBroker();
      await broker.connect();

      const pending = Promise.all([
        broker.produce('t', { a: 1 }),
        broker.produce('t', { a: 2 }),
        broker.produce('t', { a: 3 }),
      ]);
      await new Promise((r) => setTimeout(r, 10));
      expect(producer.connect).toHaveBeenCalledTimes(1);
      expect(mocks.producerCreate).toHaveBeenCalledTimes(1);

      releaseConnect();
      await pending;
      await broker.disconnect();
    });

    it('destroys a half-open producer when connect fails so the next produce retries fresh', async () => {
      const broken = fakeProducer({
        connect: vi.fn().mockRejectedValue(new Error('cannot connect')),
      });
      const healthy = fakeProducer();
      mocks.producerCreate
        .mockReturnValueOnce(broken)
        .mockReturnValueOnce(healthy);
      const broker = makeBroker();
      await broker.connect();

      await expect(broker.produce('t', { a: 1 })).rejects.toThrow(/cannot connect/);
      expect(broken.disconnect).toHaveBeenCalled();

      const result = await broker.produce('t', { a: 2 });
      expect(result.offset).toBe('42');
      expect(mocks.producerCreate).toHaveBeenCalledTimes(2);

      await broker.disconnect();
    });

    it('nulls native handles on disconnect so reconnect builds fresh clients', async () => {
      const producer = fakeProducer();
      mocks.producerCreate.mockReturnValue(producer);
      const broker = makeBroker();
      await broker.connect();
      await broker.produce('t', { a: 1 });
      await broker.disconnect();
      expect(mocks.producerCreate).toHaveBeenCalledTimes(1);

      await broker.connect();
      await broker.produce('t', { a: 2 });
      expect(mocks.producerCreate).toHaveBeenCalledTimes(2);

      await broker.disconnect();
    });

    it('healthCheck probes the broker instead of trusting local state', async () => {
      const admin = fakeAdmin({ listTopics: vi.fn().mockResolvedValue(['t']) });
      mocks.adminCreate.mockReturnValue(admin);
      const broker = makeBroker();

      expect(await broker.healthCheck!()).toBe(false);
      await broker.connect();
      expect(await broker.healthCheck!()).toBe(true);

      admin.listTopics = vi.fn().mockRejectedValue(new Error('broker unreachable'));
      expect(await broker.healthCheck!()).toBe(false);

      await broker.disconnect();
    });

    it('maps SASL mechanism and inline SSL PEM/keyPassword into the global config', async () => {
      const broker = makeBroker({
        connection: {
          brokers: ['kafka:9093'],
          clientId: 'test-app',
          sasl: { username: 'u', password: 'p', mechanism: 'SCRAM-SHA-256' },
          ssl: { caPem: 'CA-PEM', keyPassword: 'secret' },
        },
      });
      await broker.connect();

      const [instance] = mocks.kafkaInstances;
      expect(instance?.config).toMatchObject({
        'security.protocol': 'sasl_ssl',
        'sasl.mechanisms': 'SCRAM-SHA-256',
        'sasl.username': 'u',
        'ssl.ca.pem': 'CA-PEM',
        'ssl.key.password': 'secret',
      });

      await broker.disconnect();
    });

    it('preserves native error code/retriable metadata on BrokerError', async () => {
      const native = Object.assign(new Error('broker transport closed'), {
        code: 'ERR__TRANSPORT',
        isRetriable: true,
        isFatal: false,
      });
      const producer = fakeProducer({
        send: vi.fn().mockRejectedValue(native),
      });
      mocks.producerCreate.mockReturnValue(producer);
      const broker = makeBroker();
      await broker.connect();

      const error = await broker.produce('t', { a: 1 }).catch((e: unknown) => e);
      expect(error).toBeInstanceOf(BrokerError);
      expect((error as BrokerError).code).toBe('ERR__TRANSPORT');
      expect((error as BrokerError).isRetriable).toBe(true);
      expect((error as BrokerError).cause).toBe(native);

      await broker.disconnect();
    });
  });

  describe('transactions', () => {
    it('begins a transaction on a transactional producer and commits', async () => {
      const tx = {
        send: vi
          .fn()
          .mockResolvedValue([
            { topicName: 'orders.created', partition: 1, baseOffset: '50' },
          ]),
        commit: vi.fn().mockResolvedValue(undefined),
        abort: vi.fn().mockResolvedValue(undefined),
      };
      const producer = fakeProducer({ transaction: vi.fn().mockResolvedValue(tx) });
      mocks.producerCreate.mockReturnValue(producer);

      const broker = makeBroker();
      await broker.connect();

      const transaction = await broker.beginTransaction();
      const result = await transaction.produce('orders.created', { orderId: 'ORD-1' }, { key: 'ORD-1' });
      await transaction.commit();

      const [producerConfig] = mocks.producerCreate.mock.calls[0] ?? [];
      expect(producerConfig).toMatchObject({
        kafkaJS: {
          idempotent: true,
          acks: -1,
          transactionalId: 'test-app-tx',
          allowAutoTopicCreation: false,
        },
      });
      expect(producer.transaction).toHaveBeenCalledOnce();
      expect(tx.send).toHaveBeenCalledWith({
        topic: 'orders.created',
        messages: [
          {
            value: JSON.stringify({ orderId: 'ORD-1' }),
            key: 'ORD-1',
            headers: undefined,
            partition: undefined,
          },
        ],
      });
      expect(result).toEqual({ topic: 'orders.created', partition: 1, offset: '50' });
      expect(tx.commit).toHaveBeenCalledOnce();
      expect(tx.abort).not.toHaveBeenCalled();

      await broker.disconnect();
    });

    it('allows the caller to abort instead of commit', async () => {
      const tx = {
        send: vi
          .fn()
          .mockResolvedValue([
            { topicName: 'orders.created', partition: 0, baseOffset: '0' },
          ]),
        commit: vi.fn().mockResolvedValue(undefined),
        abort: vi.fn().mockResolvedValue(undefined),
      };
      const producer = fakeProducer({ transaction: vi.fn().mockResolvedValue(tx) });
      mocks.producerCreate.mockReturnValue(producer);

      const broker = makeBroker();
      await broker.connect();

      const transaction = await broker.beginTransaction();
      await transaction.produce('orders.created', { orderId: 'ORD-1' });
      await transaction.abort();

      expect(tx.abort).toHaveBeenCalledOnce();
      expect(tx.commit).not.toHaveBeenCalled();

      await broker.disconnect();
    });

    it('rejects when the driver returns no produce metadata', async () => {
      const tx = {
        send: vi.fn().mockResolvedValue([]),
        commit: vi.fn().mockResolvedValue(undefined),
        abort: vi.fn().mockResolvedValue(undefined),
      };
      const producer = fakeProducer({ transaction: vi.fn().mockResolvedValue(tx) });
      mocks.producerCreate.mockReturnValue(producer);

      const broker = makeBroker();
      await broker.connect();

      const transaction = await broker.beginTransaction();
      await expect(
        transaction.produce('orders.created', { orderId: 'ORD-1' }),
      ).rejects.toThrow(/no metadata returned/);

      await transaction.abort();
      expect(tx.commit).not.toHaveBeenCalled();

      await broker.disconnect();
    });

    it('serializes concurrent beginTransaction calls (single active transaction)', async () => {
      const mkTx = () => ({
        send: vi.fn().mockResolvedValue([
          { topicName: 'orders.created', partition: 0, baseOffset: '0' },
        ]),
        commit: vi.fn().mockResolvedValue(undefined),
        abort: vi.fn().mockResolvedValue(undefined),
      });
      const tx1 = mkTx();
      const tx2 = mkTx();
      const producer = fakeProducer({
        transaction: vi.fn().mockResolvedValueOnce(tx1).mockResolvedValueOnce(tx2),
      });
      mocks.producerCreate.mockReturnValue(producer);

      const broker = makeBroker();
      await broker.connect();

      const firstPromise = broker.beginTransaction();
      const secondPromise = broker.beginTransaction();
      const first = await firstPromise;
      await new Promise((r) => setTimeout(r, 10));
      // The second begin must wait for the first transaction to settle.
      expect(producer.transaction).toHaveBeenCalledTimes(1);

      await first.commit();
      const second = await secondPromise;
      expect(producer.transaction).toHaveBeenCalledTimes(2);
      await second.abort();

      await broker.disconnect();
    });

    it('auto-aborts a transaction that exceeds timeoutMs and frees the slot', async () => {
      const mkTx = () => ({
        send: vi.fn().mockResolvedValue([
          { topicName: 'orders.created', partition: 0, baseOffset: '0' },
        ]),
        commit: vi.fn().mockResolvedValue(undefined),
        abort: vi.fn().mockResolvedValue(undefined),
      });
      const tx1 = mkTx();
      const tx2 = mkTx();
      const producer = fakeProducer({
        transaction: vi.fn().mockResolvedValueOnce(tx1).mockResolvedValueOnce(tx2),
      });
      mocks.producerCreate.mockReturnValue(producer);

      const broker = makeBroker();
      await broker.connect();

      const transaction = await broker.beginTransaction({ timeoutMs: 20 });
      await transaction.produce('orders.created', { orderId: 'ORD-1' });
      await new Promise((r) => setTimeout(r, 50));
      expect(tx1.abort).toHaveBeenCalledTimes(1);
      expect(tx1.commit).not.toHaveBeenCalled();

      // Slot freed by the timeout abort: a new transaction can begin.
      const next = await broker.beginTransaction();
      await next.abort();
      expect(tx2.abort).toHaveBeenCalledTimes(1);

      await broker.disconnect();
    });

    it('recreates the transactional producer after a fatal fencing error', async () => {
      const fencedTx = {
        send: vi.fn().mockRejectedValue(new Error('ProducerFenced: transactional.id=fenced')),
        commit: vi.fn().mockResolvedValue(undefined),
        abort: vi.fn().mockResolvedValue(undefined),
      };
      const fencedProducer = fakeProducer({
        transaction: vi.fn().mockResolvedValue(fencedTx),
      });
      const healthyTx = {
        send: vi
          .fn()
          .mockResolvedValue([{ topicName: 'orders.created', partition: 0, baseOffset: '9' }]),
        commit: vi.fn().mockResolvedValue(undefined),
        abort: vi.fn().mockResolvedValue(undefined),
      };
      const healthyProducer = fakeProducer({
        transaction: vi.fn().mockResolvedValue(healthyTx),
      });
      mocks.producerCreate
        .mockReturnValueOnce(fencedProducer)
        .mockReturnValueOnce(healthyProducer);

      const broker = makeBroker();
      await broker.connect();

      const transaction = await broker.beginTransaction();
      await expect(transaction.produce('orders.created', { orderId: 'ORD-1' })).rejects.toThrow(
        /transaction produce/,
      );
      await transaction.abort();
      expect(fencedProducer.disconnect).toHaveBeenCalled();

      // The fenced producer was dropped: the next transaction builds a new one.
      const recovered = await broker.beginTransaction();
      const result = await recovered.produce('orders.created', { orderId: 'ORD-2' });
      await recovered.commit();
      expect(result.offset).toBe('9');
      expect(mocks.producerCreate).toHaveBeenCalledTimes(2);

      await broker.disconnect();
    });

    it('wraps commit failures in a BrokerError', async () => {
      const tx = {
        send: vi
          .fn()
          .mockResolvedValue([{ topicName: 'orders.created', partition: 0, baseOffset: '0' }]),
        commit: vi.fn().mockRejectedValue(new Error('commit boom')),
        abort: vi.fn().mockResolvedValue(undefined),
      };
      const producer = fakeProducer({ transaction: vi.fn().mockResolvedValue(tx) });
      mocks.producerCreate.mockReturnValue(producer);

      const broker = makeBroker();
      await broker.connect();

      const transaction = await broker.beginTransaction();
      await expect(transaction.commit()).rejects.toThrow(/transaction commit failed/);

      await broker.disconnect();
    });

    it('surfaces a transaction produce failure and does not commit', async () => {
      const tx = {
        send: vi.fn().mockRejectedValue(new Error('broker down')),
        commit: vi.fn().mockResolvedValue(undefined),
        abort: vi.fn().mockResolvedValue(undefined),
      };
      const producer = fakeProducer({ transaction: vi.fn().mockResolvedValue(tx) });
      mocks.producerCreate.mockReturnValue(producer);

      const broker = makeBroker();
      await broker.connect();

      const transaction = await broker.beginTransaction();
      await expect(transaction.produce('orders.created', {})).rejects.toThrow(/failed/);

      await transaction.abort();
      expect(tx.send).toHaveBeenCalledOnce();
      expect(tx.commit).not.toHaveBeenCalled();

      await broker.disconnect();
    });
  });
});
