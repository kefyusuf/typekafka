import { randomUUID } from 'node:crypto';
import { SpanKind } from '@opentelemetry/api';
import { EventEmitter } from 'node:events';
import type { IMessageBroker } from '../port.js';
import type {
  ConsumeContext,
  ConsumeHandler,
  ConsumeOptions,
  Disposer,
  KafkaMessage,
  MessageTransaction,
  ProduceOptions,
  ProduceResult,
  TopicConfig,
} from '../types.js';
import type { BrokerConfig } from '../config.js';
import { JsonCodec, type MessageCodec } from '../codec/index.js';
import { BrokerError, BrokerStateError } from '../errors.js';
import { extractParentContext, injectTraceContext, withSpan } from '../trace.js';

interface StoredRecord {
  id: string;
  topic: string;
  partition: number;
  offset: number;
  key: string | null;
  value: Buffer | string | null;
  headers?: Record<string, string | string[]>;
  timestamp: string;
  sequence: number;
}

interface Subscription {
  topics: Set<string>;
  handler: ConsumeHandler<unknown>;
  options: ConsumeOptions;
  /** Recorded for observability; in-memory subscriptions do not share group offsets. */
  groupId?: string;
  fromSequence: number;
  disposed: boolean;
  /** Number of handler invocations currently in flight (concurrency pool). */
  active: number;
  /** Records waiting for a free concurrency slot (FIFO). */
  queue: StoredRecord[];
}

/** Simple murmur2-like string hash used to pick a partition (stable for tests). */
function partitionForKey(key: string | null | undefined, partitions: number): number {
  if (key === null || key === undefined) return 0;
  let hash = 0;
  for (let i = 0; i < key.length; i++) {
    hash = (hash * 31 + key.charCodeAt(i)) | 0;
  }
  return ((hash % partitions) + partitions) % partitions;
}

/**
 * Zero-dependency in-memory broker used for local development and tests.
 *
 * It implements the same port contract as the real Kafka adapter so you can
 * swap drivers via `BROKER_DRIVER=in-memory|confluent` without touching
 * application code. Messages are kept in memory, offset semantics are
 * emulated per (topic, partition).
 */
export class InMemoryBrokerAdapter implements IMessageBroker {
  private readonly emitter = new EventEmitter();
  private topics = new Map<string, { partitions: number }>();
  private records: StoredRecord[] = [];
  private nextSequence = 0;
  private connected = false;
  /** O(1) per-(topic,partition) next-offset counters (no full scans on produce). */
  private readonly nextOffsets = new Map<string, number>();
  /** Last committed next-offset per (groupId, topic, partition); bookkeeping only — the in-memory driver never redelivers. */
  private readonly committedOffsets = new Map<string, string>();

  private readonly codec: MessageCodec;

  constructor(private readonly config: BrokerConfig) {
    this.codec = config.codec ?? new JsonCodec();
  }

  get isConnected(): boolean {
    return this.connected;
  }

  connect(): Promise<void> {
    if (this.connected) return Promise.resolve();
    this.connected = true;
    this.topics = new Map(this.topics);
    return Promise.resolve();
  }

  disconnect(): Promise<void> {
    this.connected = false;
    this.records = [];
    this.topics = new Map();
    this.nextOffsets.clear();
    this.committedOffsets.clear();
    this.emitter.removeAllListeners();
    return Promise.resolve();
  }

  /** Mirrors the Confluent adapter: auto-connect only when configured to. */
  private async ensureReady(): Promise<void> {
    if (this.connected) return;
    if (!this.config.autoConnect) {
      throw new BrokerStateError('Broker is not connected. Call connect() first.');
    }
    await this.connect();
  }

  healthCheck(): Promise<boolean> {
    return Promise.resolve(this.connected);
  }

  async createTopics(topics: TopicConfig[]): Promise<void> {
    await this.ensureReady();
    for (const topic of topics) {
      const existing = this.topics.get(topic.name);
      const partitions = topic.numPartitions ?? 1;
      this.topics.set(topic.name, { partitions: existing?.partitions ?? partitions });
    }
  }

  async listTopics(): Promise<string[]> {
    await this.ensureReady();
    return [...this.topics.keys()];
  }

  async fetchPartitionEndOffsets(topic: string): Promise<Map<number, string>> {
    await this.ensureReady();
    const meta = this.topics.get(topic);
    if (!meta) {
      throw new BrokerStateError(`Topic "${topic}" does not exist. Create it first.`);
    }
    const ends = new Map<number, string>();
    for (let partition = 0; partition < meta.partitions; partition++) {
      ends.set(partition, String(this.nextOffsets.get(`${topic}|${partition}`) ?? 0));
    }
    return ends;
  }

  async produce<T>(
    topic: string,
    value: T,
    options: ProduceOptions = {},
  ): Promise<ProduceResult> {
    await this.ensureReady();
    const topicMeta = this.topics.get(topic);
    if (!topicMeta) {
      throw new BrokerStateError(`Topic "${topic}" does not exist. Create it first.`);
    }

    const partition =
      options.partition ??
      partitionForKey(options.key ?? null, topicMeta.partitions);

    return withSpan(
      `publish ${topic}`,
      {
        kind: SpanKind.PRODUCER,
        attributes: {
          'messaging.system': 'kafka',
          'messaging.destination.name': topic,
          'messaging.operation.type': 'publish',
          'messaging.operation.name': 'publish',
          'messaging.kafka.destination.partition': partition,
        },
      },
      async () => {
        const counterKey = `${topic}|${partition}`;
        const lastOffset = this.nextOffsets.get(counterKey) ?? 0;
        this.nextOffsets.set(counterKey, lastOffset + 1);

        const record: StoredRecord = {
          id: randomUUID(),
          topic,
          partition,
          offset: lastOffset,
          key: options.key ?? null,
          value: await this.codec.serialize(topic, value),
          headers: injectTraceContext(options.headers),
          // Epoch-millisecond string, matching the real driver (librdkafka)
          // timestamp format — NOT ISO-8601.
          timestamp: String(Date.now()),
          sequence: this.nextSequence++,
        };

        this.records.push(record);
        this.emitter.emit('message', record);
        this.emitter.emit(`message:${topic}`, record);

        return { topic, partition, offset: String(lastOffset) };
      },
    );
  }

  async consume<T>(
    topics: string[],
    handler: ConsumeHandler<T>,
    options: ConsumeOptions = {},
  ): Promise<Disposer> {
    await this.ensureReady();
    const subscription: Subscription = {
      topics: new Set(topics),
      handler: handler as ConsumeHandler<unknown>,
      options,
      groupId: options.groupId,
      fromSequence: this.nextSequence,
      disposed: false,
      active: 0,
      queue: [],
    };

    const onMessage = (record: StoredRecord) => {
      if (!subscription.topics.has(record.topic)) return;
      if (record.sequence < subscription.fromSequence) return;
      this.enqueueDispatch(record, subscription);
    };

    this.emitter.on('message', onMessage);

    // Deliver historical records only when the caller opted in
    // (a fresh consumer group reading from the beginning).
    if (subscription.options.fromBeginning !== false) {
      for (const record of this.records) {
        if (record.sequence >= subscription.fromSequence) continue;
        if (!subscription.topics.has(record.topic)) continue;
        this.enqueueDispatch(record, subscription);
      }
    }

    return () => {
      subscription.disposed = true;
      subscription.queue.length = 0;
      this.emitter.off('message', onMessage);
      return Promise.resolve();
    };
  }

  async consumeFromNow<T>(
    topics: string[],
    handler: ConsumeHandler<T>,
    options: ConsumeOptions = {},
  ): Promise<Disposer> {
    return this.consume(topics, handler, { ...options, fromBeginning: false });
  }

  beginTransaction(): Promise<MessageTransaction> {
    return Promise.reject(
      new BrokerError(
        'In-memory broker does not support transactions; use BROKER_DRIVER=confluent (see the driver capability matrix).',
      ),
    );
  }

  private recordCommit(subscription: Subscription, record: StoredRecord): void {
    const group = subscription.groupId ?? 'anonymous';
    this.committedOffsets.set(
      `${group}|${record.topic}|${record.partition}`,
      (BigInt(record.offset) + 1n).toString(),
    );
  }

  private async dispatch(record: StoredRecord, subscription: Subscription): Promise<void> {
    if (subscription.disposed) return;
    // Mirror the Confluent adapter: a deserialization failure is delivered to
    // the handler (tagged with `deserializationError`, raw payload as value)
    // so the consumer pipeline can DLQ it instead of losing the record here.
    let value: unknown;
    let deserializationError: Error | undefined;
    try {
      value = await this.codec.deserialize(record.topic, record.value);
    } catch (error) {
      deserializationError = error instanceof Error ? error : new Error(String(error));
      value = record.value;
    }

    const message: KafkaMessage<unknown> = {
      topic: record.topic,
      key: record.key,
      value,
      ...(deserializationError ? { deserializationError } : {}),
      headers: record.headers,
      partition: record.partition,
      offset: String(record.offset),
      timestamp: record.timestamp,
    };

    // The in-memory driver records commits (per group/topic/partition) but
    // never redelivers uncommitted records after a handler failure — commits
    // are bookkeeping that lets the pipeline exercise the same commit() calls
    // as on the real driver. `memoryAutoCommit` (default on) additionally
    // records a commit after the handler resolves, mirroring auto-commit.
    const context: ConsumeContext = {
      commit: () => {
        this.recordCommit(subscription, record);
        return Promise.resolve();
      },
    };

    try {
      // Continue the trace that crossed the (in-memory) boundary.
      const parentContext = extractParentContext(message.headers);
      await withSpan(
        `process ${message.topic}`,
        {
          kind: SpanKind.CONSUMER,
          attributes: {
            'messaging.system': 'kafka',
            'messaging.destination.name': message.topic,
            ...(subscription.groupId
              ? { 'messaging.consumer.group.name': subscription.groupId }
              : {}),
            'messaging.operation.type': 'process',
            'messaging.operation.name': 'process',
            'messaging.kafka.offset': message.offset,
            'messaging.kafka.destination.partition': message.partition,
          },
          parentContext,
        },
        async () => {
          await subscription.handler(message, context);
        },
      );
      if (this.config.memoryAutoCommit !== false) {
        this.recordCommit(subscription, record);
      }
    } catch (error) {
      // Handler errors are surfaced through the app's retry/DLQ wrapper.
      // Log so dispatch regressions are visible instead of silently swallowed.
      if (this.config.logger) {
        this.config.logger.warn({ err: error }, 'in-memory dispatch failed');
      } else {
        console.warn('in-memory dispatch failed', error);
      }
    }
  }

  /**
   * Enqueue a record for FIFO dispatch. A single pump per subscription drains
   * the queue while respecting the `concurrency` limit: with
   * `concurrency <= 1` records are therefore delivered strictly one at a
   * time in produce order (per-partition FIFO, matching a single-partition-
   * consumed-concurrently=1 Kafka consumer), never in unbounded parallel.
   * Disposed subscriptions drop queued records instead of delivering them.
   */
  private enqueueDispatch(record: StoredRecord, subscription: Subscription): void {
    if (subscription.disposed) return;
    subscription.queue.push(record);
    void this.pump(subscription);
  }

  private pump(subscription: Subscription): void {
    const limit = Math.max(1, subscription.options.concurrency ?? 1);
    while (
      !subscription.disposed &&
      subscription.active < limit &&
      subscription.queue.length > 0
    ) {
      const record = subscription.queue.shift() as StoredRecord;
      subscription.active++;
      void this.dispatch(record, subscription)
        .catch(() => {
          /* dispatch handles its own errors */
        })
        .finally(() => {
          subscription.active--;
          void this.pump(subscription);
        });
    }
  }
}
