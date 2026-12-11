import type { KafkaJS } from '@confluentinc/kafka-javascript';
import { SpanKind } from '@opentelemetry/api';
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
  TransactionOptions,
} from '../types.js';
import type { BrokerConfig, BrokerLogger } from '../config.js';
import { JsonCodec, type MessageCodec } from '../codec/index.js';
import { BrokerError, BrokerStateError, brokerErrorMetaFrom } from '../errors.js';
import { extractParentContext, injectTraceContext, withSpan } from '../trace.js';

const SECURITY_PROTOCOL_PLAIN = 'plaintext';
const SECURITY_PROTOCOL_SASL = 'sasl_plaintext';
const SECURITY_PROTOCOL_SSL = 'ssl';
const SECURITY_PROTOCOL_SASL_SSL = 'sasl_ssl';
const PRODUCER_FLUSH_TIMEOUT_MS = 5000;

/** Runtime shape of the `KafkaJS` namespace from @confluentinc/kafka-javascript. */
type KafkaJSApi = typeof import('@confluentinc/kafka-javascript').KafkaJS;

/**
 * Load the native Confluent client only when this adapter is actually used.
 * A dynamic import keeps `import { createBroker } from '@typekafka/broker'`
 * free of the librdkafka binding (in-memory driver needs no native modules)
 * and still honors Vitest's `vi.mock('@confluentinc/kafka-javascript')`.
 */
async function loadKafkaJS(): Promise<KafkaJSApi> {
  const mod = await import('@confluentinc/kafka-javascript');
  return mod.KafkaJS;
}

interface ConsumerHandle {
  consumer: KafkaJS.Consumer;
}

/**
 * Kafka stores "committed offset" as the offset of the NEXT message.
 * Offsets are signed 64-bit: `Number` loses precision above 2^53-1, so the
 * +1 must be computed in `BigInt` and serialized back to a string.
 */
function nextOffset(offset: string): string {
  return (BigInt(offset) + 1n).toString();
}

function keyToString(key: Buffer | string | null | undefined): string | null {
  if (key === null || key === undefined) return null;
  return Buffer.isBuffer(key) ? key.toString('utf8') : String(key);
}

function toKafkaHeaders(
  headers?: Record<string, string | string[]>,
): KafkaJS.IHeaders | undefined {
  if (!headers) return undefined;
  const out: KafkaJS.IHeaders = {};
  for (const [name, value] of Object.entries(headers)) out[name] = value;
  return out;
}

function fromKafkaHeaders(
  headers?: KafkaJS.IHeaders,
): Record<string, string | string[]> | undefined {
  if (!headers) return undefined;
  const out: Record<string, string | string[]> = {};
  for (const [name, value] of Object.entries(headers)) {
    if (value === undefined) continue;
    if (Array.isArray(value)) {
      out[name] = value.map((v) => (Buffer.isBuffer(v) ? v.toString('utf8') : String(v)));
    } else {
      out[name] = Buffer.isBuffer(value) ? value.toString('utf8') : String(value);
    }
  }
  return Object.keys(out).length > 0 ? out : undefined;
}

/** Adapt a pino-style logger to the driver's `Logger` interface. */
function toBrokerLogger(logger?: BrokerLogger): KafkaJS.Logger | undefined {
  if (!logger) return undefined;

  const forward =
    (level: 'info' | 'warn' | 'error' | 'debug') =>
    (message: string, extra?: object): void => {
      if (extra !== undefined) logger[level](extra, message);
      else logger[level](message);
    };

  const bridge: KafkaJS.Logger = {
    info: forward('info'),
    warn: forward('warn'),
    error: forward('error'),
    debug: forward('debug'),
    namespace: () => bridge,
    setLogLevel: () => {
      /* Level filtering happens on the app logger. */
    },
  };

  return bridge;
}

const FATAL_TX_HINTS = [
  'ProducerFenced',
  'producer fenced',
  'ERR__FATAL',
  'InvalidTxnState',
  'invalid transaction state',
  'transaction coordinator',
] as const;

/** True for errors that leave the transactional producer unusable (fencing/fatal). */
function isFatalTxError(error: unknown): boolean {
  const message =
    error instanceof Error
      ? `${error.name}: ${error.message}`
      : String(error);
  const code =
    typeof error === 'object' && error !== null && 'code' in error
      ? String((error as { code: unknown }).code)
      : '';
  const haystack = `${code} ${message}`;
  return FATAL_TX_HINTS.some((hint) => haystack.includes(hint));
}

function toBrokerError(context: string, error: unknown): BrokerError {
  if (error instanceof BrokerError) return error;
  const message = error instanceof Error ? error.message : String(error);
  // Preserve native driver metadata (code / retriable / fatal / txn-abort)
  // so callers can branch programmatically instead of matching strings.
  return new BrokerError(`${context}: ${message}`, error, brokerErrorMetaFrom(error));
}

/**
 * Real Kafka driver built on top of @confluentinc/kafka-javascript (KafkaJS
 * compatibility facade).
 *
 * - Idempotent producer (`enable.idempotence` + `acks=all`).
 * - Consumer groups with manual offset commit (`offset + 1`, Kafka convention).
 * - Header / partition-key round-trips, rebalance + connection logs forwarded
 *   to the app logger.
 */
export class ConfluentKafkaAdapter implements IMessageBroker {
  private kafka?: KafkaJS.Kafka;
  private producer?: KafkaJS.Producer;
  private producerConnected = false;
  private txProducer?: KafkaJS.Producer;
  private txProducerConnected = false;
  private admin?: KafkaJS.Admin;
  private adminConnected = false;
  private consumers = new Set<ConsumerHandle>();
  private connected = false;
  /** In-flight lazy-connect promises, coalescing concurrent connect()s. */
  private connectPromise?: Promise<void>;
  private producerConnectPromise?: Promise<void>;
  private txProducerConnectPromise?: Promise<void>;
  private adminConnectPromise?: Promise<void>;
  /** Tail of the transaction-slot queue: only one active tx per adapter. */
  private txQueueTail: Promise<void> = Promise.resolve();
  private activeTxRelease?: () => void;

  private readonly codec: MessageCodec;

  constructor(private readonly config: BrokerConfig) {
    this.codec = config.codec ?? new JsonCodec();
  }

  get isConnected(): boolean {
    return this.connected;
  }

  async connect(): Promise<void> {
    if (this.connected) return;
    // Coalesce concurrent connect() calls onto one in-flight attempt so racing
    // callers cannot each construct (and leak) their own Kafka client. A
    // failed attempt is discarded, not cached, so a retry can succeed.
    this.connectPromise ??= (async () => {
      const kafkaJS = await loadKafkaJS();
      this.kafka = new kafkaJS.Kafka(this.buildGlobalConfig());
      this.connected = true;
    })().catch((error: unknown) => {
      this.connectPromise = undefined;
      this.kafka = undefined;
      this.connected = false;
      throw error;
    });
    await this.connectPromise;
  }

  /** Log (never throw) a teardown step failure during disconnect. */
  private logTeardownFailure(step: string, error: unknown): void {
    this.config.logger?.error({ err: error }, `confluent adapter disconnect: ${step} failed`);
  }

  async disconnect(): Promise<void> {
    // Release any in-flight transaction slot so a reconnect cannot deadlock
    // on a gate whose holder was torn down underneath it.
    this.activeTxRelease?.();
    this.activeTxRelease = undefined;

    const handles = [...this.consumers];
    this.consumers.clear();

    const consumerResults = await Promise.allSettled(
      handles.map((h) => h.consumer.disconnect()),
    );
    for (const [index, result] of consumerResults.entries()) {
      if (result.status === 'rejected') {
        this.logTeardownFailure(`consumer ${index} disconnect`, result.reason);
      }
    }

    // Flush must finish before disconnect starts, otherwise in-flight records
    // can be dropped; a failed flush still must not skip the teardown.
    // Handles are nulled afterwards so a later connect() builds fresh native
    // clients instead of reusing destroyed ones.
    if (this.producer && this.producerConnected) {
      await this.producer
        .flush({ timeout: PRODUCER_FLUSH_TIMEOUT_MS })
        .catch((error: unknown) => this.logTeardownFailure('producer flush', error));
      await this.producer
        .disconnect()
        .catch((error: unknown) => this.logTeardownFailure('producer disconnect', error));
      this.producerConnected = false;
    }
    this.producer = undefined;
    this.producerConnectPromise = undefined;

    if (this.txProducer && this.txProducerConnected) {
      await this.txProducer
        .flush({ timeout: PRODUCER_FLUSH_TIMEOUT_MS })
        .catch((error: unknown) => this.logTeardownFailure('tx producer flush', error));
      await this.txProducer
        .disconnect()
        .catch((error: unknown) => this.logTeardownFailure('tx producer disconnect', error));
      this.txProducerConnected = false;
    }
    this.txProducer = undefined;
    this.txProducerConnectPromise = undefined;

    if (this.admin && this.adminConnected) {
      const [result] = await Promise.allSettled([this.admin.disconnect()]);
      if (result?.status === 'rejected') {
        this.logTeardownFailure('admin disconnect', result.reason);
      }
      this.adminConnected = false;
    }
    this.admin = undefined;
    this.adminConnectPromise = undefined;

    this.kafka = undefined;
    this.connectPromise = undefined;
    this.connected = false;
  }

  /**
   * Active connectivity probe (admin `listTopics` round-trip) as opposed to
   * `isConnected`, which only reflects local lifecycle state.
   */
  async healthCheck(): Promise<boolean> {
    if (!this.connected) return false;
    try {
      const admin = await this.getAdmin();
      await admin.listTopics();
      return true;
    } catch {
      return false;
    }
  }

  async createTopics(topics: TopicConfig[]): Promise<void> {
    try {
      const admin = await this.getAdmin();
      await admin.createTopics({
        topics: topics.map((t) => ({
          topic: t.name,
          numPartitions: t.numPartitions ?? 1,
          // Omit when unspecified so the broker default applies (forcing 1
          // would silently defeat multi-broker replication configuration).
          replicationFactor: t.replicationFactor,
          configEntries: t.configEntries
            ? Object.entries(t.configEntries).map(([name, value]) => ({ name, value }))
            : undefined,
        })),
      });
    } catch (error) {
      throw toBrokerError('createTopics failed', error);
    }
  }

  async listTopics(): Promise<string[]> {
    try {
      const admin = await this.getAdmin();
      return admin.listTopics();
    } catch (error) {
      throw toBrokerError('listTopics failed', error);
    }
  }

  async fetchPartitionEndOffsets(topic: string): Promise<Map<number, string>> {
    try {
      const admin = await this.getAdmin();
      const offsets = await admin.fetchTopicOffsets(topic);
      return new Map(offsets.map((entry) => [entry.partition, String(entry.high)]));
    } catch (error) {
      throw toBrokerError(`fetchPartitionEndOffsets for "${topic}" failed`, error);
    }
  }

  async produce<T>(
    topic: string,
    value: T,
    options: ProduceOptions = {},
  ): Promise<ProduceResult> {
    try {
      return await withSpan(
        `publish ${topic}`,
        {
          kind: SpanKind.PRODUCER,
          attributes: {
            'messaging.system': 'kafka',
            'messaging.destination.name': topic,
            'messaging.operation.type': 'publish',
            'messaging.operation.name': 'publish',
          },
        },
        async () => {
          const producer = await this.getProducer();
          const [record] = await producer.send({
            topic,
            messages: [
              {
                value: await this.codec.serialize(topic, value),
                key: options.key ?? null,
                headers: toKafkaHeaders(injectTraceContext(options.headers)),
                partition: options.partition,
              },
            ],
          });

          if (!record) {
            throw new BrokerError(
              `produce to "${topic}" failed: no metadata returned`,
            );
          }

          // The driver's KafkaJS facade reports the produced offset in
          // `baseOffset` (it never sets `offset` on real Kafka).
          return {
            topic: record.topicName,
            partition: record.partition,
            offset: record.baseOffset?.toString() ?? record.offset ?? '',
          };
        },
      );
    } catch (error) {
      throw toBrokerError(`produce to "${topic}" failed`, error);
    }
  }

  async consume<T>(
    topics: string[],
    handler: ConsumeHandler<T>,
    options: ConsumeOptions = {},
  ): Promise<Disposer> {
    try {
      await this.ensureReady();
    } catch (error) {
      throw toBrokerError('consumer setup failed', error);
    }

    const manualCommit = options.manualCommit ?? false;
    const groupId = options.groupId ?? this.defaultGroupId();
    const consumer = this.kafka!.consumer({
      'isolation.level': 'read_committed',
      kafkaJS: {
        groupId,
        fromBeginning: options.fromBeginning ?? true,
        autoCommit: !manualCommit,
        allowAutoTopicCreation: false,
        // Cooperative-sticky by default: incremental rebalancing means a
        // joining/leaving member revokes only the partitions that move,
        // instead of the classic stop-the-world revoke-everything pause.
        partitionAssignors: (options.partitionAssignors ??
          ['cooperative-sticky']) as KafkaJS.PartitionAssignors[],
      },
    });

    const handle: ConsumerHandle = { consumer };
    this.consumers.add(handle);

    try {
      await consumer.connect();
      await consumer.subscribe({ topics });
    } catch (error) {
      this.consumers.delete(handle);
      await consumer.disconnect().catch(() => {});
      throw toBrokerError('consumer connect failed', error);
    }

    // Awaited (not fire-and-forget): the facade resolves run() as soon as the
    // polling loop is started, so startup/config failures reject here where
    // consume() can surface them and clean up the handle instead of leaving
    // a dead consumer registered (or crashing on an unhandled rejection).
    try {
      await consumer.run({
        partitionsConsumedConcurrently:
          options.concurrency && options.concurrency > 1 ? options.concurrency : 1,
      eachMessage: async ({ topic, partition, message }) => {
        const context: ConsumeContext = {
          commit: async () => {
            if (!manualCommit) return;
            await consumer.commitOffsets([
              { topic, partition, offset: nextOffset(message.offset) },
            ]);
          },
        };

        // If the handler throws (e.g. the DLQ write itself failed), the driver
        // seeks back to this offset and reprocesses it — at-least-once delivery.
        // Continue the trace that crossed the Kafka boundary by parenting this
        // span on the `traceparent` header injected by the producer.
        // Deserialization runs INSIDE the span, and a failure is delivered to
        // the handler as `deserializationError` instead of thrown: throwing
        // here would seek back to the same offset and loop on the poison
        // record forever, never reaching the DLQ.
        const headers = fromKafkaHeaders(message.headers);
        const parentContext = extractParentContext(headers);
        await withSpan(
          `process ${topic}`,
          {
            kind: SpanKind.CONSUMER,
            attributes: {
              'messaging.system': 'kafka',
              'messaging.destination.name': topic,
              'messaging.consumer.group.name': groupId,
              'messaging.operation.type': 'process',
              'messaging.operation.name': 'process',
              'messaging.kafka.offset': message.offset,
              'messaging.kafka.destination.partition': partition,
            },
            parentContext,
          },
          async () => {
            let value: T;
            let deserializationError: Error | undefined;
            try {
              value = (await this.codec.deserialize(topic, message.value)) as T;
            } catch (error) {
              deserializationError =
                error instanceof Error ? error : new Error(String(error));
              value = message.value as T;
              this.config.logger?.warn(
                {
                  topic,
                  partition,
                  offset: message.offset,
                  err: deserializationError,
                },
                'message deserialization failed; delivering to consumer for DLQ routing',
              );
            }

            const kafkaMessage: KafkaMessage<T> = {
              topic,
              partition,
              key: keyToString(message.key),
              value,
              ...(deserializationError ? { deserializationError } : {}),
              headers,
              offset: message.offset,
              timestamp: message.timestamp,
            };
            await handler(kafkaMessage, context);
          },
        );
      },
      });
    } catch (error) {
      this.consumers.delete(handle);
      await consumer.disconnect().catch(() => {});
      throw toBrokerError('consumer run failed', error);
    }

    return async () => {
      this.consumers.delete(handle);
      // stop() halts the polling/rebalance loop gracefully before the native
      // handle is torn down; a plain disconnect() can lose the final
      // offset commit and linger in rebalances.
      await consumer.stop?.().catch(() => {});
      await consumer.disconnect();
    };
  }

  async consumeFromNow<T>(
    topics: string[],
    handler: ConsumeHandler<T>,
    options: ConsumeOptions = {},
  ): Promise<Disposer> {
    return this.consume(topics, handler, { ...options, fromBeginning: false });
  }

  /**
   * Transactions are serialized per adapter: a second `beginTransaction()`
   * waits until the active transaction commits or aborts. The transactional
   * producer allows only one in-flight transaction, so concurrent begins
   * would otherwise corrupt each other's state. `options.timeoutMs`, when
   * given, auto-aborts a transaction that is neither committed nor aborted
   * within the budget (and releases the slot).
   */
  async beginTransaction(options?: TransactionOptions): Promise<MessageTransaction> {
    const release = await this.acquireTransactionSlot();
    this.activeTxRelease = release;
    let settled = false;
    const settle = (): void => {
      if (settled) return;
      settled = true;
      if (this.activeTxRelease === release) this.activeTxRelease = undefined;
      release();
    };

    try {
      const producer = await this.getTransactionalProducer();
      const tx = await producer.transaction();

      let timer: ReturnType<typeof setTimeout> | undefined;
      if (options?.timeoutMs !== undefined && options.timeoutMs > 0) {
        timer = setTimeout(() => {
          void tx
            .abort()
            .catch(() => {})
            .finally(() => settle());
        }, options.timeoutMs);
        timer.unref?.();
      }
      const clearTimer = (): void => {
        if (timer) clearTimeout(timer);
      };

      return {
        produce: async <T>(topic: string, value: T, produceOptions: ProduceOptions = {}) => {
          try {
            return await withSpan(
              `publish ${topic}`,
              {
                kind: SpanKind.PRODUCER,
                attributes: {
                  'messaging.system': 'kafka',
                  'messaging.destination.name': topic,
                  'messaging.operation.type': 'publish',
                  'messaging.operation.name': 'publish',
                },
              },
              async () => {
                const [record] = await tx.send({
                  topic,
                  messages: [
                    {
                      value: await this.codec.serialize(topic, value),
                      key: produceOptions.key ?? null,
                      headers: toKafkaHeaders(injectTraceContext(produceOptions.headers)),
                      partition: produceOptions.partition,
                    },
                  ],
                });
                if (!record) {
                  throw new BrokerError(
                    `transaction produce to "${topic}" failed: no metadata returned`,
                  );
                }

                // Mirrors `produce`: the driver's KafkaJS facade reports the
                // produced offset in `baseOffset`.
                return {
                  topic: record.topicName,
                  partition: record.partition,
                  offset: record.baseOffset?.toString() ?? record.offset ?? '',
                };
              },
            );
          } catch (error) {
            await this.resetTxProducerIfFatal(error);
            throw toBrokerError(`transaction produce to "${topic}" failed`, error);
          }
        },
        commit: async () => {
          try {
            await tx.commit();
          } catch (error) {
            await this.resetTxProducerIfFatal(error);
            throw toBrokerError('transaction commit failed', error);
          } finally {
            clearTimer();
            settle();
          }
        },
        abort: async () => {
          try {
            await tx.abort();
          } catch (error) {
            await this.resetTxProducerIfFatal(error);
            throw toBrokerError('transaction abort failed', error);
          } finally {
            clearTimer();
            settle();
          }
        },
      };
    } catch (error) {
      settle();
      throw toBrokerError('beginTransaction failed', error);
    }
  }

  private async acquireTransactionSlot(): Promise<() => void> {
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const previous = this.txQueueTail;
    this.txQueueTail = previous.then(() => gate);
    await previous;
    return release;
  }

  /**
   * Fatal transactional errors (producer fencing, librdkafka fatal state,
   * invalid transaction state) leave the transactional producer unusable;
   * drop it so the next `getTransactionalProducer()` recreates a fresh one
   * instead of failing every subsequent transaction forever.
   */
  private async resetTxProducerIfFatal(error: unknown): Promise<void> {
    if (!isFatalTxError(error)) return;
    const producer = this.txProducer;
    this.txProducer = undefined;
    this.txProducerConnected = false;
    this.txProducerConnectPromise = undefined;
    if (producer) await producer.disconnect().catch(() => {});
  }

  private async getProducer(): Promise<KafkaJS.Producer> {
    await this.ensureReady();
    if (!this.producer) {
      this.producer = this.kafka!.producer({
        kafkaJS: {
          idempotent: true,
          acks: -1,
          allowAutoTopicCreation: false,
        },
      });
    }
    if (!this.producerConnected) {
      // Coalesce concurrent first-use connects onto one attempt; on failure
      // destroy the half-open handle so the next caller starts clean instead
      // of wedging on a broken native producer.
      const producer = this.producer;
      this.producerConnectPromise ??= producer
        .connect()
        .then(() => {
          this.producerConnected = true;
        })
        .catch(async (error: unknown) => {
          this.producerConnectPromise = undefined;
          if (this.producer === producer) {
            this.producer = undefined;
            this.producerConnected = false;
          }
          await producer.disconnect().catch(() => {});
          throw error;
        });
      await this.producerConnectPromise;
    }
    return this.producer;
  }

  private async getTransactionalProducer(): Promise<KafkaJS.Producer> {
    await this.ensureReady();
    if (!this.txProducer) {
      this.txProducer = this.kafka!.producer({
        kafkaJS: {
          idempotent: true,
          acks: -1,
          transactionalId: `${this.config.connection.clientId}-tx`,
          allowAutoTopicCreation: false,
        },
      });
    }
    if (!this.txProducerConnected) {
      const producer = this.txProducer;
      this.txProducerConnectPromise ??= producer
        .connect()
        .then(() => {
          this.txProducerConnected = true;
        })
        .catch(async (error: unknown) => {
          this.txProducerConnectPromise = undefined;
          if (this.txProducer === producer) {
            this.txProducer = undefined;
            this.txProducerConnected = false;
          }
          await producer.disconnect().catch(() => {});
          throw error;
        });
      await this.txProducerConnectPromise;
    }
    return this.txProducer;
  }

  private async getAdmin(): Promise<KafkaJS.Admin> {
    await this.ensureReady();
    if (!this.admin) {
      this.admin = this.kafka!.admin();
    }
    if (!this.adminConnected) {
      const admin = this.admin;
      this.adminConnectPromise ??= admin
        .connect()
        .then(() => {
          this.adminConnected = true;
        })
        .catch(async (error: unknown) => {
          this.adminConnectPromise = undefined;
          if (this.admin === admin) {
            this.admin = undefined;
            this.adminConnected = false;
          }
          await admin.disconnect().catch(() => {});
          throw error;
        });
      await this.adminConnectPromise;
    }
    return this.admin;
  }

  private async ensureReady(): Promise<void> {
    if (this.connected) return;
    if (!this.config.autoConnect) {
      throw new BrokerStateError('Broker is not connected. Call connect() first.');
    }
    await this.connect();
  }

  private defaultGroupId(): string {
    return `${this.config.connection.clientId}-consumer`;
  }

  private buildGlobalConfig(): KafkaJS.CommonConstructorConfig {
    const { connection } = this.config;
    const config: KafkaJS.CommonConstructorConfig = {
      'bootstrap.servers': connection.brokers.join(','),
      'client.id': connection.clientId,
      'security.protocol': connection.sasl
        ? connection.ssl
          ? SECURITY_PROTOCOL_SASL_SSL
          : SECURITY_PROTOCOL_SASL
        : connection.ssl
          ? SECURITY_PROTOCOL_SSL
          : SECURITY_PROTOCOL_PLAIN,
    };

    if (connection.sasl) {
      config['sasl.mechanisms'] = connection.sasl.mechanism ?? 'PLAIN';
      config['sasl.username'] = connection.sasl.username;
      config['sasl.password'] = connection.sasl.password;
    }

    if (connection.ssl && typeof connection.ssl === 'object') {
      const ssl = connection.ssl;
      if (ssl.caPem) config['ssl.ca.pem'] = ssl.caPem;
      else if (ssl.ca) config['ssl.ca.location'] = ssl.ca;
      if (ssl.certPem) config['ssl.certificate.pem'] = ssl.certPem;
      else if (ssl.cert) config['ssl.certificate.location'] = ssl.cert;
      if (ssl.keyPem) config['ssl.key.pem'] = ssl.keyPem;
      else if (ssl.key) config['ssl.key.location'] = ssl.key;
      if (ssl.keyPassword) config['ssl.key.password'] = ssl.keyPassword;
    }

    // NOTE: never pass `logger: undefined` — the driver checks `hasOwn` and
    // would then call `setLogLevel()` on `undefined`.
    config.kafkaJS = {
      brokers: connection.brokers,
      ...(this.config.logger
        ? { logger: toBrokerLogger(this.config.logger) }
        : {}),
    };

    return config;
  }
}
