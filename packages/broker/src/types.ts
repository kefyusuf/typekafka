/**
 * Broker-agnostic message envelope.
 * Each driver adapter is responsible for mapping its native message
 * representation (kafkajs, confluent, in-memory, ...) to this shape.
 */
export interface KafkaMessage<T = unknown> {
  topic: string;
  key: string | null;
  /**
   * The deserialized value.
   *
   * When `deserializationError` is set this holds the *raw* broker payload
   * (Buffer/string) instead of a decoded `T` — handlers must check the error
   * first (the consumer pipeline routes such messages straight to the DLQ).
   */
  value: T;
  /**
   * Set when the codec failed to deserialize the raw payload (e.g. corrupt
   * Avro bytes). Adapters deliver such poison messages to the handler with
   * this error attached instead of throwing out of the consume loop, where
   * the driver would seek back and retry the same offset forever.
   */
  deserializationError?: Error;
  headers?: Record<string, string | string[]>;
  partition: number;
  offset: string;
  timestamp: string;
}

export interface ProduceOptions {
  key?: string | null;
  headers?: Record<string, string | string[]>;
  partition?: number;
}

export interface ProduceResult {
  topic: string;
  partition: number;
  offset: string;
}

export interface ConsumeOptions {
  /**
   * Consumer group id. Confluent driver: real Kafka group membership.
   * In-memory driver: subscriptions are independent (no shared group
   * offsets); the id is recorded for observability only — see the driver
   * capability matrix.
   */
  groupId?: string;
  /** Number of concurrent handler invocations. Defaults to 1. */
  concurrency?: number;
  /** When true, offsets are committed only after the handler resolves. */
  manualCommit?: boolean;
  fromBeginning?: boolean;
  /**
   * Partition assignor strategy names (confluent driver). Defaults to
   * `['cooperative-sticky']`. Ignored by the in-memory driver.
   */
  partitionAssignors?: string[];
}

export interface TopicConfig {
  name: string;
  numPartitions?: number;
  replicationFactor?: number;
  /** Optional per-topic config overrides (retention, cleanup, ...). */
  configEntries?: Record<string, string>;
}

/**
 * A consumer callback. Implementations may call `commit()` to acknowledge
 * the message. When `manualCommit` is disabled, the adapter commits on resolve.
 */
export interface ConsumeContext {
  /** Explicitly acknowledge the message (manual offset commit). */
  commit: () => Promise<void>;
}

export type ConsumeHandler<T> = (
  message: KafkaMessage<T>,
  context: ConsumeContext,
) => Promise<void> | void;

export type Disposer = () => Promise<void>;

export interface TransactionOptions {
  /** Transaction-level timeout in milliseconds. Reserved for driver options. */
  timeoutMs?: number;
}

/**
 * A Kafka transaction. Messages produced inside the transaction become
 * visible to `read_committed` consumers only after `commit()` resolves.
 */
export interface MessageTransaction {
  produce<T>(topic: string, value: T, options?: ProduceOptions): Promise<ProduceResult>;
  commit(): Promise<void>;
  abort(): Promise<void>;
}
