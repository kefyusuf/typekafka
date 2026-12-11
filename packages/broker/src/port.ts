import type {
  ConsumeHandler,
  ConsumeOptions,
  Disposer,
  MessageTransaction,
  ProduceOptions,
  ProduceResult,
  TopicConfig,
  TransactionOptions,
} from './types.js';

/**
 * The broker port (hexagonal architecture).
 *
 * The whole application talks to this interface — never to a concrete
 * Kafka client. Swap the implementation behind `createBroker()` and the
 * domain / apps stay untouched.
 */
export interface IMessageBroker {
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  readonly isConnected: boolean;

  /**
   * Active connectivity probe against the underlying driver (as opposed to
   * `isConnected`, which only reflects local lifecycle state). Optional for
   * custom port implementations. Resolves `false` instead of throwing when
   * the broker is unreachable.
   */
  healthCheck?(): Promise<boolean>;

  createTopics(topics: TopicConfig[]): Promise<void>;
  listTopics(): Promise<string[]>;

  /**
   * High-watermark (end) offset per partition for a topic, as decimal
   * strings. Used by replay consumers (e.g. customer-view) to know when
   * they have caught up to the end of the topic at startup. Optional for
   * custom port implementations.
   */
  fetchPartitionEndOffsets?(topic: string): Promise<Map<number, string>>;

  produce<T>(
    topic: string,
    value: T,
    options?: ProduceOptions,
  ): Promise<ProduceResult>;

  consume<T>(
    topics: string[],
    handler: ConsumeHandler<T>,
    options?: ConsumeOptions,
  ): Promise<Disposer>;

  /** Subscribe, but only deliver messages written after subscription. */
  consumeFromNow<T>(
    topics: string[],
    handler: ConsumeHandler<T>,
    options?: ConsumeOptions,
  ): Promise<Disposer>;

  /**
   * Begin a transaction. Produces via the returned `MessageTransaction` are
   * atomic with `commit()` / `abort()`. Confluent-only: the in-memory driver
   * rejects this with a descriptive error (see the driver capability matrix).
   */
  beginTransaction(options?: TransactionOptions): Promise<MessageTransaction>;
}
