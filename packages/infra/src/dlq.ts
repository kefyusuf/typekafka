import type { IMessageBroker, KafkaMessage } from '@typekafka/broker';
import { DLQ_TOPIC } from '@typekafka/domain';

export interface DlqEntry {
  topic: string;
  partition: number;
  offset: string;
  key: string | null;
  error: string;
  errorType: string;
  attempts: number;
  failedAt: string;
  original: unknown;
  /** True originating topic (for retry-topic DLQs: retry.original-topic, not the tier topic). */
  originTopic?: string;
  /** Original broker timestamp of the failed record, when available. */
  timestamp?: string;
  /** Original record headers, preserved for correlation/replay. */
  headers?: Record<string, string | string[]>;
  /** Consumer group that failed the record, when known. */
  consumerGroup?: string;
  /** Sanitized (truncated) stack trace of the failure, when available. */
  errorStack?: string;
  /** Sanitized cause chain message, when the error has a cause. */
  errorCause?: string;
}

export interface DlqManagerOptions {
  topic?: string;
  consumerGroup?: string;
}

export interface DeadLetterOptions {
  consumerGroup?: string;
  /** Override the originating topic (retry runner passes retry.original-topic). */
  originTopic?: string;
}

function sanitizeStack(error: unknown): string | undefined {
  if (!(error instanceof Error) || !error.stack) return undefined;
  return error.stack.slice(0, 4000);
}

function describeUnknown(value: unknown): string {
  if (value instanceof Error) return value.message;
  switch (typeof value) {
    case 'string':
    case 'number':
    case 'boolean':
    case 'bigint':
      return String(value);
    default:
      return Object.prototype.toString.call(value);
  }
}

function sanitizeCause(error: unknown): string | undefined {
  if (!(error instanceof Error)) return undefined;
  const cause = (error as { cause?: unknown }).cause;
  if (cause === undefined || cause === null) return undefined;
  return describeUnknown(cause).slice(0, 1000);
}

/**
 * Make an arbitrary failed payload safe to embed in a JSON DLQ entry.
 *
 * - Raw bytes (a message that failed Avro deserialization) become an explicit
 *   base64 marker object instead of Node's `{type:'Buffer',data:[...]}`
 *   encoding or a codec error.
 * - Values JSON cannot encode (circular refs, BigInt, `undefined`) degrade to
 *   a descriptive string instead of failing the dead-letter write itself —
 *   losing the DLQ record would also lose the source offset advance.
 */
export function toDlqSafeOriginal(value: unknown): unknown {
  if (value === null || value === undefined) return null;
  if (Buffer.isBuffer(value)) {
    return { __raw: 'base64', data: value.toString('base64') };
  }
  try {
    if (JSON.stringify(value) === undefined) return describeUnknown(value);
  } catch {
    return `[unserializable payload: ${Object.prototype.toString.call(value)}]`;
  }
  return value;
}

/**
 * Writes failed messages to a dead-letter topic so they are never silently
 * dropped. Keeps the original payload plus diagnostics for offline replay.
 */
export class DlqManager {
  private readonly topic: string;
  private readonly consumerGroup?: string;

  constructor(
    private readonly broker: IMessageBroker,
    options: DlqManagerOptions = {},
  ) {
    this.topic = options.topic ?? DLQ_TOPIC;
    this.consumerGroup = options.consumerGroup;
  }

  get topicName(): string {
    return this.topic;
  }

  async ensureTopic(): Promise<void> {
    await this.broker.createTopics([
      { name: this.topic, numPartitions: 3, replicationFactor: 1 },
    ]);
  }

  async deadLetter(
    message: KafkaMessage<unknown>,
    error: unknown,
    attempts: number,
    options: DeadLetterOptions = {},
  ): Promise<void> {
    const originTopic = options.originTopic ?? message.topic ?? 'unknown';
    const consumerGroup = options.consumerGroup ?? this.consumerGroup;
    const entry: DlqEntry = {
      topic: message.topic ?? 'unknown',
      partition: message.partition,
      offset: message.offset,
      key: message.key,
      error: error instanceof Error ? error.message : String(error),
      errorType: error instanceof Error ? error.name : 'UnknownError',
      attempts,
      failedAt: new Date().toISOString(),
      original: toDlqSafeOriginal(message.value),
      originTopic,
      timestamp: message.timestamp,
      headers: message.headers,
      consumerGroup,
      errorStack: sanitizeStack(error),
      errorCause: sanitizeCause(error),
    };

    await this.broker.produce(this.topic, entry, {
      key: message.key ?? undefined,
      headers: {
        'dlq.original-topic': originTopic,
        'dlq.error-type': entry.errorType,
        ...(consumerGroup ? { 'dlq.consumer-group': consumerGroup } : {}),
      },
    });
  }
}
