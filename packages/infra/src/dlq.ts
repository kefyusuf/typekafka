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
}

export interface DlqManagerOptions {
  topic?: string;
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
    if (JSON.stringify(value) === undefined) return String(value);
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

  constructor(
    private readonly broker: IMessageBroker,
    options: DlqManagerOptions = {},
  ) {
    this.topic = options.topic ?? DLQ_TOPIC;
  }

  get topicName(): string {
    return this.topic;
  }

  async ensureTopic(): Promise<void> {
    await this.broker.createTopics([
      { name: this.topic, numPartitions: 3, replicationFactor: 1 },
    ]);
  }

  async deadLetter(message: KafkaMessage<unknown>, error: unknown, attempts: number): Promise<void> {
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
    };

    await this.broker.produce(this.topic, entry, {
      key: message.key ?? undefined,
      headers: {
        'dlq.original-topic': message.topic ?? '',
        'dlq.error-type': entry.errorType,
      },
    });
  }
}
