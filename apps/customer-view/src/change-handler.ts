import type { ConsumeHandler, KafkaMessage } from '@typekafka/broker';
import { CustomerUpdatedSchema, type CustomerUpdated } from '@typekafka/domain';
import type { AppLogger } from '@typekafka/infra';
import type { CustomerStore } from './customer-store.js';

/**
 * Tracks replay catch-up against the end offsets captured at startup.
 * A partition is caught up once the last consumed offset reaches
 * `endOffset - 1` (end offsets are exclusive high watermarks); partitions
 * that were empty at startup (end 0) are trivially caught up.
 */
export class ReplayProgress {
  private readonly seen = new Map<number, string>();

  constructor(private readonly endOffsets: Map<number, string>) {}

  observe(partition: number, offset: string): void {
    this.seen.set(partition, offset);
  }

  get caughtUp(): boolean {
    for (const [partition, end] of this.endOffsets) {
      if (end === '0') continue;
      const last = this.seen.get(partition);
      if (last === undefined) return false;
      if (BigInt(last) + 1n < BigInt(end)) return false;
    }
    return true;
  }
}

export interface CustomerChangeHandlerDeps {
  store: CustomerStore;
  logger: AppLogger;
  progress?: ReplayProgress;
  /** Observability hook (metrics / debug log), invoked per handled record. */
  afterRecord?: (
    message: KafkaMessage<CustomerUpdated | null>,
    durationMs: number,
  ) => void;
}

/**
 * Consume handler for the compacted `customers` changelog.
 *
 * Safety rules (a poison record must never crash or stall the loop):
 * - deserialization failures, unkeyed records, and schema-invalid payloads
 *   are logged and skipped (offset still committed — the record is
 *   quarantined by virtue of being skipped with a loud warning);
 * - tombstones (`null` value with a key) take the normal delete path;
 * - every record is committed manually after its apply/skip decision.
 */
export function createCustomerChangeHandler(
  deps: CustomerChangeHandlerDeps,
): ConsumeHandler<CustomerUpdated | null> {
  const { store, logger, progress, afterRecord } = deps;

  return async (message, context) => {
    const startedAt = performance.now();
    try {
      if (message.deserializationError) {
        logger.warn(
          { topic: message.topic, partition: message.partition, offset: message.offset, err: message.deserializationError },
          'customer changelog record failed deserialization; skipping',
        );
        return;
      }
      if (message.key === null) {
        logger.warn(
          { topic: message.topic, partition: message.partition, offset: message.offset },
          'customer changelog record without key; skipping (records must be keyed by customerId)',
        );
        return;
      }
      if (message.value === null) {
        store.apply(message);
        return;
      }
      const parsed = CustomerUpdatedSchema.safeParse(message.value);
      if (!parsed.success) {
        logger.warn(
          {
            topic: message.topic,
            partition: message.partition,
            offset: message.offset,
            customerId: message.key,
            issues: parsed.error.issues,
          },
          'customer changelog record failed schema validation; skipping',
        );
        return;
      }
      store.apply({ ...message, value: parsed.data });
    } finally {
      progress?.observe(message.partition, message.offset);
      afterRecord?.(message, performance.now() - startedAt);
      await context.commit();
    }
  };
}
