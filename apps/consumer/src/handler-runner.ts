import type { ConsumeContext, ConsumeHandler, IMessageBroker } from '@typekafka/broker';
import type {
  AppLogger,
  IdempotencyFilter,
  RetryTopicScheduler,
  TelemetryClient,
} from '@typekafka/infra';
import { DlqManager } from '@typekafka/infra';
import {
  extractMessageMeta,
  runHandlerWithRetry,
  safeDeadLetter,
  type ConsumerMetrics,
} from './pipeline-shared.js';

export type { ConsumerMetrics } from './pipeline-shared.js';

/** Broker coordinates of the record being handled (for telemetry/handler use). */
export interface HandlerMeta {
  topic: string;
  partition: number;
  offset: string;
  key: string | null;
}

export interface HandlerConfig<T> {
  /** Validates/transforms the raw payload before calling `handler`. */
  parse: (value: unknown) => T;
  /** Business handler, receives the validated payload plus broker coordinates. */
  handler: (payload: T, meta: HandlerMeta) => Promise<void> | void;
  /** Retry attempts before sending to DLQ. Defaults to 3. */
  attempts?: number;
  baseDelayMs?: number;
  /** Optional telemetry emitter; each pipeline step publishes an event. */
  telemetry?: TelemetryClient;
  /** Consumer group id, used in telemetry copy and idempotency scoping. */
  groupId?: string;
  /**
   * Optional scheduler: when set, exhausted retries are published to the
   * tiered retry topics instead of the DLQ (offset committed either way).
   */
  retryScheduler?: RetryTopicScheduler;
  /** Optional prometheus metrics; skipped when not provided. */
  metrics?: ConsumerMetrics;
  /** Optional idempotency filter; skips already-processed event ids. */
  idempotency?: IdempotencyFilter;
  /** Permanent-error predicate: false = fail fast to retry-topic/DLQ (no in-process retries). */
  shouldRetry?: (error: unknown) => boolean;
}

/**
 * Wraps a single handler with the full production pipeline:
 *
 *   1. parse   -> schema validation (invalid messages go straight to DLQ)
 *   2. retry   -> exponential backoff for transient failures
 *   3. dlq     -> dead-letter topic after attempts are exhausted
 *   4. commit  -> offset committed only on success
 *
 * Ordering guarantees: metrics and telemetry for a DLQ/retry transition
 * fire only AFTER the corresponding broker write succeeds; the offset is
 * committed last. Idempotency claims are scoped
 * (consumerGroup, topic, eventId), completed on success, and released
 * after a successful retry-topic/DLQ write so redeliveries can re-acquire.
 */
export function createHandlerRunner<T>(
  broker: IMessageBroker,
  dlq: DlqManager,
  config: HandlerConfig<T>,
  logger: AppLogger,
): ConsumeHandler<unknown> {
  // `broker` is retained for pipeline symmetry with the retry runner and
  // future use (e.g. offsets); the runner itself only needs dlq/scheduler.
  void broker;
  const attempts = config.attempts ?? 3;
  const baseDelayMs = config.baseDelayMs ?? 100;

  return async (message, context: ConsumeContext) => {
    const meta = extractMessageMeta(message);
    const telemetry = config.telemetry;
    const metrics = config.metrics;
    const idempotency = config.idempotency;
    const groupLabel = config.groupId ?? 'consumer';
    const handlerMeta: HandlerMeta = {
      topic: message.topic,
      partition: message.partition,
      offset: message.offset,
      key: message.key,
    };

    const emitCommitted = async (): Promise<void> => {
      await telemetry?.emit({
        type: 'committed',
        topic: message.topic,
        eventId: meta.eventId,
        orderId: meta.orderId,
        partition: message.partition,
        offset: message.offset,
        message: 'Offset committed — message fully processed',
        concept: 'offset-commit',
      });
    };

    // --- 1. parse / validate ---
    let payload: T;
    try {
      // A codec-level failure (e.g. corrupt Avro bytes) is surfaced on the
      // envelope by the adapter; route it through the same DLQ path as a
      // schema validation failure instead of feeding raw bytes to Zod.
      if (message.deserializationError) throw message.deserializationError;
      payload = config.parse(message.value);
    } catch (error) {
      logger.warn(
        {
          topic: message.topic,
          partition: message.partition,
          offset: message.offset,
          err: error,
        },
        'invalid message, sending to DLQ',
      );
      // Write first, then account: metrics/telemetry only after the DLQ
      // record actually landed (safeDeadLetter throws otherwise, leaving
      // the offset uncommitted for redelivery).
      await safeDeadLetter(dlq, message, error, 0, logger, { consumerGroup: groupLabel });
      metrics?.dlqTotal.labels({ topic: message.topic }).inc();
      await telemetry?.emit({
        type: 'invalid-to-dlq',
        topic: message.topic,
        eventId: meta.eventId,
        orderId: meta.orderId,
        partition: message.partition,
        offset: message.offset,
        message: 'Payload failed schema validation — sent straight to DLQ',
        concept: 'schema-validation',
      });
      await context.commit();
      await emitCommitted();
      return;
    }

    // --- idempotency guard (at-least-once safety, atomic claim) ---
    let idemClaimed = false;
    if (meta.eventId !== 'unknown' && idempotency) {
      idemClaimed = await idempotency.tryAcquire(groupLabel, message.topic, meta.eventId);
      if (!idemClaimed) {
        logger.debug(
          { topic: message.topic, partition: message.partition, offset: message.offset, eventId: meta.eventId },
          'duplicate eventId already processed, skipping',
        );
        await telemetry?.emit({
          type: 'duplicate-skipped',
          topic: message.topic,
          eventId: meta.eventId,
          orderId: meta.orderId,
          partition: message.partition,
          offset: message.offset,
          message: 'Duplicate eventId already processed — skipped (idempotency)',
          concept: 'idempotency',
        });
        metrics?.idempotencySkipped.labels({ topic: message.topic }).inc();
        await context.commit();
        await emitCommitted();
        return;
      }
    }
    const releaseIdem = async (): Promise<void> => {
      if (idemClaimed && idempotency && meta.eventId !== 'unknown') {
        await idempotency.release(groupLabel, message.topic, meta.eventId);
        idemClaimed = false;
      }
    };

    metrics?.messagesConsumed.labels({ topic: message.topic }).inc();

    await telemetry?.emit({
      type: 'consumed',
      topic: message.topic,
      eventId: meta.eventId,
      orderId: meta.orderId,
      partition: message.partition,
      offset: message.offset,
      message: `Message delivered to consumer group '${groupLabel}'`,
      concept: 'consumer-group',
    });
    await telemetry?.emit({
      type: 'parsed',
      topic: message.topic,
      eventId: meta.eventId,
      orderId: meta.orderId,
      partition: message.partition,
      offset: message.offset,
      message: 'Payload validated against its Zod schema',
      concept: 'schema-validation',
    });

    // --- 2. retry business handler ---
    try {
      await runHandlerWithRetry({
        message,
        meta,
        handler: async () => {
          await config.handler(payload, handlerMeta);
        },
        attempts,
        baseDelayMs,
        metrics,
        telemetry,
        logger,
        retryLogMessage: 'handler failed, will retry',
        shouldRetry: config.shouldRetry,
      });
    } catch (error) {
      // --- 3. retry topic or dead-letter after retries exhausted ---
      if (config.retryScheduler) {
        logger.warn(
          {
            topic: message.topic,
            partition: message.partition,
            offset: message.offset,
            err: error,
          },
          'handler exhausted retries, scheduling on retry topic',
        );
        await config.retryScheduler.schedule(message, error, 0);
        await releaseIdem();
        await telemetry?.emit({
          type: 'retry-scheduled',
          topic: message.topic,
          eventId: meta.eventId,
          orderId: meta.orderId,
          partition: message.partition,
          offset: message.offset,
          message: 'Handler exhausted in-process retries — published to a tiered retry topic',
          concept: 'scheduled-retry',
        });
        await context.commit();
        await emitCommitted();
        return;
      }
      logger.error(
        {
          topic: message.topic,
          partition: message.partition,
          offset: message.offset,
          err: error,
        },
        'handler exhausted retries, sending to DLQ',
      );
      await safeDeadLetter(dlq, message, error, attempts, logger, {
        consumerGroup: groupLabel,
      });
      await releaseIdem();
      metrics?.dlqTotal.labels({ topic: message.topic }).inc();
      await telemetry?.emit({
        type: 'dead-lettered',
        topic: message.topic,
        eventId: meta.eventId,
        orderId: meta.orderId,
        partition: message.partition,
        offset: message.offset,
        message: 'Handler exhausted retries — message sent to orders.dlq',
        concept: 'dead-letter-queue',
      });
      await context.commit();
      await emitCommitted();
      return;
    }

    // --- 4. commit on success ---
    // Complete the idempotency claim only after successful processing so a
    // concurrent redelivery during handling is suppressed as in-flight.
    if (idemClaimed && idempotency && meta.eventId !== 'unknown') {
      await idempotency.complete(groupLabel, message.topic, meta.eventId);
    }
    await context.commit();
    await emitCommitted();
  };
}
