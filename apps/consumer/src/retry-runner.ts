import type { ConsumeContext, ConsumeHandler } from '@typekafka/broker';
import { TOPIC_ORDER_CREATED } from '@typekafka/domain';
import type {
  AppLogger,
  DlqManager,
  IdempotencyFilter,
  RetryTopicScheduler,
  TelemetryClient,
} from '@typekafka/infra';
import {
  extractMessageMeta,
  runHandlerWithRetry,
  safeDeadLetter,
  type ConsumerMetrics,
} from './pipeline-shared.js';
import type { HandlerMeta } from './handler-runner.js';

export type { ConsumerMetrics } from './pipeline-shared.js';

export interface RetryHandlerConfig<T> {
  /**
   * Validates/transforms the raw payload before calling `handler`. Receives
   * the original source topic (from the `retry.original-topic` header) so the
   * runner can parse a parked message with the schema of the topic it was
   * first published to — not a hard-coded one.
   */
  parse: (value: unknown, originalTopic: string) => T;
  /** Business handler, receives the validated payload plus broker coordinates. */
  handler: (payload: T, meta: HandlerMeta) => Promise<void> | void;
  /** In-process retry attempts per retry-topic delivery. Defaults to 2. */
  attempts?: number;
  baseDelayMs?: number;
  /** Optional telemetry emitter; each pipeline step publishes an event. */
  telemetry?: TelemetryClient;
  /** Consumer group id, used in telemetry copy and idempotency scoping. */
  groupId?: string;
  /** Optional prometheus metrics; skipped when not provided. */
  metrics?: ConsumerMetrics;
  /** Optional idempotency filter; skips already-processed event ids. */
  idempotency?: IdempotencyFilter;
  /** Permanent-error predicate forwarded to the in-process retry loop. */
  shouldRetry?: (error: unknown) => boolean;
}

/**
 * Wraps a single handler with the retry-topic delivery pipeline:
 *
 *   1. parse  -> schema validation (invalid messages go straight to DLQ,
 *                attributed to their TRUE originating topic)
 *   2. retry  -> exponential backoff for transient failures
 *   3. route  -> re-schedule onto the next delay tier, or dead-letter at
 *                max deliveries (checked FIRST — no parking, no unbounded
 *                requeue: the tier topic encodes the wait)
 *   4. commit -> offset committed only after the outcome is published;
 *                metrics/telemetry fire strictly after broker writes
 *
 * There is deliberately NO park/sleep/requeue step any more: delayed
 * delivery is the tier topic's job, so this handler never blocks a
 * partition on a timer and `max.poll.interval.ms` is never breached by
 * parked messages.
 */
export function createRetryTopicRunner<T>(
  scheduler: RetryTopicScheduler,
  dlq: DlqManager,
  config: RetryHandlerConfig<T>,
  logger: AppLogger,
): ConsumeHandler<unknown> {
  const attempts = config.attempts ?? 2;
  const baseDelayMs = config.baseDelayMs ?? 100;

  return async (message, context: ConsumeContext) => {
    const meta = extractMessageMeta(message);
    const telemetry = config.telemetry;
    const metrics = config.metrics;
    const idempotency = config.idempotency;
    const groupLabel = config.groupId ?? 'consumer';
    // The topic the message was first published to (carried on the
    // `retry.original-topic` header). Used to parse the parked payload with
    // the correct schema instead of assuming a single source topic.
    const originalTopic = scheduler.parseOriginalTopic(message.headers) ?? TOPIC_ORDER_CREATED;
    const { retryCount } = scheduler.parseRetryHeaders(message.headers);

    // --- 1. parse / validate ---
    let payload: T;
    try {
      if (message.deserializationError) throw message.deserializationError;
      payload = config.parse(message.value, originalTopic);
    } catch (error) {
      logger.warn(
        {
          topic: message.topic,
          partition: message.partition,
          offset: message.offset,
          retryCount,
          err: error,
        },
        'invalid retry message, sending to DLQ',
      );
      await safeDeadLetter(dlq, message, error, retryCount, logger, {
        consumerGroup: groupLabel,
        originTopic: originalTopic,
      });
      metrics?.dlqTotal.labels({ topic: message.topic }).inc();
      await telemetry?.emit({
        type: 'invalid-to-dlq',
        topic: message.topic,
        eventId: meta.eventId,
        orderId: meta.orderId,
        partition: message.partition,
        offset: message.offset,
        message: 'Retry payload failed schema validation — sent straight to DLQ',
        concept: 'schema-validation',
      });
      await context.commit();
      return;
    }

    // --- idempotency guard (scoped atomic claim; topic = ORIGINAL topic so
    // the same event re-delivered on a later tier is still deduped) ---
    let idemClaimed = false;
    if (meta.eventId !== 'unknown' && idempotency) {
      idemClaimed = await idempotency.tryAcquire(groupLabel, originalTopic, meta.eventId);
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
        return;
      }
    }
    const releaseIdem = async (): Promise<void> => {
      if (idemClaimed && idempotency && meta.eventId !== 'unknown') {
        await idempotency.release(groupLabel, originalTopic, meta.eventId);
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
      message: `Retry message delivered to consumer group '${groupLabel}'`,
      concept: 'retry-topic',
    });

    // --- 2. retry business handler ---
    try {
      await runHandlerWithRetry({
        message,
        meta,
        handler: async () => {
          await config.handler(payload, {
            topic: message.topic,
            partition: message.partition,
            offset: message.offset,
            key: message.key,
          });
        },
        attempts,
        baseDelayMs,
        metrics,
        telemetry,
        logger,
        retryLogMessage: 'retry handler failed, will retry',
        shouldRetry: config.shouldRetry,
      });
    } catch (error) {
      // --- 3. exhausted: dead-letter at max deliveries, else next tier ---
      if (scheduler.isMaxRetries(retryCount)) {
        logger.error(
          {
            topic: message.topic,
            partition: message.partition,
            offset: message.offset,
            retryCount,
            err: error,
          },
          'retry message exhausted max deliveries, sending to DLQ',
        );
        await safeDeadLetter(dlq, message, error, retryCount, logger, {
          consumerGroup: groupLabel,
          originTopic: originalTopic,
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
        return;
      }

      logger.warn(
        {
          topic: message.topic,
          partition: message.partition,
          offset: message.offset,
          retryCount,
          err: error,
        },
        'retry handler exhausted, re-scheduling on next retry tier',
      );
      await scheduler.schedule(message, error, retryCount);
      await releaseIdem();
      await telemetry?.emit({
        type: 'retry-scheduled',
        topic: message.topic,
        eventId: meta.eventId,
        orderId: meta.orderId,
        partition: message.partition,
        offset: message.offset,
        message: 'Handler exhausted retries — re-scheduled on the next retry tier',
        concept: 'scheduled-retry',
      });
      await context.commit();
      return;
    }

    // --- 4. commit on success ---
    if (idemClaimed && idempotency && meta.eventId !== 'unknown') {
      await idempotency.complete(groupLabel, originalTopic, meta.eventId);
    }
    await context.commit();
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
}
