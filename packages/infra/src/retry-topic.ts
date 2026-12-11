import type { IMessageBroker, KafkaMessage } from '@typekafka/broker';
import { RETRY_TOPIC } from '@typekafka/domain';

export const RETRY_COUNT_HEADER = 'retry-count';
export const NEXT_DELIVER_AT_HEADER = 'next-deliver-at';
export const RETRY_ORIGINAL_TOPIC_HEADER = 'retry.original-topic';
export const RETRY_ERROR_HEADER = 'retry.error';
export const RETRY_ERROR_TYPE_HEADER = 'retry.error-type';
export const RETRY_DELAY_MS_HEADER = 'retry.delay-ms';

export interface RetryTopicPolicy {
  /** Escalating delays (ms) before each retry-topic delivery. Default [2000, 10000, 60000]. */
  delaysMs?: number[];
  /** Max retry-topic deliveries before DLQ. Defaults to delaysMs.length. */
  maxDeliveries?: number;
}

export const DEFAULT_RETRY_DELAYS_MS = [2_000, 10_000, 60_000];

export interface RetryHeaders {
  retryCount: number;
  nextDeliverAtMs: number;
}

/** Tier topic name for a delay: 2000 -> "orders.retry.2s", 250 -> "orders.retry.250ms". */
export function retryTierTopic(baseTopic: string, delayMs: number): string {
  const suffix = delayMs >= 1000 ? `${delayMs / 1000}s` : `${delayMs}ms`;
  return `${baseTopic}.${suffix}`;
}

/**
 * Schedules failed messages onto **tiered fixed-delay retry topics**
 * (`orders.retry.2s`, `.10s`, `.60s`) rather than one topic with
 * in-consumer parking.
 *
 * Why tiers: the previous design slept inside `eachMessage` and re-produced
 * not-yet-due messages roughly once per second — hundreds of parked
 * messages breached `max.poll.interval.ms` (rebalance storms) and a 60s
 * delay cost ~60x write amplification, with unbounded requeue loops on
 * future timestamps. With tiers the wait is encoded by topic choice: a
 * message published to the 60s tier simply sits there until consumed, and
 * consumption is immediate (no sleep, no park check, no requeue hop).
 * Bounded by `maxDeliveries`: the runner DLQs at the max BEFORE any
 * parking/scheduling decision, so no timestamp can loop forever.
 *
 * Headers: original message headers are preserved (only the `retry.*` keys
 * are overwritten), plus retry-count, original topic, nominal tier delay,
 * the jittered next-deliver-at estimate, and sanitized error metadata.
 * Jitter (±10% around the tier nominal, recorded in `next-deliver-at`)
 * decorrelates herd retries after outages; the tier itself is the actual
 * wait granularity.
 */
export class RetryTopicScheduler {
  private readonly baseTopic: string;
  private readonly delaysMs: number[];
  private readonly max: number;

  constructor(
    private readonly broker: IMessageBroker,
    options?: { topic?: string; policy?: RetryTopicPolicy },
  ) {
    this.baseTopic = options?.topic ?? RETRY_TOPIC;
    this.delaysMs = options?.policy?.delaysMs ?? DEFAULT_RETRY_DELAYS_MS;
    this.max = options?.policy?.maxDeliveries ?? this.delaysMs.length;
  }

  /** Base retry topic name (legacy single-topic deployments). */
  get topicName(): string {
    return this.baseTopic;
  }

  /** Tiered fixed-delay topics, in escalation order. */
  get tierTopics(): string[] {
    return this.delaysMs.map((delay) => retryTierTopic(this.baseTopic, delay));
  }

  get maxDeliveries(): number {
    return this.max;
  }

  nextDelayMs(priorDeliveries: number): number {
    const index = Math.min(Math.max(0, priorDeliveries), this.delaysMs.length - 1);
    return this.delaysMs[index] ?? 0;
  }

  /** Tier topic a message with `priorDeliveries` past deliveries belongs on. */
  topicForRetry(priorDeliveries: number): string {
    const index = Math.min(Math.max(0, priorDeliveries), this.delaysMs.length - 1);
    return this.tierTopics[index] ?? this.baseTopic;
  }

  isMaxRetries(retryCount: number): boolean {
    return retryCount >= this.max;
  }

  parseRetryHeaders(headers?: Record<string, string | string[]>): RetryHeaders {
    const rawCount = pickHeader(headers, RETRY_COUNT_HEADER);
    const rawNext = pickHeader(headers, NEXT_DELIVER_AT_HEADER);

    let retryCount = 0;
    if (rawCount !== undefined) {
      const parsedCount = parseInt(rawCount, 10);
      if (Number.isFinite(parsedCount) && rawCount.trim() !== '') retryCount = parsedCount;
    }
    retryCount = Math.max(0, retryCount);

    let nextDeliverAtMs = 0;
    if (rawNext !== undefined) {
      const asNumber = Number(rawNext);
      if (Number.isFinite(asNumber) && rawNext.trim() !== '') {
        nextDeliverAtMs = asNumber;
      } else {
        const parsed = Date.parse(rawNext);
        if (Number.isFinite(parsed)) nextDeliverAtMs = parsed;
      }
    }

    return { retryCount, nextDeliverAtMs: Math.max(0, nextDeliverAtMs) };
  }

  /**
   * @deprecated Parking is gone with tiered topics (the tier encodes the
   * wait). Retained for API compatibility with older consumers/tests; new
   * code should rely on topic choice, not park arithmetic.
   */
  parkDelayMs(retryCount: number, nextDeliverAtMs: number, nowMs?: number): number {
    return Math.max(0, nextDeliverAtMs - (nowMs ?? Date.now()));
  }

  /** Read the original source topic a retry message was parked from. */
  parseOriginalTopic(headers?: Record<string, string | string[]>): string | undefined {
    return pickHeader(headers, RETRY_ORIGINAL_TOPIC_HEADER);
  }

  isRetryTopic(topic: string): boolean {
    return topic === this.baseTopic || this.tierTopics.includes(topic);
  }

  async ensureTopic(): Promise<void> {
    await this.broker.createTopics(
      this.tierTopics.map((name) => ({ name, numPartitions: 3, replicationFactor: 1 })),
    );
  }

  private resolveOriginalTopic(message: KafkaMessage<unknown>): string {
    if (this.isRetryTopic(message.topic)) {
      return this.parseOriginalTopic(message.headers) ?? message.topic;
    }
    // A source-provided retry.original-topic must not override the topic we
    // actually consumed the message from.
    return message.topic;
  }

  private jitteredDelayMs(nominalDelayMs: number): number {
    // ±10% jitter decorrelates retry herds after an outage.
    return Math.round(nominalDelayMs * (0.9 + Math.random() * 0.2));
  }

  /**
   * Publish `message` to the tier topic for its next delivery
   * (`priorDeliveries` earlier retry-topic deliveries), escalating the
   * retry count. Original headers are preserved; only `retry.*` keys are
   * overwritten. `error` metadata is attached (sanitized/truncated).
   */
  async schedule(
    message: KafkaMessage<unknown>,
    error: unknown,
    priorDeliveries: number,
  ): Promise<void> {
    const retryCount = priorDeliveries + 1;
    const delayMs = this.nextDelayMs(priorDeliveries);
    const topic = this.topicForRetry(priorDeliveries);
    const nextDeliverAt = new Date(Date.now() + this.jitteredDelayMs(delayMs)).toISOString();
    const errorMessage = error instanceof Error ? error.message : String(error);

    await this.broker.produce(topic, message.value, {
      key: message.key ?? undefined,
      headers: {
        ...(message.headers ?? {}),
        [RETRY_COUNT_HEADER]: String(retryCount),
        [NEXT_DELIVER_AT_HEADER]: nextDeliverAt,
        [RETRY_ORIGINAL_TOPIC_HEADER]: this.resolveOriginalTopic(message),
        [RETRY_DELAY_MS_HEADER]: String(delayMs),
        [RETRY_ERROR_TYPE_HEADER]: error instanceof Error ? error.name : 'UnknownError',
        [RETRY_ERROR_HEADER]: errorMessage.slice(0, 256),
      },
    });
  }

  /**
   * Re-publish `message` onto its tier topic WITHOUT escalating the retry
   * count. Retained for API compatibility; the tiered runner no longer
   * parks messages, so new code should not need this. The max-deliveries
   * bound is enforced by callers via {@link isMaxRetries} BEFORE parking —
   * a message at max retries must go to the DLQ, never back here.
   */
  async requeue(
    message: KafkaMessage<unknown>,
    retryCount: number,
    nextDeliverAtMs: number,
  ): Promise<void> {
    await this.broker.produce(this.topicForRetry(Math.max(0, retryCount - 1)), message.value, {
      key: message.key ?? undefined,
      headers: {
        ...(message.headers ?? {}),
        [RETRY_COUNT_HEADER]: String(retryCount),
        [NEXT_DELIVER_AT_HEADER]: new Date(nextDeliverAtMs).toISOString(),
        [RETRY_ORIGINAL_TOPIC_HEADER]: this.resolveOriginalTopic(message),
      },
    });
  }
}

function pickHeader(
  headers: Record<string, string | string[]> | undefined,
  name: string,
): string | undefined {
  const value = headers?.[name];
  if (value === undefined || value === null) return undefined;
  return Array.isArray(value) ? (value[0] as string | undefined) : value;
}

export function createRetryTopicScheduler(
  broker: IMessageBroker,
  options?: { topic?: string; policy?: RetryTopicPolicy },
): RetryTopicScheduler {
  return new RetryTopicScheduler(broker, options);
}
