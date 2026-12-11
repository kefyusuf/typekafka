# ADR-0006: Tiered fixed-delay retry topics (supersedes ADR-0003 parking)

- Status: Accepted
- Date: 2026-12-11
- Supersedes: ADR-0003 (retry-topic delayed-requeue parking)

## Context

ADR-0003 replaced in-handler `sleep(backoff)` with a throttled requeue:
not-yet-due messages were slept up to 1s in `eachMessage`, re-produced to
`orders.retry`, and redelivered. Measured against production-shaped load
this design has three structural defects:

1. **Poll-interval breaches.** With hundreds of parked messages, each
   holding its partition delivery for up to 1s of sleep before requeue,
   total in-handler time exceeds Kafka's default
   `max.poll.interval.ms` (300s), triggering rebalance storms.
2. **Write amplification.** A message delayed by 60s is re-produced
   roughly once per second (≈60 publishes, plus ≈60 telemetry emits and
   log lines) before it is ever processed.
3. **Unbounded loops.** The park check ran before the max-deliveries
   check and `parkMs` was unbounded, so a future/corrupt
   `next-deliver-at` (clock skew) requeued forever — contradicting
   ADR-0003's own boundedness claim.

## Decision

Replace the single `orders.retry` topic + parking with **tiered
fixed-delay topics**: `orders.retry.2s`, `orders.retry.10s`,
`orders.retry.60s` (`RetryTopicScheduler.topicForRetry`). The tier encodes
the wait, so:

- `schedule()` publishes directly to the tier for the next delivery;
  consumption is immediate — no sleep, no park check, no requeue hop.
- Max-deliveries is checked before any scheduling decision in the runner;
  at max, the message dead-letters attributed to its true originating
  topic. No timestamp can loop forever.
- Original headers are preserved (only `retry.*` keys overwritten), error
  metadata is attached (`retry.error`, `retry.error-type`), and the
  `next-deliver-at` header carries a ±10% jittered estimate for
  observability/herd decorrelation (the tier is the actual wait).
- The consumer subscribes to all pipeline topics (source + tiers) with a
  **single** consumer/group and dispatches by topic, instead of three
  consumers sharing one group id across disjoint subscriptions.

`RetryTopicScheduler.requeue()` and `parkDelayMs()` are retained as
deprecated API for compatibility but are unused by the runner.

## Consequences

- Retry latency granularity is the tier set (2s/10s/60s) rather than
  arbitrary timestamps — acceptable for provider-timeout-class failures.
- Three extra topics (cheap, fixed) and per-tier lag is now directly
  observable in Kafka UI / lag exporters.
- In-memory driver unchanged in spirit: tier topics are a confluent-only
  feature; in-memory keeps in-process retry → DLQ.
- Idempotency claims are now scoped `(consumerGroup, topic, eventId)`
  with an atomic async store contract (`tryAcquire`/`complete`/`release`);
  see `packages/infra/src/idempotency.ts`.
