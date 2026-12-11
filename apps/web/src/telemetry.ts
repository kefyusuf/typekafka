import type { ProduceResult } from '@typekafka/broker';
import type { AppMetrics, OutboxRow, TelemetryClient } from '@typekafka/infra';

export function makeProducedHook(
  telemetry: TelemetryClient,
  metrics?: AppMetrics,
): (published: { row: OutboxRow; result: ProduceResult }) => Promise<void> {
  return async (published) => {
    metrics?.outboxPublishedTotal.labels({ topic: published.row.topic }).inc();
    // TelemetryEventSchema requires non-empty eventId/orderId, which only
    // order/payment payloads carry. Non-order topics (e.g. the compacted
    // `customers` changelog) have no flow-tracker step — skip the emit
    // instead of failing schema validation on every web order (the old
    // code passed orderId:'' and the emit was silently dropped).
    const payload = published.row.payload as { eventId?: unknown; orderId?: unknown };
    if (typeof payload.eventId !== 'string' || !payload.eventId) return;
    if (typeof payload.orderId !== 'string' || !payload.orderId) return;
    await telemetry.emit({
      type: 'produced',
      topic: published.row.topic,
      eventId: payload.eventId,
      orderId: payload.orderId,
      partition: published.result.partition,
      offset: published.result.offset,
      message: `Event published to ${published.row.topic} via outbox relay`,
      concept: 'transactional-outbox',
    });
  };
}
