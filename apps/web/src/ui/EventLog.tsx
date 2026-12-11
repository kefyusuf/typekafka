import { Fragment } from 'react';
import type { TelemetryEvent, TelemetryEventType } from '@typekafka/domain/telemetry';

interface Props {
  events: TelemetryEvent[];
}

/**
 * Badge colours: every entry meets WCAG 2.1 AA contrast >= 4.5:1 with
 * white text (the previous palette had 8/11 failures, e.g. #ffc107 at
 * 1.63:1). Verified by the contrast unit test.
 */
export const TYPE_COLORS: Record<TelemetryEventType, string> = {
  produced: '#2e7d32',
  consumed: '#1565c0',
  parsed: '#6a1b9a',
  retrying: '#bf360c',
  'retry-parked': '#8d6e00',
  'retry-scheduled': '#b45309',
  'dead-lettered': '#c62828',
  committed: '#00695c',
  'payment-recorded': '#283593',
  'invalid-to-dlq': '#ad1457',
  'duplicate-skipped': '#455a64',
};

const CONCEPT_EXPLANATION: Record<string, string> = {
  'partition-key': 'The orderId is hashed to pick one of the topic\'s partitions.',
  'consumer-group': 'A consumer group balances partitions across its members.',
  'schema-validation': 'Every payload is validated against a Zod schema before handling.',
  retry: 'Transient failures back off exponentially with jitter, then retry.',
  'dead-letter-queue': 'Messages that exhaust retries are parked in orders.dlq.',
  'offset-commit': 'The offset is committed only after the message was handled.',
};

export function EventLog({ events }: Props) {
  return (
    <div style={{ marginTop: 24 }}>
      <h2>Live event log</h2>
      {events.length === 0 && <p>No events yet — place an order.</p>}
      <ul
        role="log"
        aria-live="polite"
        aria-label="Telemetry events"
        style={{ listStyle: 'none', padding: 0 }}
      >
        {events.map((event, i) => {
          const isNewRequest = i === 0 || events[i - 1]?.orderId !== event.orderId;
          // Stable data-derived key (never the array index, which thrashes
          // all 200 DOM nodes whenever the capped list shifts).
          const stableKey = `${event.orderId}:${event.eventId}:${event.type}:${event.partition}@${event.offset}`;
          return (
            <Fragment key={stableKey}>
              {isNewRequest && (
                <li style={{ marginTop: i === 0 ? 0 : 12 }}>
                  <hr
                    style={{
                      border: 'none',
                      borderTop: '1px dashed #ccc',
                      margin: '0 0 12px',
                    }}
                  />
                  <span style={{ color: '#666', fontSize: 12, textTransform: 'uppercase', letterSpacing: 1 }}>
                    Order {event.orderId}
                  </span>
                </li>
              )}
              <li
                style={{
                  display: 'flex',
                  gap: 12,
                  padding: '8px 0',
                  borderBottom: '1px solid #eee',
                  flexWrap: 'wrap',
                }}
              >
                <span
                  style={{
                    background: TYPE_COLORS[event.type],
                    color: '#fff',
                    borderRadius: 4,
                    padding: '2px 8px',
                    fontSize: 12,
                    whiteSpace: 'nowrap',
                  }}
                >
                  {event.type}
                </span>
                <span style={{ fontFamily: 'monospace', fontSize: 13 }}>
                  {event.topic}#{event.partition}@{event.offset}
                </span>
                <span style={{ flex: 1 }}>{event.message}</span>
                <span title={CONCEPT_EXPLANATION[event.concept] ?? ''} style={{ color: '#666', fontSize: 13 }}>
                  {event.concept}
                </span>
              </li>
            </Fragment>
          );
        })}
      </ul>
    </div>
  );
}
