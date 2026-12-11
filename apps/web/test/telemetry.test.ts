import { describe, expect, it, vi } from 'vitest';
import type { OutboxRow } from '@typekafka/infra';
import { makeProducedHook } from '../src/telemetry.js';

const result = { topic: 't', partition: 0, offset: '1' };

function row(topic: string, payload: unknown): OutboxRow {
  return {
    id: 1,
    topic,
    payload,
    key: 'k',
    createdAt: new Date().toISOString(),
    attempts: 0,
    traceparent: null,
    tracestate: null,
  };
}

describe('makeProducedHook', () => {
  it('emits produced telemetry for order payloads with eventId+orderId', async () => {
    const emit = vi.fn(async () => {});
    const hook = makeProducedHook({ enabled: true, emit } as never);

    await hook({
      row: row('orders.created', { eventId: 'e1', orderId: 'ORD-1' }),
      result,
    });

    expect(emit).toHaveBeenCalledTimes(1);
    expect((emit.mock.calls as unknown[][])[0]?.[0]).toMatchObject({
      type: 'produced',
      eventId: 'e1',
      orderId: 'ORD-1',
    });
  });

  it('skips telemetry for non-order topics (customers changelog) instead of failing schema validation', async () => {
    const emit = vi.fn(async () => {});
    const hook = makeProducedHook({ enabled: true, emit } as never);

    await hook({
      row: row('customers', { eventId: 'e2', customerId: 'CUST-1' }),
      result,
    });

    expect(emit).not.toHaveBeenCalled();
  });
});
