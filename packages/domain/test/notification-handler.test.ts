import { describe, expect, it, vi } from 'vitest';
import { createNotificationHandler } from '../src/handlers/notification-handler.js';
import { createSampleOrder } from '../src/sample/sample-events.js';

describe('createNotificationHandler logging contract', () => {
  it('logs structured fields in pino (fields, message) order', async () => {
    const info = vi.fn();
    const handler = createNotificationHandler({ info });
    const order = createSampleOrder(1);

    await handler(order);

    expect(info).toHaveBeenCalledTimes(1);
    const [fields, message] = info.mock.calls[0] as [Record<string, unknown>, string];
    expect(message).toBe('notification: order placed');
    expect(fields).toMatchObject({
      eventId: order.eventId,
      orderId: order.orderId,
      customerId: order.customerId,
      itemCount: order.items.length,
      totalCents: order.totalCents,
    });
  });
});
