import type { EventPayload } from '../events/index.js';
import type { OrderCreated } from '../events/order-created.js';
import { OVERSIZED_THRESHOLD_CENTS } from '../constants.js';

/**
 * A domain handler receives an already-validated payload and returns void.
 *
 * Domain code is pure: it never imports broker types. All Kafka concerns
 * (headers, offsets, commits) live in the adapter layer above.
 */
export type EventHandler<T extends EventPayload = EventPayload> = (
  payload: T,
) => Promise<void>;

/**
 * Example business handler: sends a "new order" notification.
 * In a real system this would call an email / push / SMS provider.
 */
export const createNotificationHandler = (
  // Pino-style logger contract: (fields, message). The previous
  // (message, fields) call shape silently dropped every structured field
  // when handed a real pino logger.
  log: { info(fields: Record<string, unknown>, msg?: string): void },
): EventHandler<OrderCreated> => {
  return (order) => {
    log.info(
      {
        eventId: order.eventId,
        orderId: order.orderId,
        customerId: order.customerId,
        itemCount: order.items.length,
        totalCents: order.totalCents,
      },
      'notification: order placed',
    );

    // Simulate a transient side-effect failure that the retry pipeline handles.
    if (order.totalCents > OVERSIZED_THRESHOLD_CENTS) {
      return Promise.reject(new Error('notification provider timed out (simulated retry)'));
    }
    return Promise.resolve();
  };
};
