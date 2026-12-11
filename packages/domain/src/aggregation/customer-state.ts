import { randomUUID } from 'node:crypto';
import { INT32_MAX } from '../constants.js';
import type { CustomerUpdated } from '../events/customer-updated.js';
import type { OrderCreated } from '../events/order-created.js';
import type { PaymentCompleted } from '../events/payment-completed.js';

export interface CustomerState {
  customerId: string;
  currency: 'USD';
  totalSpentCents: number;
  orderCount: number;
  lastOrderAt: string;
  updatedAt: string;
}

/** ISO-8601 timestamps sort lexicographically; max() is the monotonic merge. */
function maxIso(a: string | undefined, b: string): string {
  return a !== undefined && a > b ? a : b;
}

/**
 * Fold an order into per-customer state.
 *
 * Purity/identity invariants:
 * - The state's customer MUST match the order's customer (previously a
 *   mismatched order silently merged into the wrong customer — the old
 *   test suite accidentally depended on exactly that).
 * - Timestamps are monotonic: out-of-order deliveries never regress
 *   `lastOrderAt`/`updatedAt`.
 */
export function applyOrder(
  state: CustomerState | undefined,
  order: OrderCreated,
): CustomerState {
  if (state && state.customerId !== order.customerId) {
    throw new Error(
      `customer mismatch: state is for ${state.customerId} but order belongs to ${order.customerId}`,
    );
  }
  const nextOrderCount = (state?.orderCount ?? 0) + 1;
  if (nextOrderCount > INT32_MAX) {
    throw new Error(
      `orderCount overflow for customer ${order.customerId}: exceeds int32 domain (max ${INT32_MAX})`,
    );
  }
  return {
    customerId: order.customerId,
    currency: order.currency,
    // Spend accumulates from payments only (applyPayment); an order just
    // records the order count and the last order timestamp.
    totalSpentCents: state?.totalSpentCents ?? 0,
    orderCount: nextOrderCount,
    lastOrderAt: maxIso(state?.lastOrderAt, order.occurredAt),
    updatedAt: maxIso(state?.updatedAt, order.occurredAt),
  };
}

export function applyPayment(
  state: CustomerState,
  payment: PaymentCompleted,
): CustomerState {
  if (payment.customerId && payment.customerId !== state.customerId) {
    throw new Error(
      `customer mismatch: state is for ${state.customerId} but payment belongs to ${payment.customerId}`,
    );
  }
  const nextTotal = state.totalSpentCents + payment.amountCents;
  if (!Number.isSafeInteger(nextTotal)) {
    throw new Error(
      `totalSpentCents overflow for customer ${state.customerId}: exceeds safe-integer domain`,
    );
  }
  return {
    ...state,
    totalSpentCents: nextTotal,
    updatedAt: maxIso(state.updatedAt, payment.occurredAt),
  };
}

/**
 * Project state to the compacted-topic changelog record. `eventId` is
 * injectable so aggregations stay pure/testable (previously a direct
 * `randomUUID()` call); it defaults to a fresh UUID for convenience.
 */
export function toCustomerUpdated(
  state: CustomerState,
  eventId: string = randomUUID(),
): CustomerUpdated {
  return {
    type: 'customer.updated',
    eventId,
    occurredAt: state.updatedAt,
    customerId: state.customerId,
    currency: state.currency,
    schemaVersion: 1,
    totalSpentCents: state.totalSpentCents,
    orderCount: state.orderCount,
    lastOrderAt: state.lastOrderAt,
    updatedAt: state.updatedAt,
  };
}
