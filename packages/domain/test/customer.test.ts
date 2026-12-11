import { describe, expect, it } from 'vitest';
import { CUSTOMER_TOPIC, applyOrder, applyPayment, parseEvent, toCustomerUpdated, type CustomerState } from '../src/index.js';
import { createSampleOrder, createSamplePayment } from '../src/sample/sample-events.js';

describe('customer changelog', () => {
  it('parses a valid customer.updated payload', () => {
    const state = applyOrder(undefined, createSampleOrder(1));
    const parsed = parseEvent(CUSTOMER_TOPIC, toCustomerUpdated(state));

    expect(parsed.type).toBe('customer.updated');
    expect(parsed.customerId).toBe(state.customerId);
    expect(parsed.totalSpentCents).toBe(state.totalSpentCents);
  });

  it('rejects a payload with a wrong type discriminator', () => {
    const state = applyOrder(undefined, createSampleOrder(1));

    expect(() =>
      parseEvent(CUSTOMER_TOPIC, {
        ...toCustomerUpdated(state),
        type: 'order.created',
      }),
    ).toThrow();
  });

  it('applyOrder creates a fresh state from an undefined prior state', () => {
    const order = createSampleOrder(1);
    const state = applyOrder(undefined, order);

    expect(state.customerId).toBe(order.customerId);
    expect(state.orderCount).toBe(1);
    expect(state.totalSpentCents).toBe(0);
  });

  it('applyOrder accumulates across orders without mutating prior state', () => {
    const first = createSampleOrder(1);
    // Same customer (the old test accidentally merged CUST-1002+CUST-1003,
    // which the customerId guard now correctly forbids).
    const second = { ...createSampleOrder(4), customerId: first.customerId };
    const prior = applyOrder(undefined, first);
    const state = applyOrder(prior, second);

    expect(state).not.toBe(prior);
    expect(prior.totalSpentCents).toBe(0);
    expect(prior.orderCount).toBe(1);
    expect(state.orderCount).toBe(2);
    expect(state.totalSpentCents).toBe(0);
  });

  it('applyOrder rejects orders for a different customer', () => {
    const first = createSampleOrder(1);
    const other = createSampleOrder(2);
    expect(other.customerId).not.toBe(first.customerId);
    const prior = applyOrder(undefined, first);
    expect(() => applyOrder(prior, other)).toThrow(/customer mismatch/);
  });

  it('applyPayment rejects payments for a different customer', () => {
    const order = createSampleOrder(1);
    const state = applyOrder(undefined, order);
    const foreignPayment = { ...createSamplePayment(order), customerId: 'CUST-9999' };
    expect(() => applyPayment(state, foreignPayment)).toThrow(/customer mismatch/);
  });

  it('timestamps are monotonic: out-of-order events never regress lastOrderAt/updatedAt', () => {
    const later = { ...createSampleOrder(1), occurredAt: '2026-01-02T00:00:00.000Z' };
    const earlier = { ...createSampleOrder(4), occurredAt: '2026-01-01T00:00:00.000Z' };
    const state = applyOrder(applyOrder(undefined, later), earlier);
    expect(state.lastOrderAt).toBe('2026-01-02T00:00:00.000Z');
    expect(state.updatedAt).toBe('2026-01-02T00:00:00.000Z');
    expect(state.orderCount).toBe(2);
  });

  it('applyOrder throws when orderCount would overflow int32', () => {
    const order = createSampleOrder(1);
    const state = applyOrder(undefined, order);
    const maxed: CustomerState = { ...state, orderCount: 2_147_483_647 };
    expect(() => applyOrder(maxed, { ...createSampleOrder(4), customerId: order.customerId })).toThrow(
      /overflow/,
    );
  });

  it('applyPayment throws when totalSpentCents would exceed the safe-integer domain', () => {
    const order = createSampleOrder(1);
    const state = applyOrder(undefined, order);
    const rich: CustomerState = { ...state, totalSpentCents: Number.MAX_SAFE_INTEGER };
    const payment = createSamplePayment(order); // amountCents >= 1 pushes over
    expect(() => applyPayment(rich, payment)).toThrow(/overflow/);
    // Exactly at the max is fine.
    const exact = applyPayment(
      { ...state, totalSpentCents: Number.MAX_SAFE_INTEGER - payment.amountCents },
      payment,
    );
    expect(exact.totalSpentCents).toBe(Number.MAX_SAFE_INTEGER);
  });

  it('toCustomerUpdated emits currency/schemaVersion and accepts an injected eventId', () => {
    const order = createSampleOrder(1);
    const state = applyOrder(undefined, order);
    const updated = toCustomerUpdated(state, '11111111-1111-4111-8111-111111111111');
    expect(updated.eventId).toBe('11111111-1111-4111-8111-111111111111');
    expect(updated.currency).toBe('USD');
    expect(updated.schemaVersion).toBe(1);
    expect(updated.customerId).toBe(order.customerId);
  });

  it('applyPayment increments totalSpentCents and leaves order fields unchanged', () => {
    const order = createSampleOrder(1);
    const payment = createSamplePayment(order);
    const state: CustomerState = applyOrder(undefined, order);
    const paid = applyPayment(state, payment);

    expect(paid).not.toBe(state);
    expect(paid.totalSpentCents).toBe(state.totalSpentCents + payment.amountCents);
    expect(paid.orderCount).toBe(state.orderCount);
    expect(paid.lastOrderAt).toBe(state.lastOrderAt);
    expect(paid.customerId).toBe(state.customerId);
  });

  it('sample orders draw from a deterministic customer pool', () => {
    expect(createSampleOrder(1).customerId).toBe(createSampleOrder(4).customerId);
    expect(createSampleOrder(1).customerId).not.toBe(createSampleOrder(2).customerId);
  });
});
