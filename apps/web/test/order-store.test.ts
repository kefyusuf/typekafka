import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { afterEach, describe, expect, it } from 'vitest';
import type { OrderCreated, PaymentCompleted } from '@typekafka/domain';
import { createSampleOrder, createSamplePayment } from '@typekafka/domain/testing';
import { OutboxStore } from '@typekafka/infra';
import { OrderStore } from '../src/order-store.js';

const dirs: string[] = [];
afterEach(() => {
  for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});

function fileDb(): { db: DatabaseSync; path: string } {
  const dir = mkdtempSync(join(tmpdir(), 'typekafka-order-store-'));
  dirs.push(dir);
  const path = join(dir, 'web.db');
  return { db: new DatabaseSync(path), path };
}

function orderAndPayment(
  customerId: string,
  orderId: string,
): { order: OrderCreated; payment: PaymentCompleted } {
  const sample = createSampleOrder(1);
  const order: OrderCreated = { ...sample, orderId, customerId };
  return { order, payment: createSamplePayment(order) };
}

describe('OrderStore customer_states persistence', () => {
  it('accumulates per-customer state across orders', () => {
    const db = new DatabaseSync(':memory:');
    try {
      const store = new OrderStore(db);
      const outbox = new OutboxStore(db);

      const first = orderAndPayment('CUST-A', 'ORD-1');
      store.createOrderWithOutbox(first.order, first.payment, outbox);
      let state = store.getCustomerState('CUST-A');
      expect(state).toMatchObject({ customerId: 'CUST-A', orderCount: 1 });

      const second = orderAndPayment('CUST-A', 'ORD-2');
      store.createOrderWithOutbox(second.order, second.payment, outbox);
      state = store.getCustomerState('CUST-A');
      expect(state?.orderCount).toBe(2);
      expect(state?.totalSpentCents).toBe(
        first.payment.amountCents + second.payment.amountCents,
      );
      expect(outbox.countPending()).toBe(6); // 3 rows per order
    } finally {
      db.close();
    }
  });

  it('rolls back order, outbox and customer state together on failure', () => {
    const db = new DatabaseSync(':memory:');
    try {
      const store = new OrderStore(db);
      const outbox = new OutboxStore(db);

      const first = orderAndPayment('CUST-A', 'ORD-1');
      store.createOrderWithOutbox(first.order, first.payment, outbox);
      expect(store.getCustomerState('CUST-A')?.orderCount).toBe(1);

      // Duplicate order_id violates the orders PK mid-transaction (after the
      // first insert of the second attempt would have run): everything from
      // the failed attempt must roll back, including customer_states.
      const duplicate = orderAndPayment('CUST-A', 'ORD-1');
      expect(() =>
        store.createOrderWithOutbox(duplicate.order, duplicate.payment, outbox),
      ).toThrow();

      expect(store.getCustomerState('CUST-A')?.orderCount).toBe(1);
      expect(outbox.countPending()).toBe(3);
      const orders = db.prepare('SELECT COUNT(*) AS c FROM orders').get() as { c: number };
      expect(orders.c).toBe(1);

      // And the store is still usable: the next valid order increments once.
      const next = orderAndPayment('CUST-A', 'ORD-2');
      store.createOrderWithOutbox(next.order, next.payment, outbox);
      expect(store.getCustomerState('CUST-A')?.orderCount).toBe(2);
    } finally {
      db.close();
    }
  });

  it('preserves customer state across restarts (no orderCount regression)', () => {
    const { db, path } = fileDb();
    const first = orderAndPayment('CUST-R', 'ORD-1');
    const second = orderAndPayment('CUST-R', 'ORD-2');

    const store1 = new OrderStore(db);
    const outbox1 = new OutboxStore(db);
    store1.createOrderWithOutbox(first.order, first.payment, outbox1);
    db.close();

    // Restart: new OrderStore over the same file must continue from the
    // persisted state instead of resetting orderCount to 1.
    const db2 = new DatabaseSync(path);
    try {
      const store2 = new OrderStore(db2);
      const outbox2 = new OutboxStore(db2);
      expect(store2.getCustomerState('CUST-R')?.orderCount).toBe(1);

      store2.createOrderWithOutbox(second.order, second.payment, outbox2);
      const state = store2.getCustomerState('CUST-R');
      expect(state?.orderCount).toBe(2);
      expect(state?.totalSpentCents).toBe(
        first.payment.amountCents + second.payment.amountCents,
      );
    } finally {
      db2.close();
    }
  });
});
