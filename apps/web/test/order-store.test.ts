import { copyFileSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { afterEach, describe, expect, it } from 'vitest';
import type { OrderCreated, PaymentCompleted } from '@typekafka/domain';
import { createSampleOrder, createSamplePayment } from '@typekafka/domain/testing';
import { createLogger, OutboxRelay, OutboxStore } from '@typekafka/infra';
import type { IMessageBroker } from '@typekafka/broker';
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

describe('same-connection operating contract (#62)', () => {
  it('rejects an OutboxStore on a DIFFERENT connection and writes nothing anywhere', () => {
    const dbA = new DatabaseSync(':memory:');
    const dbB = new DatabaseSync(':memory:');
    try {
      const store = new OrderStore(dbA);
      const foreignOutbox = new OutboxStore(dbB);
      const { order, payment } = orderAndPayment('CUST-X', 'ORD-X');

      expect(() => store.createOrderWithOutbox(order, payment, foreignOutbox)).toThrow(
        /same DatabaseSync connection/,
      );

      // Nothing written on either connection: no false atomicity.
      const orders = dbA.prepare('SELECT COUNT(*) AS c FROM orders').get() as { c: number };
      expect(orders.c).toBe(0);
      expect(foreignOutbox.countPending()).toBe(0);
      expect(store.getCustomerState('CUST-X')).toBeUndefined();
    } finally {
      dbA.close();
      dbB.close();
    }
  });

  it('rejects nested-transaction composition calls', () => {
    const db = new DatabaseSync(':memory:');
    try {
      const store = new OrderStore(db);
      const outbox = new OutboxStore(db);
      const { order, payment } = orderAndPayment('CUST-N', 'ORD-N');
      db.exec('BEGIN');
      try {
        expect(() => store.createOrderWithOutbox(order, payment, outbox)).toThrow(
          /existing transaction/,
        );
      } finally {
        db.exec('ROLLBACK');
      }
      expect(outbox.countPending()).toBe(0);
    } finally {
      db.close();
    }
  });

  it('unavailable (closed) store: write fails atomically; reopened DB shows nothing partial', () => {
    const { db, path } = fileDb();
    const store = new OrderStore(db);
    const outbox = new OutboxStore(db);
    const { order, payment } = orderAndPayment('CUST-U', 'ORD-U');
    db.close();

    expect(() => store.createOrderWithOutbox(order, payment, outbox)).toThrow();

    const reopened = new DatabaseSync(path);
    try {
      const orders = reopened.prepare('SELECT COUNT(*) AS c FROM orders').get() as { c: number };
      expect(orders.c).toBe(0);
      expect(new OutboxStore(reopened).countPending()).toBe(0);
    } finally {
      reopened.close();
    }
  });

  it('restoration: snapshot taken after ack returns stable identities; pending rows re-publish exactly once from snapshot', async () => {
    const { db, path } = fileDb();
    const logger = createLogger('silent');

    const store = new OrderStore(db);
    const outbox = new OutboxStore(db);
    const first = orderAndPayment('CUST-R', 'ORD-R1');
    store.createOrderWithOutbox(first.order, first.payment, outbox);
    // Simulate relay ack for ORD-R1 rows (mark all pending published).
    const pendingIds = outbox.peekPending(10).map((r) => r.id);
    outbox.markPublished(pendingIds);
    const second = orderAndPayment('CUST-R', 'ORD-R2');
    store.createOrderWithOutbox(second.order, second.payment, outbox);
    // Checkpoint WAL into the main db file so the copy is a consistent snapshot.
    db.exec('PRAGMA wal_checkpoint(TRUNCATE)');
    db.close();

    const dir = dirs[dirs.length - 1]!;
    const snapshotPath = join(dir, 'snapshot.db');
    copyFileSync(path, snapshotPath);

    // Diverge the live DB after the snapshot (simulating lost later writes).
    const liveDb = new DatabaseSync(path);
    new OrderStore(liveDb);
    liveDb.close();

    // Restore the snapshot over a fresh copy and verify: acked rows stay
    // published, the pending order's rows are pending with STABLE eventIds.
    const restoredPath = join(dir, 'restored.db');
    copyFileSync(snapshotPath, restoredPath);
    const restoredDb = new DatabaseSync(restoredPath);
    try {
      const restoredStore = new OrderStore(restoredDb);
      const restoredOutbox = new OutboxStore(restoredDb);
      expect(restoredStore.getCustomerState('CUST-R')?.orderCount).toBe(2);

      const pending = restoredOutbox.peekPending(10);
      // Only ORD-R2's 3 rows are pending (ORD-R1 rows were acked pre-snapshot).
      expect(pending).toHaveLength(3);
      const eventIds = pending.map(
        (r) => (r.payload as { eventId: string }).eventId,
      );
      expect(eventIds).toContain(second.order.eventId);
      expect(eventIds).toContain(second.payment.eventId);
      expect(eventIds).not.toContain(first.order.eventId);

      // Relay from the restored snapshot publishes exactly the pending rows.
      const produced: string[] = [];
      const relay = new OutboxRelay({
        broker: {
          produce: async (topic: string) => {
            produced.push(topic);
            return { topic, partition: 0, offset: '0' };
          },
        } as unknown as IMessageBroker,
        store: restoredOutbox,
        logger,
        transactional: false,
      });
      expect(await relay.runOnce()).toBe(3);
      expect(restoredOutbox.countPending()).toBe(0);
    } finally {
      restoredDb.close();
    }
  });
});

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
