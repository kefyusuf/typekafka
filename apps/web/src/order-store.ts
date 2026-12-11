import { DatabaseSync, type StatementSync } from 'node:sqlite';
import {
  CUSTOMER_TOPIC,
  TOPIC_ORDER_CREATED,
  TOPIC_PAYMENT_COMPLETED,
  applyOrder,
  applyPayment,
  toCustomerUpdated,
  type CustomerState,
  type CustomerUpdated,
  type OrderCreated,
  type PaymentCompleted,
} from '@typekafka/domain';
import type { OutboxStore } from '@typekafka/infra';

/**
 * Order + outbox persistence.
 *
 * Per-customer aggregation state lives in the `customer_states` SQLite
 * table, updated INSIDE the same transaction as the order row and the
 * outbox rows. (Previously it was an unbounded in-process Map mutated
 * before COMMIT: a rollback left it permanently diverged from SQLite, a
 * restart reset `orderCount` to 1 on the compacted topic, and the map grew
 * without bound.)
 */
export class OrderStore {
  private readonly insertStmt: StatementSync;
  private readonly selectCustomerStmt: StatementSync;
  private readonly upsertCustomerStmt: StatementSync;

  constructor(private readonly db: DatabaseSync) {
    db.exec(`
      CREATE TABLE IF NOT EXISTS orders (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        order_id TEXT NOT NULL UNIQUE,
        event_id TEXT NOT NULL,
        customer_id TEXT NOT NULL,
        total_cents INTEGER NOT NULL,
        items TEXT NOT NULL,
        status TEXT NOT NULL,
        created_at TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS customer_states (
        customer_id TEXT PRIMARY KEY,
        state TEXT NOT NULL
      );
    `);
    this.insertStmt = db.prepare(
      'INSERT INTO orders (order_id, event_id, customer_id, total_cents, items, status, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)',
    );
    this.selectCustomerStmt = db.prepare(
      'SELECT state FROM customer_states WHERE customer_id = ?',
    );
    this.upsertCustomerStmt = db.prepare(
      'INSERT INTO customer_states (customer_id, state) VALUES (?, ?) ON CONFLICT(customer_id) DO UPDATE SET state = excluded.state',
    );
  }

  /** Current persisted aggregation state for a customer, if any. */
  getCustomerState(customerId: string): CustomerState | undefined {
    const row = this.selectCustomerStmt.get(customerId) as { state: string } | undefined;
    return row ? (JSON.parse(row.state) as CustomerState) : undefined;
  }

  createOrderWithOutbox(order: OrderCreated, payment: PaymentCompleted, outbox: OutboxStore): void {
    // Same-connection invariant, checked (not just documented): atomicity
    // across orders/outbox/customer_states exists only when both stores
    // share ONE DatabaseSync connection and its transaction. A different
    // connection must never be presented as atomic — fail before BEGIN so
    // nothing is half-written anywhere.
    if (outbox.database !== this.db) {
      throw new Error(
        'OutboxStore must share the same DatabaseSync connection as OrderStore: ' +
          'domain + outbox atomicity requires a single connection/transaction. ' +
          'Construct both stores over one DatabaseSync instance.',
      );
    }
    if (this.db.isTransaction) {
      throw new Error(
        'createOrderWithOutbox must not be called inside an existing transaction on this connection',
      );
    }
    this.db.exec('BEGIN');
    try {
      this.insertStmt.run(
        order.orderId,
        order.eventId,
        order.customerId,
        order.totalCents,
        JSON.stringify(order.items),
        'placed',
        new Date().toISOString(),
      );
      outbox.insertPending({ topic: TOPIC_ORDER_CREATED, payload: order, key: order.orderId });
      outbox.insertPending({
        topic: TOPIC_PAYMENT_COMPLETED,
        payload: payment,
        key: order.orderId,
      });

      // Aggregate from the PERSISTED state (read inside this transaction)
      // and persist the next state in the same transaction, so the order,
      // the outbox rows and the customer aggregate commit or roll back
      // together — across failures AND restarts.
      const prev = this.getCustomerState(order.customerId);
      const nextState = applyPayment(applyOrder(prev, order), payment);
      this.upsertCustomerStmt.run(nextState.customerId, JSON.stringify(nextState));

      const customerEvent: CustomerUpdated = toCustomerUpdated(nextState);
      outbox.insertPending({
        topic: CUSTOMER_TOPIC,
        payload: customerEvent,
        key: customerEvent.customerId,
      });

      this.db.exec('COMMIT');
    } catch (err) {
      this.db.exec('ROLLBACK');
      throw err;
    }
  }
}
