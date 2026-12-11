import { describe, expect, it, vi } from 'vitest';
import type { ConsumeContext, KafkaMessage } from '@typekafka/broker';
import { CUSTOMER_TOPIC, type CustomerUpdated } from '@typekafka/domain';
import { createLogger } from '@typekafka/infra';
import { createCustomerChangeHandler, ReplayProgress } from '../src/change-handler.js';
import { CustomerStore } from '../src/customer-store.js';

const logger = createLogger('silent');

const sampleCustomer = (customerId: string): CustomerUpdated => {
  const now = new Date().toISOString();
  return {
    type: 'customer.updated',
    eventId: '00000000-0000-0000-0000-000000000000',
    occurredAt: now,
    customerId,
    currency: 'USD',
    schemaVersion: 1,
    totalSpentCents: 1500,
    orderCount: 1,
    lastOrderAt: now,
    updatedAt: now,
  };
};

const msg = (
  overrides: Partial<KafkaMessage<CustomerUpdated | null>>,
): KafkaMessage<CustomerUpdated | null> => ({
  topic: CUSTOMER_TOPIC,
  key: 'CUST-1',
  value: sampleCustomer('CUST-1'),
  partition: 0,
  offset: '0',
  timestamp: '0',
  ...overrides,
});

const ctx = (): ConsumeContext & { commit: ReturnType<typeof vi.fn> } => ({
  commit: vi.fn(async () => {}),
});

describe('createCustomerChangeHandler', () => {
  it('applies valid records and commits', async () => {
    const store = new CustomerStore();
    const handler = createCustomerChangeHandler({ store, logger });
    const context = ctx();

    await handler(msg({}), context);

    expect(store.get('CUST-1')).toBeDefined();
    expect(context.commit).toHaveBeenCalledOnce();
  });

  it('skips unkeyed records without throwing and still commits', async () => {
    const store = new CustomerStore();
    const handler = createCustomerChangeHandler({ store, logger });
    const context = ctx();

    await expect(handler(msg({ key: null }), context)).resolves.toBeUndefined();
    expect(store.size).toBe(0);
    expect(context.commit).toHaveBeenCalledOnce();
  });

  it('skips schema-invalid payloads without throwing and still commits', async () => {
    const store = new CustomerStore();
    const handler = createCustomerChangeHandler({ store, logger });
    const context = ctx();

    await expect(
      handler(msg({ value: { nope: true } as unknown as CustomerUpdated }), context),
    ).resolves.toBeUndefined();
    expect(store.size).toBe(0);
    expect(context.commit).toHaveBeenCalledOnce();
  });

  it('skips deserialization failures without throwing and still commits', async () => {
    const store = new CustomerStore();
    const handler = createCustomerChangeHandler({ store, logger });
    const context = ctx();

    await expect(
      handler(
        msg({
          value: Buffer.from([0x01, 0x02]) as unknown as CustomerUpdated,
          deserializationError: new Error('corrupt bytes'),
        }),
        context,
      ),
    ).resolves.toBeUndefined();
    expect(store.size).toBe(0);
    expect(context.commit).toHaveBeenCalledOnce();
  });

  it('applies tombstones as deletes', async () => {
    const store = new CustomerStore();
    store.apply(msg({}));
    const handler = createCustomerChangeHandler({ store, logger });

    await handler(msg({ value: null, offset: '1' }), ctx());
    expect(store.get('CUST-1')).toBeUndefined();
  });

  it('rebuilds full state on replay into a fresh store (restart preservation)', async () => {
    const cust2 = sampleCustomer('CUST-2');
    const cust3 = sampleCustomer('CUST-3');
    const changelog = [
      msg({ key: 'CUST-1', value: sampleCustomer('CUST-1'), offset: '0' }),
      msg({ key: 'CUST-2', value: cust2, partition: 1, offset: '0' }),
      msg({ key: 'CUST-1', value: null, offset: '1' }),
      msg({ key: 'CUST-3', value: cust3, partition: 2, offset: '0' }),
    ];

    const firstStore = new CustomerStore();
    const firstHandler = createCustomerChangeHandler({ store: firstStore, logger });
    for (const m of changelog) await firstHandler(m, ctx());
    expect(firstStore.size).toBe(2);

    // Simulated restart with an ephemeral group: replay from offset 0 into a
    // brand-new store must rebuild the identical materialized view.
    const restartedStore = new CustomerStore();
    const restartedHandler = createCustomerChangeHandler({ store: restartedStore, logger });
    for (const m of changelog) await restartedHandler(m, ctx());

    expect(restartedStore.size).toBe(2);
    expect(restartedStore.get('CUST-1')).toBeUndefined();
    expect(restartedStore.get('CUST-2')).toEqual(cust2);
    expect(restartedStore.get('CUST-3')).toEqual(cust3);
  });
});

describe('ReplayProgress', () => {
  it('reports caught up only when every partition reaches its end offset', () => {
    const progress = new ReplayProgress(new Map([[0, '3'], [1, '0'], [2, '2']]));
    expect(progress.caughtUp).toBe(false); // partition 0 unseen

    progress.observe(0, '1');
    progress.observe(2, '0');
    expect(progress.caughtUp).toBe(false);

    progress.observe(0, '2'); // end 3 -> last offset 2
    expect(progress.caughtUp).toBe(false); // partition 2 at 0, end 2

    progress.observe(2, '1');
    expect(progress.caughtUp).toBe(true);
  });

  it('is immediately caught up when all partitions were empty', () => {
    expect(new ReplayProgress(new Map([[0, '0']])).caughtUp).toBe(true);
    expect(new ReplayProgress(new Map()).caughtUp).toBe(true);
  });
});
