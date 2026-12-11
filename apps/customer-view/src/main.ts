import { randomUUID } from 'node:crypto';
import { createBroker, type IMessageBroker } from '@typekafka/broker';
import { CUSTOMER_TOPIC, applyOrder, applyPayment, toCustomerUpdated, type CustomerUpdated } from '@typekafka/domain';
import { createSampleOrder, createSamplePayment } from '@typekafka/domain/testing';
import {
  buildBrokerConfig,
  createLogger,
  createMetrics,
  initTracing,
  loadConfig,
  registerGracefulShutdown,
  type AppLogger,
} from '@typekafka/infra';
import { createCustomerViewServer } from './app.js';
import { createCustomerChangeHandler, ReplayProgress } from './change-handler.js';
import { CustomerStore } from './customer-store.js';

/** Number of demo customers seeded into the compacted customer view. */
const DEMO_CUSTOMERS = 3;

async function main(): Promise<void> {
  const config = loadConfig();
  const logger = createLogger(config.logLevel);

  const tracing = initTracing({
    endpoint: config.otelEndpoint,
    serviceName: config.otelServiceName || 'customer-view',
    logger,
  });
  const metrics = createMetrics();

  const port = config.customerViewPort;

  const broker = createBroker(
    buildBrokerConfig(config, { clientIdSuffix: '-customer-view', logger }),
  );

  await broker.connect();
  await broker.createTopics([
    {
      name: CUSTOMER_TOPIC,
      numPartitions: 3,
      configEntries: { 'cleanup.policy': 'compact' },
    },
  ]);

  // In-memory driver is single-process by design: the view self-generates a
  // sample changelog so the KTable read model is visible end to end. With
  // BROKER_DRIVER=confluent, records come from the standalone producer/web
  // service via the compaction topic instead. Produced BEFORE the end-offset
  // snapshot below so readiness waits for the demo replay too.
  if (config.driver === 'in-memory') {
    await produceDemoWorkload(broker, logger);
  }

  // Snapshot topic end offsets: readiness flips only once the replay has
  // consumed up to these watermarks on every partition.
  let endOffsets = new Map<number, string>();
  try {
    endOffsets = (await broker.fetchPartitionEndOffsets?.(CUSTOMER_TOPIC)) ?? new Map<number, string>();
  } catch (error) {
    // Degraded: replay still happens; readiness reports ready immediately.
    // Loud log so the condition is visible in operations.
    logger.error(
      { err: error },
      'failed to snapshot customers end offsets; readiness will report ready without replay gating',
    );
  }
  const progress = new ReplayProgress(endOffsets);

  const store = new CustomerStore();

  // EPHEMERAL group per process start: a fresh group has no committed
  // offsets, so fromBeginning replays the FULL compacted topic on every
  // restart and the in-memory read model is rebuilt completely. (The old
  // static group resumed from committed tail offsets and permanently lost
  // all previously-consumed customers on restart.)
  const ephemeralGroupId = `${config.customerViewGroupId}-${process.pid}-${randomUUID().slice(0, 8)}`;

  const consumerDisposer = await broker.consume<CustomerUpdated | null>(
    [CUSTOMER_TOPIC],
    createCustomerChangeHandler({
      store,
      logger,
      progress,
      afterRecord: (message, durationMs) => {
        metrics.messagesConsumed.labels({ topic: message.topic }).inc();
        metrics.handlerDurationSeconds
          .labels({ topic: message.topic })
          .observe(durationMs / 1000);
        logger.debug(
          { customerId: message.key, value: message.value },
          'customer view applied changelog record',
        );
      },
    }),
    { groupId: ephemeralGroupId, fromBeginning: true, manualCommit: true },
  );

  const server = createCustomerViewServer({
    broker,
    logger,
    store,
    registry: metrics.registry,
    httpBasicAuth: config.httpBasicAuth,
    ready: () => progress.caughtUp,
  });
  const started = await server.start(port);
  logger.info({ port }, 'customer view listening');

  // LIFO registration: HTTP close -> consumer dispose -> broker -> tracing last.
  registerGracefulShutdown(
    [
      { name: 'tracing', shutdown: () => tracing.shutdown() },
      { name: 'broker', shutdown: () => broker.disconnect() },
      { name: 'customer-consumer', shutdown: () => consumerDisposer() },
      { name: 'customer-view-server', shutdown: () => started.close() },
    ],
    { logger },
  );
}

async function produceDemoWorkload(
  broker: IMessageBroker,
  logger: AppLogger,
): Promise<void> {
  logger.info('in-memory demo mode: publishing sample customer changelog');

  for (let seq = 1; seq <= DEMO_CUSTOMERS; seq++) {
    const order = createSampleOrder(seq);
    const state = applyPayment(
      applyOrder(undefined, order),
      createSamplePayment(order),
    );
    const event = toCustomerUpdated(state);
    await broker.produce(CUSTOMER_TOPIC, event, { key: event.customerId });
  }

  // Tombstone: evicts CUST-1002 (the seq-1 customer) from the compacted view.
  await broker.produce<string | null>(CUSTOMER_TOPIC, null, { key: 'CUST-1002' });
}

void main().catch((error) => {
  const logger = createLogger('error');
  logger.error({ err: error }, 'customer view failed');
  process.exit(1);
});
