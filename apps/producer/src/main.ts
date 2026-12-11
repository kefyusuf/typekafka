import { parseArgs } from 'node:util';
import { setTimeout as sleep } from 'node:timers/promises';
import { createBroker } from '@typekafka/broker';
import { parseProducerCount, parseProducerDelayMs } from './args.js';
import { CUSTOMER_TOPIC, TOPIC_ORDER_CREATED, TOPIC_PAYMENT_COMPLETED, applyOrder, applyPayment, toCustomerUpdated, type CustomerState } from '@typekafka/domain';
import { createSampleOrder, createSamplePayment } from '@typekafka/domain/testing';
import {
  buildBrokerConfig,
  createLogger,
  createMetrics,
  initTracing,
  loadConfig,
  registerGracefulShutdown,
  startMetricsServer,
  TypedPublisher,
  type AppLogger,
} from '@typekafka/infra';

async function main(): Promise<void> {
  const config = loadConfig();
  const logger = createLogger(config.logLevel);
  logger.info({ driver: config.driver }, 'producer starting');

  const tracing = initTracing({
    endpoint: config.otelEndpoint,
    serviceName: config.otelServiceName || 'producer',
    logger,
  });
  const metrics = createMetrics();
  let metricsServer: Awaited<ReturnType<typeof startMetricsServer>> | undefined;
  if (config.metricsPort) {
    metricsServer = await startMetricsServer(
      Number(config.metricsPort),
      metrics.registry,
      config.httpBasicAuth,
    );
    logger.info({ port: metricsServer.port }, 'prometheus metrics server started');
  }

  const { values } = parseArgs({
    options: {
      count: { type: 'string', default: '10' },
      delay: { type: 'string', default: '500' },
    },
  });

  const count = parseProducerCount(values.count);
  const delayMs = parseProducerDelayMs(values.delay);

  const broker = createBroker(buildBrokerConfig(config, { logger }));

  // LIFO registration: produce-loop abort runs FIRST on signal (execution
  // order: abort loop -> broker disconnect -> metrics server -> tracing).
  const abortController = new AbortController();
  registerGracefulShutdown(
    [
      { name: 'tracing', shutdown: () => tracing.shutdown() },
      {
        name: 'metrics-server',
        shutdown: async () => {
          await metricsServer?.close();
        },
      },
      {
        name: 'broker',
        shutdown: () => broker.disconnect(),
      },
      {
        name: 'produce-loop',
        shutdown: () => {
          abortController.abort();
        },
      },
    ],
    { logger },
  );

  const publisher = new TypedPublisher(broker);

  await broker.connect();
  await broker.createTopics([
    { name: TOPIC_ORDER_CREATED, numPartitions: 3 },
    { name: TOPIC_PAYMENT_COMPLETED, numPartitions: 3 },
    { name: CUSTOMER_TOPIC, numPartitions: 3, configEntries: { 'cleanup.policy': 'compact' } },
  ]);

  logger.info({ count, delayMs }, 'producing events');

  const customers = new Map<string, CustomerState>();

  for (let i = 1; i <= count; i++) {
    if (abortController.signal.aborted) {
      logger.info({ produced: i - 1 }, 'produce loop aborted by shutdown signal');
      break;
    }
    const order = createSampleOrder(i);
    const key = order.orderId;

    const orderResult = await publisher.publishOrder(order, { key });
    metrics.messagesProduced.labels({ topic: TOPIC_ORDER_CREATED }).inc();
    logProduced(logger, 'orders.created', order.eventId, orderResult.partition, orderResult.offset);

    const payment = createSamplePayment(order);
    const paymentResult = await publisher.publish('payments.completed', payment, { key });
    metrics.messagesProduced.labels({ topic: TOPIC_PAYMENT_COMPLETED }).inc();
    logProduced(logger, 'payments.completed', payment.eventId, paymentResult.partition, paymentResult.offset);

    const customerState = customers.get(order.customerId);
    const nextState = applyPayment(applyOrder(customerState, order), payment);
    customers.set(order.customerId, nextState);
    const customerEvent = toCustomerUpdated(nextState);
    const customerResult = await publisher.publish(CUSTOMER_TOPIC, customerEvent, { key: customerEvent.customerId });
    metrics.messagesProduced.labels({ topic: CUSTOMER_TOPIC }).inc();
    logProduced(logger, 'customers', customerEvent.eventId, customerResult.partition, customerResult.offset);

    if (delayMs > 0) {
      try {
        await sleep(delayMs, undefined, { signal: abortController.signal });
      } catch {
        logger.info({ produced: i }, 'produce loop aborted during delay');
        break;
      }
    }
  }

  logger.info('producer finished, disconnecting');
  await broker.disconnect();
  await tracing.shutdown();
  await metricsServer?.close();
}

function logProduced(
  logger: AppLogger,
  topic: string,
  eventId: string,
  partition: number,
  offset: string,
): void {
  logger.info({ topic, eventId, partition, offset }, 'event produced');
}

main().catch((error) => {
  const logger = createLogger('error');
  logger.error({ err: error }, 'producer failed');
  process.exit(1);
});
