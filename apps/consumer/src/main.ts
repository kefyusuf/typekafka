import { createBroker, type Disposer } from '@typekafka/broker';
import { DLQ_TOPIC, TOPIC_ORDER_CREATED, TOPIC_PAYMENT_COMPLETED, parseEvent, type OrderCreated, type PaymentCompleted } from '@typekafka/domain';
import { TELEMETRY_TOPIC } from '@typekafka/domain/telemetry';
import { createSampleOrder, createSamplePayment } from '@typekafka/domain/testing';
import { createNotificationHandler } from '@typekafka/domain/handlers';
import {
  buildBrokerConfig,
  createLogger,
  createMetrics,
  createRetryTopicScheduler,
  createTelemetryClient,
  createIdempotencyFilter,
  initTracing,
  loadConfig,
  registerGracefulShutdown,
  startMetricsServer,
  DlqManager,
  TypedPublisher,
  type AppLogger,
  type RetryTopicScheduler,
} from '@typekafka/infra';
import { createHandlerRunner } from './handler-runner.js';
import { createRetryTopicRunner } from './retry-runner.js';

const DEMO_EVENTS = 5;

async function main(): Promise<void> {
  const config = loadConfig();
  const logger = createLogger(config.logLevel);
  logger.info(
    { driver: config.driver, groupId: config.consumerGroupId },
    'consumer starting',
  );

  const tracing = initTracing({
    endpoint: config.otelEndpoint,
    serviceName: config.otelServiceName || 'consumer',
    logger,
  });
  const metrics = createMetrics();
  const idempotency = createIdempotencyFilter();

  const broker = createBroker(
    buildBrokerConfig(config, {
      clientIdSuffix: '-consumer',
      memoryAutoCommit: false,
      logger,
    }),
  );

  // Metrics + probe server (also serves /healthz and /readyz so
  // orchestrators can poll this worker: ready only once the broker
  // connection is up).
  let metricsServer: Awaited<ReturnType<typeof startMetricsServer>> | undefined;
  if (config.metricsPort) {
    metricsServer = await startMetricsServer(
      Number(config.metricsPort),
      metrics.registry,
      config.httpBasicAuth,
      { isReady: () => broker.isConnected },
    );
    logger.info({ port: metricsServer.port }, 'prometheus metrics server started');
  }

  const dlq = new DlqManager(broker);
  // Retry topic is a real-Kafka feature: with the in-memory driver the source
  // runner keeps in-process retry -> DLQ (see spec §3.3 and D11).
  const retryScheduler: RetryTopicScheduler | undefined =
    config.driver === 'confluent' ? createRetryTopicScheduler(broker) : undefined;
  const publisher = new TypedPublisher(broker);
  // Telemetry is a real-Kafka feature: the in-memory demo keeps working as
  // before but does not emit telemetry (see spec §3.3).
  const telemetry = createTelemetryClient(
    config.driver === 'confluent' ? broker : null,
    logger,
  );
  const notificationHandler = createNotificationHandler(logger);

  await broker.connect();
  await broker.createTopics([
    { name: TOPIC_ORDER_CREATED, numPartitions: 3 },
    { name: TOPIC_PAYMENT_COMPLETED, numPartitions: 3 },
    { name: DLQ_TOPIC, numPartitions: 3 },
    // Tiered fixed-delay retry topics (orders.retry.2s/.10s/.60s) — the tier
    // encodes the wait, so retry consumption never sleeps/parks.
    ...(retryScheduler
      ? retryScheduler.tierTopics.map((name) => ({ name, numPartitions: 3 }))
      : []),
    { name: TELEMETRY_TOPIC, numPartitions: 3 },
  ]);
  await dlq.ensureTopic();

  // Topic -> handler wiring. Each handler is wrapped with parse/retry/DLQ/commit.
  // With the retry topic (confluent), the source runner uses 2 fast in-process
  // attempts then hops to orders.retry; otherwise it keeps 3 then DLQ.
  const runner = createHandlerRunner(
    broker,
    dlq,
    {
      parse: (value) => parseEvent('orders.created', value),
      handler: notificationHandler,
      attempts: config.driver === 'confluent' ? 2 : 3,
      baseDelayMs: 50,
      telemetry,
      metrics,
      groupId: config.consumerGroupId,
      idempotency,
      ...(retryScheduler ? { retryScheduler } : {}),
    },
    logger,
  );

  // `payments.completed` runs through the same parse -> retry -> DLQ -> commit
  // pipeline as `orders.created`, so a failing payment (e.g. a telemetry emit
  // error) is retried and, if it keeps failing, dead-lettered instead of
  // wedging its partition with infinite redelivery. The inline handler only
  // logs and emits the `payment-recorded` telemetry event.
  // `payments.completed` runs through the same parse -> retry -> DLQ -> commit
  // pipeline as `orders.created`, so a failing payment (e.g. a telemetry emit
  // error) is retried and, if it keeps failing, dead-lettered instead of
  // wedging its partition with infinite redelivery. The handler only logs and
  // emits the `payment-recorded` telemetry event.
  const paymentHandler = async (
    payment: PaymentCompleted,
    meta: { partition: number; offset: string },
  ): Promise<void> => {
    logger.info(
      {
        eventId: payment.eventId,
        orderId: payment.orderId,
        amountCents: payment.amountCents,
        method: payment.method,
      },
      'payment recorded',
    );
    await telemetry.emit({
      type: 'payment-recorded',
      topic: TOPIC_PAYMENT_COMPLETED,
      eventId: payment.eventId,
      orderId: payment.orderId,
      // Real broker coordinates of the consumed record (was hardcoded -1/'0').
      partition: meta.partition,
      offset: meta.offset,
      message: `Payment ${payment.amountCents} cents (${payment.method}) recorded`,
      concept: 'consumer-group',
    });
  };

  const paymentRunner = createHandlerRunner(
    broker,
    dlq,
    {
      parse: (value) => parseEvent('payments.completed', value),
      handler: paymentHandler,
      attempts: config.driver === 'confluent' ? 2 : 3,
      baseDelayMs: 50,
      telemetry,
      metrics,
      groupId: config.consumerGroupId,
      idempotency,
      ...(retryScheduler ? { retryScheduler } : {}),
    },
    logger,
  );

  // Retry-topic runner (confluent-only, D11): consumes the tiered retry
  // topics, escalating tier until max deliveries, then DLQ. It is
  // topic-aware — `retry.original-topic` says which schema to parse with.
  const retryTopicRunner = retryScheduler
    ? createRetryTopicRunner<OrderCreated | PaymentCompleted>(
        retryScheduler,
        dlq,
        {
          parse: (value, originalTopic) =>
            originalTopic === TOPIC_PAYMENT_COMPLETED
              ? parseEvent('payments.completed', value)
              : parseEvent('orders.created', value),
          handler: async (payload, meta) => {
            if (payload.type === 'payment.completed') {
              return paymentHandler(payload, meta);
            }
            return notificationHandler(payload as OrderCreated);
          },
          attempts: 2,
          baseDelayMs: 50,
          telemetry,
          metrics,
          groupId: config.consumerGroupId,
          idempotency,
        },
        logger,
      )
    : undefined;

  // ONE consumer subscribed to all pipeline topics (previously three
  // consumers shared one groupId across disjoint subscriptions, causing
  // stop-the-world rebalance pathologies). Dispatch is by source topic.
  const retryTierTopics = retryScheduler ? retryScheduler.tierTopics : [];
  const disposers: Disposer[] = [
    await broker.consume(
      [TOPIC_ORDER_CREATED, TOPIC_PAYMENT_COMPLETED, ...retryTierTopics],
      async (message, context) => {
        if (message.topic === TOPIC_ORDER_CREATED) return runner(message, context);
        if (message.topic === TOPIC_PAYMENT_COMPLETED) return paymentRunner(message, context);
        if (retryTopicRunner) return retryTopicRunner(message, context);
        throw new Error(`no handler wired for topic ${message.topic}`);
      },
      {
        groupId: config.consumerGroupId,
        fromBeginning: config.consumerFromBeginning,
        manualCommit: true,
      },
    ),
  ];

  logger.info('consumers running - press Ctrl+C to stop');

  // In-memory driver is single-process by design: the consumer self-generates a
  // sample workload so the full pipeline (produce -> parse -> retry -> DLQ ->
  // commit) is visible end to end. With BROKER_DRIVER=confluent, events come
  // from the standalone producer service instead.
  if (config.driver === 'in-memory') {
    await produceDemoWorkload(publisher, logger);
  }

  // LIFO registration (see registerGracefulShutdown): execution order is
  // consumer-disposers -> broker -> metrics-server -> tracing (LAST, so
  // final spans flush after everything else has drained).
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
        name: 'consumer-disposers',
        shutdown: async () => {
          for (const dispose of disposers) await dispose();
        },
      },
    ],
    { logger },
  );

  // The running consumers hold the event loop open, and `registerGracefulShutdown`
  // keeps the process alive via its SIGINT/SIGTERM listeners (then exits after
  // draining). No artificial keep-alive timer is needed.
}

async function produceDemoWorkload(
  publisher: TypedPublisher,
  logger: AppLogger,
): Promise<void> {
  logger.info(
    { count: DEMO_EVENTS },
    'in-memory demo mode: self-generating sample events',
  );

  for (let i = 1; i <= DEMO_EVENTS; i++) {
    const order = createSampleOrder(i);
    const key = order.orderId;
    await publisher.publishOrder(order, { key });
    await publisher.publish('payments.completed', createSamplePayment(order), { key });
  }
}

void main().catch((error) => {
  const logger = createLogger('error');
  logger.error({ err: error }, 'consumer failed');
  process.exit(1);
});
