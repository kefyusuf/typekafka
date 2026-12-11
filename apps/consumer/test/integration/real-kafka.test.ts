import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import {
  GenericContainer,
  Network,
  Wait,
  type StartedNetwork,
  type StartedTestContainer,
} from 'testcontainers';
import { createBroker } from '@typekafka/broker';
import type { IMessageBroker, KafkaMessage } from '@typekafka/broker';
import { DLQ_TOPIC, TOPIC_ORDER_CREATED, parseEvent, type OrderCreated } from '@typekafka/domain';
import { createSampleOrder } from '@typekafka/domain/testing';
import { DlqManager, createIdempotencyFilter, type AppLogger } from '@typekafka/infra';
import { createHandlerRunner } from '../../src/handler-runner.js';

const execFileAsync = promisify(execFile);

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function isDockerAvailable(): Promise<boolean> {
  try {
    await Promise.race([
      execFileAsync('docker', ['info'], { timeout: 8000 }),
      new Promise<never>((_, reject) => setTimeout(() => reject(new Error('timeout')), 8000)),
    ]);
    return true;
  } catch {
    return false;
  }
}

async function waitFor(
  predicate: () => boolean,
  timeoutMs = 30000,
  intervalMs = 200,
): Promise<void> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (predicate()) return;
    await sleep(intervalMs);
  }
  throw new Error('waitFor timed out waiting for condition');
}

const dockerAvailable = await isDockerAvailable();

// CI sets REQUIRE_DOCKER=true: there, an unavailable Docker must FAIL the
// suite loudly instead of silently skipping every integration test.
if (!dockerAvailable && process.env.REQUIRE_DOCKER === 'true') {
  throw new Error(
    'REQUIRE_DOCKER=true but Docker is unavailable; refusing to silently skip the integration suite',
  );
}

const noopLogger = {
  info: () => {},
  warn: () => {},
  error: () => {},
  debug: () => {},
} as unknown as AppLogger;

function makeBroker(bootstrapServers: string): IMessageBroker {
  return createBroker({
    driver: 'confluent',
    connection: { brokers: [bootstrapServers], clientId: 'integration-test' },
    autoConnect: true,
  });
}

async function ensureTopics(broker: IMessageBroker): Promise<void> {
  for (let attempt = 0; attempt < 15; attempt++) {
    try {
      await broker.createTopics([
        { name: TOPIC_ORDER_CREATED, numPartitions: 1 },
        { name: DLQ_TOPIC, numPartitions: 3 },
      ]);
      return;
    } catch {
      await sleep(2000);
    }
  }
  throw new Error('failed to create topics after retries');
}

// Host port published for the PLAINTEXT (host-facing) listener. Fixed
// because KAFKA_ADVERTISED_LISTENERS must name it before the container
// starts; the internal BROKER listener (9092) stays network-private.
const HOST_PLAINTEXT_PORT = 19092;

describe.skipIf(!dockerAvailable)('real-Kafka integration suite (Docker-gated, confluent driver)', () => {
  let container: StartedTestContainer;
  let network: StartedNetwork;
  let bootstrapServers: string;

  beforeAll(async () => {
    // apache/kafka:3.7.0 (compose parity) via GenericContainer:
    // @testcontainers/kafka's KafkaContainer starter scripts hardcode the
    // Confluent image layout (/etc/confluent/docker/run) and cannot boot
    // apache images. Env mirrors the compose `kafka` service, plus a
    // host-facing PLAINTEXT listener advertised as 127.0.0.1:<fixed port>
    // so the host-side client can follow metadata redirects.
    network = await new Network().start();
    container = await new GenericContainer('apache/kafka:3.7.0')
      .withNetwork(network)
      .withNetworkAliases('kafka-it')
      .withExposedPorts({ container: 9093, host: HOST_PLAINTEXT_PORT })
      .withEnvironment({
        CLUSTER_ID: '4L6g3nShT-eMCtK--X86sw',
        KAFKA_NODE_ID: '1',
        KAFKA_PROCESS_ROLES: 'broker,controller',
        KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka-it:9094',
        KAFKA_LISTENERS: 'BROKER://:9092,PLAINTEXT://:9093,CONTROLLER://:9094',
        KAFKA_ADVERTISED_LISTENERS: `BROKER://kafka-it:9092,PLAINTEXT://127.0.0.1:${HOST_PLAINTEXT_PORT}`,
        KAFKA_LISTENER_SECURITY_PROTOCOL_MAP:
          'BROKER:PLAINTEXT,PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT',
        KAFKA_INTER_BROKER_LISTENER_NAME: 'BROKER',
        KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER',
        KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: '1',
        KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: '1',
        KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: '1',
        KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: '0',
        KAFKA_LOG_DIRS: '/tmp/kraft-combined-logs',
        KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'false',
      })
      .withWaitStrategy(Wait.forLogMessage(/Kafka Server started/))
      .withStartupTimeout(240_000)
      .start();
    bootstrapServers = `${container.getHost()}:${container.getMappedPort(9093)}`;
    const bootstrap = makeBroker(bootstrapServers);
    await bootstrap.connect();
    await ensureTopics(bootstrap);
    await bootstrap.disconnect();
  }, 300000);

  afterAll(async () => {
    await container?.stop().catch(() => {});
    await network?.stop().catch(() => {});
  });

  it('end-to-end happy path: consumes orders.created exactly once and idempotency suppresses a redelivered duplicate', async () => {
    const broker = makeBroker(bootstrapServers);
    await broker.connect();

    const idempotency = createIdempotencyFilter({ maxEntries: 1000 });
    const handled: OrderCreated[] = [];

    try {
      const dlq = new DlqManager(broker);

      const runner = createHandlerRunner(
        broker,
        dlq,
        {
          parse: (value) => parseEvent('orders.created', value),
          handler: async (order: OrderCreated) => {
            handled.push(order);
          },
          attempts: 1,
          groupId: 'it-happy',
          idempotency,
        },
        noopLogger,
      );
      // Unique group + fromBeginning: deterministic — no subscription-ready
      // sleep needed, the group replays from the topic start regardless of
      // produce timing.
      await broker.consume([TOPIC_ORDER_CREATED], runner, {
        manualCommit: true,
        groupId: 'it-happy',
        fromBeginning: true,
      });

      const order = createSampleOrder(11);
      await broker.produce(TOPIC_ORDER_CREATED, order, { key: order.orderId });
      await waitFor(() => handled.length === 1);

      // Redeliver the same event, then a NEW order: waiting for the new one
      // proves the duplicate was consumed (and skipped by idempotency)
      // rather than merely not-yet-delivered.
      await broker.produce(TOPIC_ORDER_CREATED, order, { key: order.orderId });
      const next = createSampleOrder(12);
      await broker.produce(TOPIC_ORDER_CREATED, next, { key: next.orderId });
      await waitFor(() => handled.length === 2);

      expect(handled.filter((o) => o.orderId === order.orderId)).toHaveLength(1);
      expect(handled[1]?.orderId).toBe(next.orderId);
    } finally {
      await broker.disconnect();
    }
  }, 60000);

  it('DLQ path: a handler that always throws exhausts retries and lands on the DLQ topic', async () => {
    const broker = makeBroker(bootstrapServers);
    await broker.connect();

    const deadLettered: KafkaMessage[] = [];

    try {
      const dlq = new DlqManager(broker);

      const runner = createHandlerRunner(
        broker,
        dlq,
        {
          parse: (value) => parseEvent('orders.created', value),
          handler: async () => {
            throw new Error('downstream provider unavailable');
          },
          attempts: 1,
          groupId: 'it-dlq',
        },
        noopLogger,
      );
      await broker.consume([TOPIC_ORDER_CREATED], runner, {
        manualCommit: true,
        groupId: 'it-dlq',
        fromBeginning: true,
      });
      await broker.consume([DLQ_TOPIC], (message, ctx) => {
        deadLettered.push(message);
        return ctx.commit();
      }, { fromBeginning: true });

      const order = createSampleOrder(22);
      await broker.produce(TOPIC_ORDER_CREATED, order, { key: order.orderId });
      // fromBeginning replay also dead-letters earlier tests' orders first;
      // wait for THIS order's entry specifically (metadata round-trips on
      // this setup can be slow, hence the generous deadline).
      await waitFor(
        () =>
          deadLettered.some(
            (m) =>
              (m.value as { original?: { orderId?: string } } | undefined)?.original
                ?.orderId === order.orderId,
          ),
        240_000,
      );

      const entry = deadLettered
        .map((m) => m.value as { attempts: number; original: { orderId: string } })
        .find((e) => e.original?.orderId === order.orderId);
      expect(entry?.attempts).toBe(1);
      expect(entry?.original).toMatchObject({ orderId: order.orderId });
    } finally {
      await broker.disconnect();
    }
  }, 300000);

  it('relay/consumer restart idempotency: already-processed events are not reprocessed after reconnect', async () => {
    const broker = makeBroker(bootstrapServers);
    await broker.connect();

    const idempotency = createIdempotencyFilter({ maxEntries: 1000 });
    const handled: OrderCreated[] = [];

    try {
      const dlq = new DlqManager(broker);

      const orders = [createSampleOrder(31), createSampleOrder(32), createSampleOrder(33)];

      const runner = createHandlerRunner(
        broker,
        dlq,
        {
          parse: (value) => parseEvent('orders.created', value),
          handler: async (order: OrderCreated) => {
            handled.push(order);
          },
          attempts: 1,
          groupId: 'it-restart',
          idempotency,
        },
        noopLogger,
      );
      await broker.consume([TOPIC_ORDER_CREATED], runner, {
        manualCommit: true,
        groupId: 'it-restart',
        fromBeginning: true,
      });

      for (const order of orders) {
        await broker.produce(TOPIC_ORDER_CREATED, order, { key: order.orderId });
      }
      // fromBeginning also replays earlier tests' orders through this
      // handler — wait until OUR three orders have each been handled.
      await waitFor(
        () => orders.every((o) => handled.some((h) => h.orderId === o.orderId)),
        240_000,
      );
      const before = handled.length;

      await broker.disconnect();

      // Restart with a FRESH idempotency filter (process restart loses
      // in-memory state): protection must now come from committed group
      // offsets, not the filter. The same groupId resumes after the last
      // committed offset — already-processed orders are not redelivered.
      const broker2 = makeBroker(bootstrapServers);
      await broker2.connect();
      const dlq2 = new DlqManager(broker2);
      const runner2 = createHandlerRunner(
        broker2,
        dlq2,
        {
          parse: (value) => parseEvent('orders.created', value),
          handler: async (order: OrderCreated) => {
            handled.push(order);
          },
          attempts: 1,
          groupId: 'it-restart',
          idempotency: createIdempotencyFilter({ maxEntries: 1000 }),
        },
        noopLogger,
      );
      await broker2.consume([TOPIC_ORDER_CREATED], runner2, {
        manualCommit: true,
        groupId: 'it-restart',
        fromBeginning: false,
      });

      // Liveness proof: a NEW order must flow through the restarted
      // consumer (a dead consumer would pass a mere "nothing reprocessed"
      // assertion vacuously).
      const afterRestart = createSampleOrder(34);
      await broker2.produce(TOPIC_ORDER_CREATED, afterRestart, { key: afterRestart.orderId });
      await waitFor(
        () => handled.some((h) => h.orderId === afterRestart.orderId),
        240_000,
      );
      expect(handled.length).toBeGreaterThanOrEqual(before + 1);

      // Already-processed orders were handled exactly once each.
      for (const order of orders) {
        expect(handled.filter((o) => o.orderId === order.orderId)).toHaveLength(1);
      }
      expect(handled[handled.length - 1]?.orderId).toBe(afterRestart.orderId);
      await broker2.disconnect();
    } finally {
      await broker.disconnect().catch(() => {});
    }
  }, 300000);
});
