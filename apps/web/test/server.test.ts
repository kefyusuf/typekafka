import { afterEach, describe, expect, it } from 'vitest';
import { DatabaseSync } from 'node:sqlite';
import { createBroker, type IMessageBroker } from '@typekafka/broker';
import {
  createLogger,
  createMetrics,
  createTelemetryClient,
  OutboxRelay,
  OutboxStore,
} from '@typekafka/infra';
import type { Registry } from 'prom-client';
import { createWebServer, type WebServer } from '../src/app.js';
import { OrderStore } from '../src/order-store.js';
import { makeProducedHook } from '../src/telemetry.js';

const logger = createLogger('silent');

interface RunningServer {
  ws: WebServer;
  port: number;
  broker: IMessageBroker;
  outboxStore: OutboxStore;
  close: () => Promise<void>;
}

const setup = async (registry?: Registry): Promise<RunningServer> => {
  const broker = createBroker({
    driver: 'in-memory',
    connection: { brokers: ['in-memory://'], clientId: 'web-test' },
    memoryAutoCommit: false,
  });
  await broker.connect();
  await broker.createTopics([
    { name: 'orders.created', numPartitions: 3 },
    { name: 'payments.completed', numPartitions: 3 },
    { name: 'telemetry.events', numPartitions: 3 },
    { name: 'customers', numPartitions: 3 },
  ]);

  const db = new DatabaseSync(':memory:');
  const orderStore = new OrderStore(db);
  const outboxStore = new OutboxStore(db);
  const relay = new OutboxRelay({
    broker,
    store: outboxStore,
    logger,
    transactional: false,
    onPublished: makeProducedHook(createTelemetryClient(broker, logger)),
  });
  const ws = createWebServer({
    broker,
    logger,
    groupId: 'web-telemetry-test',
    orderStore,
    outboxStore,
    relay,
    registry,
  });
  const { port, close } = await ws.start(0);
  return { ws, port, broker, outboxStore, close };
};

const running: RunningServer[] = [];

afterEach(async () => {
  for (const r of running.splice(0)) {
    await r.close();
    await r.broker.disconnect();
  }
});

describe('web server', () => {
  it('POST /api/orders publishes an order and returns 201', async () => {
    const s = await setup();
    running.push(s);

    const res = await fetch(`http://127.0.0.1:${s.port}/api/orders`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ sku: 'MUG-WHITE', quantity: 2, unitPriceCents: 1500 }),
    });

    expect(res.status).toBe(201);
    const body = (await res.json()) as { orderId: string; totalCents: number; oversized: boolean };
    expect(body.orderId).toMatch(/^ORD-/);
    expect(body.totalCents).toBe(3000);
    expect(body.oversized).toBe(false);

    const topics = await s.broker.listTopics();
    expect(topics).toContain('orders.created');
  });

  it('GET /api/events streams telemetry frames over SSE', async () => {
    const s = await setup();
    running.push(s);

    const sse = await fetch(`http://127.0.0.1:${s.port}/api/events`);
    expect(sse.headers.get('content-type')).toContain('text/event-stream');

    const reader = sse.body!.getReader();
    const decoder = new TextDecoder();

    await fetch(`http://127.0.0.1:${s.port}/api/orders`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ sku: 'HOODIE-GREY', quantity: 1, unitPriceCents: 5000 }),
    });

    let buffer = '';
    const deadline = Date.now() + 5000;
    while (Date.now() < deadline) {
      const { done, value } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      if (buffer.includes('"type":"produced"')) break;
    }
    await reader.cancel();

    expect(buffer).toContain('"type":"produced"');
    expect(buffer).toContain('"topic":"orders.created"');
  });

  it('persists the order locally when the broker is disconnected', async () => {
    const s = await setup();
    running.push(s);
    await s.broker.disconnect();

    const res = await fetch(`http://127.0.0.1:${s.port}/api/orders`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ sku: 'MUG-WHITE', quantity: 1, unitPriceCents: 100 }),
    });
    expect(res.status).toBe(201);
    // orders.created + payments.completed + customers (customer.updated)
    expect(s.outboxStore.countPending()).toBe(3);
  });

  it('rejects invalid order input with 400 and produces nothing', async () => {
    const s = await setup();
    running.push(s);

    const received: unknown[] = [];
    const dispose = await s.broker.consume(
      ['orders.created'],
      async (message) => {
        received.push(message.value);
      },
      { groupId: 'invalid-input-check' },
    );
    try {
      const res = await fetch(`http://127.0.0.1:${s.port}/api/orders`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ sku: 'MUG-WHITE', quantity: 0, unitPriceCents: 1500 }),
      });
      expect(res.status).toBe(400);
      const body = (await res.json()) as { error: string };
      expect(body.error).toMatch(/quantity|unitPriceCents/);
    } finally {
      await dispose();
    }

    expect(received).toHaveLength(0);
    expect(s.outboxStore.countPending()).toBe(0);
  });

  it('GET /metrics returns prometheus text when a registry is provided', async () => {
    const s = await setup(createMetrics().registry);
    running.push(s);

    const res = await fetch(`http://127.0.0.1:${s.port}/metrics`);
    expect(res.status).toBe(200);
    expect(res.headers.get('content-type')).toContain('text/plain');
    expect(await res.text()).toContain('nodejs_kafka_messages_produced_total');
  });

  it('GET /metrics is not mounted when no registry is provided', async () => {
    const s = await setup();
    running.push(s);

    const res = await fetch(`http://127.0.0.1:${s.port}/metrics`);
    expect(res.status).toBe(404);
  });
});

describe('web server hardening', () => {
  const basicAuth = (user: string, pass: string) =>
    `Basic ${Buffer.from(`${user}:${pass}`).toString('base64')}`;

  async function setupHardened(
    overrides: { staticDir?: string; httpBasicAuth?: string } = {},
  ): Promise<RunningServer> {
    const broker = createBroker({
      driver: 'in-memory',
      connection: { brokers: ['in-memory://'], clientId: 'web-hardening-test' },
      memoryAutoCommit: false,
    });
    await broker.connect();
    await broker.createTopics([{ name: 'orders.created', numPartitions: 1 }]);
    const db = new DatabaseSync(':memory:');
    const orderStore = new OrderStore(db);
    const outboxStore = new OutboxStore(db);
    const relay = new OutboxRelay({ broker, store: outboxStore, logger, transactional: false });
    const ws = createWebServer({
      broker,
      logger,
      groupId: 'web-hardening-test',
      orderStore,
      outboxStore,
      relay,
      ...overrides,
    });
    const { port, close } = await ws.start(0);
    return { ws, port, broker, outboxStore, close };
  }

  it('gates static assets behind basic auth while /api/health stays open', async () => {
    const { mkdtempSync, writeFileSync, rmSync } = await import('node:fs');
    const { tmpdir } = await import('node:os');
    const { join } = await import('node:path');
    const dir = mkdtempSync(join(tmpdir(), 'typekafka-static-'));
    writeFileSync(join(dir, 'index.html'), '<h1>demo</h1>');
    const { mkdirSync } = await import('node:fs');
    mkdirSync(join(dir, 'assets'), { recursive: true });
    writeFileSync(join(dir, 'assets', 'app-abc123.js'), 'console.log(1)');
    const s = await setupHardened({ staticDir: dir, httpBasicAuth: 'alice:secret' });
    running.push(s);
    try {
      const unauthenticated = await fetch(`http://127.0.0.1:${s.port}/`);
      expect(unauthenticated.status).toBe(401);

      const health = await fetch(`http://127.0.0.1:${s.port}/api/health`);
      expect(health.status).toBe(200);
      expect(await health.json()).toEqual({ ok: true });

      const authenticated = await fetch(`http://127.0.0.1:${s.port}/`, {
        headers: { authorization: basicAuth('alice', 'secret') },
      });
      expect(authenticated.status).toBe(200);
      // Entry document must revalidate; hashed assets are immutable.
      expect(authenticated.headers.get('cache-control')).toContain('no-cache');
      expect(await authenticated.text()).toContain('<h1>demo</h1>');

      const asset = await fetch(`http://127.0.0.1:${s.port}/assets/app-abc123.js`, {
        headers: { authorization: basicAuth('alice', 'secret') },
      });
      expect(asset.status).toBe(200);
      expect(asset.headers.get('cache-control')).toContain('immutable');
      expect(asset.headers.get('cache-control')).toContain('max-age=31536000');
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('rejects integer-overflow and unbounded order payloads with 400', async () => {
    const s = await setupHardened();
    running.push(s);

    const overflow = await fetch(`http://127.0.0.1:${s.port}/api/orders`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ quantity: 9007199254740991, unitPriceCents: 9007199254740991 }),
    });
    expect(overflow.status).toBe(400);

    const whitespaceSku = await fetch(`http://127.0.0.1:${s.port}/api/orders`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ sku: '   ', quantity: 1, unitPriceCents: 100 }),
    });
    expect(whitespaceSku.status).toBe(400);

    const longSku = await fetch(`http://127.0.0.1:${s.port}/api/orders`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ sku: 'x'.repeat(65), quantity: 1, unitPriceCents: 100 }),
    });
    expect(longSku.status).toBe(400);
    expect(s.outboxStore.countPending()).toBe(0);
  });

  it('returns structured JSON (not HTML) for malformed and oversized bodies', async () => {
    const s = await setupHardened();
    running.push(s);

    const malformed = await fetch(`http://127.0.0.1:${s.port}/api/orders`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: '{ not json',
    });
    expect(malformed.status).toBe(400);
    expect(malformed.headers.get('content-type')).toContain('application/json');
    expect(await malformed.json()).toEqual({ error: 'Malformed JSON body' });

    const oversized = await fetch(`http://127.0.0.1:${s.port}/api/orders`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        sku: 'x'.repeat(20_000),
        quantity: 1,
        unitPriceCents: 100,
      }),
    });
    expect(oversized.status).toBe(413);
    expect(await oversized.json()).toEqual({ error: 'Request body too large' });
  });

  it('sends hardening headers and no X-Powered-By', async () => {
    const s = await setupHardened();
    running.push(s);

    const res = await fetch(`http://127.0.0.1:${s.port}/api/health`);
    expect(res.headers.get('x-powered-by')).toBeNull();
    expect(res.headers.get('x-content-type-options')).toBe('nosniff');
    expect(res.headers.get('content-security-policy')).toContain("default-src 'self'");
    expect(res.headers.get('content-security-policy')).toContain("frame-ancestors 'none'");
    expect(res.headers.get('cross-origin-opener-policy')).toBe('same-origin');
    expect(res.headers.get('permissions-policy')).toContain('camera=()');
  });
});

describe('makeProducedHook', () => {
  it('increments outboxPublishedTotal for the published topic when metrics are passed', async () => {
    const metrics = createMetrics();
    const hook = makeProducedHook(createTelemetryClient(null, logger), metrics);

    await hook({
      row: {
        id: 1,
        topic: 'orders.created',
        payload: { eventId: 'evt-1', orderId: 'ORD-1' },
        key: 'ORD-1',
        createdAt: new Date().toISOString(),
        attempts: 0,
        traceparent: null,
        tracestate: null,
      },
      result: { topic: 'orders.created', partition: 0, offset: '0' },
    });

    const values = (await metrics.outboxPublishedTotal.get()).values;
    const topicValue = values.find((v) => v.labels['topic'] === 'orders.created');
    expect(topicValue?.value).toBe(1);
  });
});
