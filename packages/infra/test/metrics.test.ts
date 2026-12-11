import { describe, expect, it } from 'vitest';
import { Counter, Histogram, Registry } from 'prom-client';
import { createMetrics, startMetricsServer } from '../src/metrics.js';

describe('createMetrics', () => {
  it('exposes all six handles sharing one registry', () => {
    const metrics = createMetrics();

    expect(metrics.registry).toBeInstanceOf(Registry);
    const counters: ReadonlyArray<readonly [string, Counter<string>]> = [
      ['nodejs_kafka_messages_produced_total', metrics.messagesProduced],
      ['nodejs_kafka_messages_consumed_total', metrics.messagesConsumed],
      ['nodejs_kafka_retries_total', metrics.retriesTotal],
      ['nodejs_kafka_dlq_total', metrics.dlqTotal],
      ['nodejs_kafka_outbox_published_total', metrics.outboxPublishedTotal],
    ];
    for (const [name, handle] of counters) {
      expect(handle).toBeInstanceOf(Counter);
      expect(metrics.registry.getSingleMetric(name)).toBe(handle);
    }
    expect(metrics.handlerDurationSeconds).toBeInstanceOf(Histogram);
    expect(
      metrics.registry.getSingleMetric('nodejs_kafka_handler_duration_seconds'),
    ).toBe(metrics.handlerDurationSeconds);
  });

  it('records a produced counter increment', async () => {
    const metrics = createMetrics();
    metrics.messagesProduced.labels({ topic: 'orders.created' }).inc();

    const json = await metrics.registry.getMetricsAsJSON();
    const counter = json.find(
      (m) => m.name === 'nodejs_kafka_messages_produced_total',
    );
    expect(counter?.values[0]?.value).toBe(1);
  });

  it('records a handler duration observation in seconds', async () => {
    const metrics = createMetrics();
    metrics.handlerDurationSeconds.labels({ topic: 'orders.created' }).observe(0.012);

    const json = await metrics.registry.getMetricsAsJSON();
    const histogram = json.find(
      (m) => m.name === 'nodejs_kafka_handler_duration_seconds',
    );
    const sum = histogram?.values.find((v) => v.value === 0.012)?.value;
    expect(sum).toBe(0.012);
  });

  it('uses second-scale histogram buckets (Prometheus base units)', async () => {
    const metrics = createMetrics();
    metrics.handlerDurationSeconds.labels({ topic: 'orders.created' }).observe(0.012);

    const values = (await metrics.handlerDurationSeconds.get()).values;
    const boundaries = values
      .map((v) => v.labels['le'])
      .filter((le) => le !== undefined && le !== '+Inf')
      .map(Number);
    expect(boundaries.length).toBeGreaterThan(0);
    // Buckets extend past 1s so slow handlers (retries, provider timeouts)
    // don't all pile into +Inf.
    expect(Math.max(...boundaries)).toBe(10);
    expect(boundaries).toContain(0.001);
    expect(boundaries).toContain(2.5);
    expect(boundaries).toContain(5);
  });

  it('collects process default metrics into the registry', async () => {
    const metrics = createMetrics();
    const output = await metrics.registry.metrics();
    expect(output).toContain('process_cpu_user_seconds_total');
    expect(output).toContain('nodejs_eventloop_lag_seconds');
  });
});

describe('startMetricsServer', () => {
  it('records idempotency skips in the exported counter', async () => {
    const metrics = createMetrics();
    metrics.idempotencySkipped.labels({ topic: 'orders.created' }).inc();
    metrics.idempotencySkipped.labels({ topic: 'orders.created' }).inc();
    metrics.idempotencySkipped.labels({ topic: 'payments.completed' }).inc();

    const output = await metrics.registry.metrics();
    expect(output).toContain('nodejs_kafka_idempotency_skipped_total{topic="orders.created"} 2');
    expect(output).toContain('nodejs_kafka_idempotency_skipped_total{topic="payments.completed"} 1');
  });

  it('gates /metrics behind basic auth when credentials are configured', async () => {
    const metrics = createMetrics();
    const server = await startMetricsServer(0, metrics.registry, 'alice:secret');
    try {
      const unauthenticated = await fetch(`http://127.0.0.1:${server.port}/metrics`);
      expect(unauthenticated.status).toBe(401);

      const authenticated = await fetch(`http://127.0.0.1:${server.port}/metrics`, {
        headers: {
          authorization: `Basic ${Buffer.from('alice:secret').toString('base64')}`,
        },
      });
      expect(authenticated.status).toBe(200);
    } finally {
      await server.close();
    }
  });

  it('serves the registry at /metrics', async () => {
    const metrics = createMetrics();
    metrics.messagesProduced.labels({ topic: 'orders.created' }).inc();
    const server = await startMetricsServer(0, metrics.registry);

    try {
      const res = await fetch(`http://127.0.0.1:${server.port}/metrics`);
      expect(res.status).toBe(200);
      expect((res.headers.get('content-type') ?? '').startsWith('text/plain')).toBe(
        true,
      );
      const body = await res.text();
      expect(body).toContain('nodejs_kafka_messages_produced_total');
    } finally {
      await server.close();
    }
  });

  it('returns 404 for unknown paths', async () => {
    const metrics = createMetrics();
    const server = await startMetricsServer(0, metrics.registry);

    try {
      const res = await fetch(`http://127.0.0.1:${server.port}/`);
      expect(res.status).toBe(404);
    } finally {
      await server.close();
    }
  });

  it('serves /healthz and /readyz probes (readyz gates on isReady)', async () => {
    const metrics = createMetrics();
    let ready = false;
    const server = await startMetricsServer(0, metrics.registry, undefined, {
      isReady: () => ready,
    });

    try {
      const live = await fetch(`http://127.0.0.1:${server.port}/healthz`);
      expect(live.status).toBe(200);
      expect(await live.json()).toEqual({ ok: true });

      const notReady = await fetch(`http://127.0.0.1:${server.port}/readyz`);
      expect(notReady.status).toBe(503);
      expect(await notReady.json()).toEqual({ ready: false });

      ready = true;
      const isReadyRes = await fetch(`http://127.0.0.1:${server.port}/readyz`);
      expect(isReadyRes.status).toBe(200);
      expect(await isReadyRes.json()).toEqual({ ready: true });
    } finally {
      await server.close();
    }
  });

  it('stops accepting connections after close()', async () => {
    const metrics = createMetrics();
    const server = await startMetricsServer(0, metrics.registry);

    await server.close();

    await expect(
      fetch(`http://127.0.0.1:${server.port}/metrics`),
    ).rejects.toThrow();
  });
});
