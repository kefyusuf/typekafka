import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { propagation, SpanKind, SpanStatusCode, trace } from '@opentelemetry/api';
import { CompositePropagator, W3CBaggagePropagator, W3CTraceContextPropagator } from '@opentelemetry/core';
import {
  BasicTracerProvider,
  InMemorySpanExporter,
  SimpleSpanProcessor,
} from '@opentelemetry/sdk-trace-base';
import { createBroker } from '../src/index.js';
import { withSpan } from '../src/trace.js';
import type { BrokerConfig } from '../src/config.js';

function makeBroker(): ReturnType<typeof createBroker> {
  return createBroker({
    driver: 'in-memory',
    connection: { brokers: ['in-memory://'], clientId: 'test' },
  } satisfies BrokerConfig);
}

describe('manual OTel spans', () => {
  let provider: BasicTracerProvider;
  let exporter: InMemorySpanExporter;

  beforeAll(() => {
    propagation.setGlobalPropagator(
      new CompositePropagator({
        propagators: [new W3CTraceContextPropagator(), new W3CBaggagePropagator()],
      }),
    );
    exporter = new InMemorySpanExporter();
    provider = new BasicTracerProvider({
      spanProcessors: [new SimpleSpanProcessor(exporter)],
    });
    trace.setGlobalTracerProvider(provider);
  });

  afterAll(async () => {
    await provider.forceFlush();
    await provider.shutdown();
    trace.disable();
    propagation.disable();
  });

  beforeEach(() => {
    exporter.reset();
  });

  it('exports a produce span with messaging attributes', async () => {
    const broker = makeBroker();
    await broker.connect();
    await broker.createTopics([{ name: 'orders.created', numPartitions: 3 }]);

    await broker.produce('orders.created', { orderId: 'ORD-1' }, { key: 'k1' });

    await new Promise((r) => setTimeout(r, 10));

    const produce = exporter.getFinishedSpans().find((s) => s.name.startsWith('publish'));
    expect(produce).toBeDefined();
    expect(produce?.kind).toBe(SpanKind.PRODUCER);
    expect(produce?.attributes['messaging.system']).toBe('kafka');
    expect(produce?.attributes['messaging.destination.name']).toBe('orders.created');
    expect(produce?.attributes['messaging.operation.type']).toBe('publish');
    expect(produce?.attributes).toHaveProperty('messaging.kafka.destination.partition');
    // Per OTel API spec, successful spans keep status UNSET (not OK).
    expect(produce?.status.code).toBe(SpanStatusCode.UNSET);

    await broker.disconnect();
  });

  it('exports a consume span around the handler invocation', async () => {
    const broker = makeBroker();
    await broker.connect();
    await broker.createTopics([{ name: 'orders.created', numPartitions: 3 }]);

    await broker.consume(
      ['orders.created'],
      async (message) => {
        expect(message.value).toEqual({ orderId: 'ORD-1' });
      },
      { groupId: 'trace-test-group' },
    );
    await broker.produce('orders.created', { orderId: 'ORD-1' }, { key: 'k1' });

    await new Promise((r) => setTimeout(r, 10));

    const consume = exporter
      .getFinishedSpans()
      .find((s) => s.kind === SpanKind.CONSUMER);
    expect(consume).toBeDefined();
    expect(consume?.attributes['messaging.system']).toBe('kafka');
    expect(consume?.attributes['messaging.destination.name']).toBe('orders.created');
    expect(consume?.attributes['messaging.operation.type']).toBe('process');
    expect(consume?.attributes['messaging.consumer.group.name']).toBe('trace-test-group');
    expect(consume?.attributes).toHaveProperty('messaging.kafka.offset');
    expect(consume?.attributes).toHaveProperty('messaging.kafka.destination.partition');
    expect(consume?.status.code).toBe(SpanStatusCode.UNSET);

    await broker.disconnect();
  });

  it('marks a failing span as error and records the exception', async () => {
    await expect(
      withSpan('test', { attributes: { k: 'v' } }, async () => {
        throw new Error('boom');
      }),
    ).rejects.toThrow('boom');

    const span = exporter.getFinishedSpans().find((s) => s.name === 'test');
    expect(span).toBeDefined();
    expect(span?.status.code).toBe(SpanStatusCode.ERROR);
    expect(span?.events.some((e) => e.name === 'exception')).toBe(true);
  });
});
