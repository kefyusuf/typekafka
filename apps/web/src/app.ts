import { randomUUID } from 'node:crypto';
import { createServer } from 'node:http';
import express from 'express';
import type { Disposer, IMessageBroker } from '@typekafka/broker';
import { OVERSIZED_THRESHOLD_CENTS, type OrderCreated } from '@typekafka/domain';
import { TELEMETRY_TOPIC, TelemetryEventSchema } from '@typekafka/domain/telemetry';
import { createSamplePayment } from '@typekafka/domain/testing';
import { z } from 'zod';
import {
  createBasicAuthMiddleware,
  createJsonErrorHandler,
  metricsMiddleware,
  securityHeadersMiddleware,
  type AppLogger,
  type AppMetrics,
  type OutboxRelay,
  type OutboxStore,
} from '@typekafka/infra';
import { type OrderStore } from './order-store.js';
import { SseHub } from './sse.js';

export interface WebServerOptions {
  broker: IMessageBroker;
  logger: AppLogger;
  groupId: string;
  staticDir?: string;
  orderStore: OrderStore;
  outboxStore: OutboxStore;
  relay: OutboxRelay;
  registry?: AppMetrics['registry'];
  /** Demo-only basic-auth (`user:password`). Off unless provided. */
  httpBasicAuth?: string;
}

export interface WebServer {
  app: express.Express;
  start(port: number): Promise<{ port: number; close(): Promise<void> }>;
}

/**
 * Bounded request contract for `POST /api/orders`. String fields are trimmed
 * and length-capped; numeric fields are positive integers with caps that
 * keep `quantity * unitPriceCents` inside the safe-integer range (also
 * re-checked explicitly so the invariant does not depend on the caps).
 */
const CreateOrderBodySchema = z
  .object({
    sku: z.string().trim().min(1).max(64).optional(),
    quantity: z.number().int().positive().max(1_000_000),
    unitPriceCents: z.number().int().positive().max(1_000_000_000),
    customerId: z.string().trim().min(1).max(64).optional(),
  })
  .strict()
  .refine((body) => Number.isSafeInteger(body.quantity * body.unitPriceCents), {
    message: 'quantity * unitPriceCents exceeds the safe integer range',
    path: ['quantity'],
  });

export function createWebServer(options: WebServerOptions): WebServer {
  const { broker, logger, groupId, staticDir, orderStore, outboxStore, relay, registry, httpBasicAuth } =
    options;
  const hub = new SseHub();

  // Deterministic, process-local customer id generator (no Math.random per
  // request). Only used when the caller does not supply a customerId.
  let nextCustomerSeq = 1000;

  const app = express();
  app.disable('x-powered-by');
  app.use(securityHeadersMiddleware());

  // Health probe stays open (no auth) so orchestrators can probe it.
  app.get('/api/health', (_req, res) => {
    res.json({ ok: true });
  });

  // Gate EVERYTHING else — static UI assets included — with optional
  // basic-auth. (Previously express.static was mounted before auth, serving
  // the UI unauthenticated and breaking browser auth prompts for the API.)
  // When httpBasicAuth is unset this is a no-op passthrough.
  app.use(createBasicAuthMiddleware(httpBasicAuth));

  if (staticDir) {
    app.use(
      express.static(staticDir, {
        setHeaders(res, filePath) {
          const normalized = filePath.replace(/\\/g, '/');
          if (normalized.endsWith('index.html')) {
            // The entry document must revalidate so new deployments are
            // picked up immediately...
            res.setHeader('Cache-Control', 'no-cache');
          } else if (normalized.includes('/assets/')) {
            // ...while Vite-hashed assets are immutable by content hash.
            res.setHeader('Cache-Control', 'public, max-age=31536000, immutable');
          }
        },
      }),
    );
  }

  // Explicit small JSON body limit for the API surface (413 beyond it).
  app.use(express.json({ limit: '16kb' }));

  if (registry) {
    app.get('/metrics', metricsMiddleware(registry));
  }

  app.post('/api/orders', async (req, res) => {
    const parsed = CreateOrderBodySchema.safeParse(req.body ?? {});
    if (!parsed.success) {
      const fields = parsed.error.issues.map((i) => i.path.join('.') || 'body').join(', ');
      res.status(400).json({
        error: `Invalid order input: ${fields} (quantity and unitPriceCents must be positive integers within safe bounds)`,
        issues: parsed.error.issues.map((i) => ({
          path: i.path.join('.'),
          message: i.message,
        })),
      });
      return;
    }
    const { quantity, unitPriceCents } = parsed.data;
    const sku = parsed.data.sku ?? 'TSHIRT-BLACK';
    const customerId = parsed.data.customerId ?? `CUST-${nextCustomerSeq++}`;

    const order: OrderCreated = {
      type: 'order.created',
      eventId: randomUUID(),
      occurredAt: new Date().toISOString(),
      orderId: `ORD-${randomUUID().slice(0, 8).toUpperCase()}`,
      customerId,
      currency: 'USD',
      schemaVersion: 1,
      items: [{ sku, quantity, priceCents: unitPriceCents }],
      totalCents: quantity * unitPriceCents,
    };

    const payment = createSamplePayment(order);

    try {
      orderStore.createOrderWithOutbox(order, payment, outboxStore);
      res.status(201).json({
        orderId: order.orderId,
        totalCents: order.totalCents,
        oversized: order.totalCents > OVERSIZED_THRESHOLD_CENTS,
      });
    } catch (error) {
      logger.error({ err: error }, 'failed to persist order');
      res.status(500).json({ error: 'Failed to persist order' });
    }
  });

  app.get('/api/events', (req, res) => {
    // Bounded hub: refuse new SSE clients at capacity with 503 BEFORE
    // committing to SSE headers, instead of growing FD/memory unbounded.
    const lastEventIdHeader = req.headers['last-event-id'];
    const lastEventId = Array.isArray(lastEventIdHeader)
      ? lastEventIdHeader[0]
      : lastEventIdHeader;
    if (!hub.add(res, lastEventId)) {
      res.status(503).json({ error: 'too many SSE clients' });
      return;
    }
    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache, no-transform');
    res.setHeader('Connection', 'keep-alive');
    // Disable proxy buffering (nginx) so frames flush immediately.
    res.setHeader('X-Accel-Buffering', 'no');
    res.flushHeaders();
    res.write('retry: 2000\n\n');
    req.on('close', () => hub.remove(res));
  });

  // Structured JSON errors for malformed/oversized bodies and failures.
  app.use(createJsonErrorHandler(logger));

  const server = createServer(app);
  let consumer: Disposer | null = null;
  let relayDisposer: Disposer | null = null;

  const rollbackStart = async (): Promise<void> => {
    if (relayDisposer) await relayDisposer().catch(() => {});
    relayDisposer = null;
    if (consumer) await consumer().catch(() => {});
    consumer = null;
    hub.close();
    if (server.listening) {
      await new Promise<void>((r) => server.close(() => r()));
    }
  };

  return {
    app,
    async start(port) {
      try {
        consumer = await broker.consume(
          [TELEMETRY_TOPIC],
          async (message) => {
            const parsed = TelemetryEventSchema.safeParse(message.value);
            if (parsed.success) hub.broadcast(parsed.data);
          },
          { groupId, fromBeginning: false, manualCommit: false },
        );

        relayDisposer = await relay.start();

        await new Promise<void>((resolve, reject) => {
          const onError = (err: Error) => reject(err);
          server.once('error', onError);
          server.listen(port, () => {
            server.removeListener('error', onError);
            resolve();
          });
        });
      } catch (error) {
        // Roll back partial startup (consumer/relay already running) so a
        // failed listen cannot leak half-started resources.
        await rollbackStart();
        throw error;
      }
      const address = server.address();
      const actual = typeof address === 'object' && address ? address.port : port;

      return {
        port: actual,
        async close() {
          // 1. Stop HTTP first: end SSE streams, drop idle keep-alive
          //    sockets, and stop accepting new connections.
          hub.close();
          server.closeIdleConnections?.();
          const closed = new Promise<void>((r) => server.close(() => r()));
          server.closeAllConnections?.();
          // 2. Then drain the relay and telemetry consumer.
          if (relayDisposer) await relayDisposer().catch(() => {});
          if (consumer) await consumer().catch(() => {});
          await closed;
        },
      };
    },
  };
}
