import { createServer } from 'node:http';
import express from 'express';
import type { IMessageBroker } from '@typekafka/broker';
import { CUSTOMER_TOPIC } from '@typekafka/domain';
import {
  createBasicAuthMiddleware,
  createJsonErrorHandler,
  metricsMiddleware,
  securityHeadersMiddleware,
  type AppLogger,
  type AppMetrics,
} from '@typekafka/infra';
import { type CustomerStore } from './customer-store.js';

export interface CustomerViewServerOptions {
  broker: IMessageBroker;
  logger: AppLogger;
  store: CustomerStore;
  registry?: AppMetrics['registry'];
  /** Demo-only basic-auth (`user:password`). Off unless provided. */
  httpBasicAuth?: string;
  /**
   * Readiness probe source: `/readyz` returns 200 only when this returns
   * true (compacted-topic replay caught up). Defaults to always-ready for
   * embedders/tests that manage replay themselves.
   */
  ready?: () => boolean;
}

export interface CustomerViewServer {
  app: express.Express;
  start(port: number): Promise<{ port: number; close(): Promise<void> }>;
}

const MAX_PAGE_LIMIT = 1000;

export function createCustomerViewServer(
  options: CustomerViewServerOptions,
): CustomerViewServer {
  const { broker, logger, store, registry, httpBasicAuth, ready } = options;

  const app = express();
  app.disable('x-powered-by');
  // No body parser: this API reads no request bodies (GET/DELETE only), so
  // express.json() was dead weight.
  app.use(securityHeadersMiddleware());

  // Liveness probe stays open (no auth) so orchestrators can probe it.
  // `/health` is retained for the existing compose healthcheck.
  app.get('/health', (_req, res) => {
    res.json({ ok: true });
  });
  app.get('/healthz', (_req, res) => {
    res.json({ ok: true });
  });

  // Readiness: 503 until the compacted-topic replay has caught up to the
  // end offsets captured at startup (otherwise clients see misleading 404s
  // for customers that exist but have not been replayed yet).
  app.get('/readyz', (_req, res) => {
    const isReady = ready ? ready() : true;
    if (!isReady) {
      res.status(503).json({ ready: false });
      return;
    }
    res.json({ ready: true });
  });

  // Gate every other route with optional basic-auth. When httpBasicAuth is
  // unset this is a no-op passthrough, so demos run unchanged.
  app.use(createBasicAuthMiddleware(httpBasicAuth));

  if (registry) {
    app.get('/metrics', metricsMiddleware(registry));
  }

  app.get('/customers', (req, res) => {
    const limitParam = req.query['limit'];
    const cursorParam = req.query['cursor'];
    // Unpaginated form keeps the historical bare-array contract.
    if (limitParam === undefined && cursorParam === undefined) {
      res.json(store.list());
      return;
    }
    const limit = limitParam === undefined ? 100 : Number(limitParam);
    if (!Number.isInteger(limit) || limit < 1 || limit > MAX_PAGE_LIMIT) {
      res.status(400).json({
        error: `limit must be an integer between 1 and ${MAX_PAGE_LIMIT}`,
      });
      return;
    }
    const cursor = typeof cursorParam === 'string' && cursorParam ? cursorParam : undefined;
    const page = store.listPage({ limit, cursor });
    res.json({ customers: page.customers, nextCursor: page.nextCursor });
  });

  app.get('/customers/:id', (req, res) => {
    const customerId = req.params.id;
    const customer = customerId === undefined ? undefined : store.get(customerId);
    if (customer === undefined) {
      res.status(404).json({ error: 'Customer not found' });
      return;
    }
    res.json(customer);
  });

  app.delete('/customers/:id', async (req, res) => {
    const customerId = req.params.id;
    if (customerId === undefined) {
      res.status(404).json({ error: 'Customer not found' });
      return;
    }
    try {
      await broker.produce<string | null>(CUSTOMER_TOPIC, null, { key: customerId });
    } catch (error) {
      // The tombstone did not land: keep the read model intact and surface a
      // structured 500 instead of an unhandled rejection / HTML error page.
      logger.error({ err: error, customerId }, 'failed to publish customer tombstone');
      res.status(500).json({ error: 'Failed to delete customer' });
      return;
    }
    // No local eviction here: the read model converges when the tombstone is
    // consumed back through the changelog. Deleting locally raced with
    // in-flight consumer updates (an older record arriving after the delete
    // resurrected the customer) — single-writer-through-the-topic is the
    // correct KTable semantics. GETs are therefore eventually consistent
    // for deletes (typically tens of ms on the local stack).
    res.status(204).end();
  });

  // Structured JSON errors for anything that still escapes a handler.
  app.use(createJsonErrorHandler(logger));

  const server = createServer(app);

  return {
    app,
    async start(port) {
      await new Promise<void>((resolve, reject) => {
        const onError = (err: Error) => reject(err);
        server.once('error', onError);
        server.listen(port, () => {
          server.removeListener('error', onError);
          resolve();
        });
      });
      const address = server.address();
      const actual = typeof address === 'object' && address ? address.port : port;

      return {
        port: actual,
        async close() {
          await new Promise<void>((r) => server.close(() => r()));
        },
      };
    },
  };
}
