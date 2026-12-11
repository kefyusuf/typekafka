import { OTLPTraceExporter } from '@opentelemetry/exporter-trace-otlp-http';
import { defaultResource, resourceFromAttributes } from '@opentelemetry/resources';
import { NodeSDK } from '@opentelemetry/sdk-node';
import { ATTR_SERVICE_NAME } from '@opentelemetry/semantic-conventions';
import type { AppLogger } from './logger.js';

export interface Tracing {
  shutdown(): Promise<void>;
}

const noopTracing: Tracing = {
  shutdown: async () => {},
};

/**
 * Normalize an OTLP endpoint to the traces URL: the HTTP exporter POSTs to
 * the URL verbatim, so a bare collector origin (`http://otel-collector:4318`)
 * 404s — standard deployments configure either form. Appends `/v1/traces`
 * when the path does not already end with it.
 */
export function normalizeOtlpTracesUrl(endpoint: string): string {
  // Strip trailing slashes without a regex (CodeQL js/polynomial-redos:
  // input is operator-controlled env config).
  let trimmed = endpoint.trim();
  while (trimmed.endsWith('/')) trimmed = trimmed.slice(0, -1);
  return trimmed.endsWith('/v1/traces') ? trimmed : `${trimmed}/v1/traces`;
}

/**
 * Bootstrap manual OTel tracing (broker produce/consume spans).
 *
 * HTTP/Express auto-instrumentation is deliberately NOT bundled: it would
 * pull the whole auto-instrumentations suite into every app image. To opt
 * in HTTP server spans, install `@opentelemetry/auto-instrumentations-node`
 * (or just `@opentelemetry/instrumentation-http`) in the app and pass the
 * instrumentations to NodeSDK here, e.g.:
 *
 *   const { HttpInstrumentation } = await import(
 *     '@opentelemetry/instrumentation-http');
 *   new NodeSDK({ instrumentations: [new HttpInstrumentation()] })
 *
 * The NodeSDK also registers the default W3C TraceContext + Baggage
 * propagator, which is what makes broker header propagation work.
 */
export function initTracing(options: {
  endpoint: string;
  serviceName?: string;
  logger?: AppLogger;
}): Tracing {
  const { endpoint, serviceName, logger } = options;

  if (!endpoint.trim()) {
    return noopTracing;
  }

  const url = normalizeOtlpTracesUrl(endpoint);
  try {
    const sdk = new NodeSDK({
      resource: defaultResource().merge(
        resourceFromAttributes({
          [ATTR_SERVICE_NAME]: serviceName || 'typekafka',
        }),
      ),
      traceExporter: new OTLPTraceExporter({ url }),
    });
    sdk.start();
    logger?.info({ endpoint: url, serviceName }, 'OTel tracing enabled (OTLP HTTP exporter)');
    return { shutdown: () => sdk.shutdown() };
  } catch (error) {
    logger?.warn({ err: error }, 'OTel tracing init failed (disabled)');
    return noopTracing;
  }
}
