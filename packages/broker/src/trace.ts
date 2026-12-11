import {
  context,
  propagation,
  trace,
  SpanKind,
  SpanStatusCode,
  type Attributes,
  type Context,
  type Span,
} from '@opentelemetry/api';

const tracer = trace.getTracer('@typekafka/broker');

/** Header names carried across the Kafka boundary (W3C propagation). */
const PROPAGATION_HEADERS = ['traceparent', 'tracestate', 'baggage'] as const;

/**
 * Serialize the active W3C trace context into headers via the globally
 * registered `TextMapPropagator` (the NodeSDK default composite:
 * TraceContext + Baggage), preserving `tracestate`/`baggage` instead of
 * the previous hand-rolled traceparent-only formatting. Returns the
 * headers unchanged when no propagator/span is active (e.g. no OTel SDK
 * registered), so untraced producers pay nothing.
 */
export function injectTraceContext(
  headers?: Record<string, string | string[]>,
): Record<string, string | string[]> | undefined {
  const carrier: Record<string, string> = {};
  propagation.inject(context.active(), carrier);
  const propagated: Record<string, string> = {};
  for (const name of PROPAGATION_HEADERS) {
    const value = carrier[name];
    if (value) propagated[name] = value;
  }
  if (Object.keys(propagated).length === 0) return headers;
  return { ...(headers ?? {}), ...propagated };
}

/**
 * Reverse of {@link injectTraceContext}: extract the W3C context from
 * message headers via the registered propagator and validate it with
 * `trace.isSpanContextValid` (rejects zero IDs, malformed/uppercase hex,
 * and version `ff` per the W3C spec). Returns undefined for absent or
 * invalid contexts so consumers simply start a fresh trace.
 */
export function extractParentContext(
  headers?: Record<string, string | string[]>,
): Context | undefined {
  if (!headers) return undefined;
  const carrier: Record<string, string> = {};
  for (const [name, value] of Object.entries(headers)) {
    const v = Array.isArray(value) ? value[0] : value;
    if (v !== undefined) carrier[name.toLowerCase()] = String(v);
  }
  if (!('traceparent' in carrier)) return undefined;
  const extracted = propagation.extract(context.active(), carrier);
  const spanContext = trace.getSpanContext(extracted);
  if (!spanContext || !trace.isSpanContextValid(spanContext)) return undefined;
  return extracted;
}

export interface SpanCallOptions {
  /** Span kind (PRODUCER/CONSUMER per OTel Messaging SemConv). Default INTERNAL. */
  kind?: SpanKind;
  /** Attributes set at span creation (visible to head samplers). */
  attributes?: Attributes;
  /** Parent context extracted at the Kafka boundary, when present. */
  parentContext?: Context;
}

/**
 * Runs `fn` inside a span created with the given kind/attributes (set at
 * creation time, visible to head-based samplers). On success the span
 * status is left UNSET per the OTel API specification (setting OK is
 * reserved for explicit instrumentation decisions); on failure the
 * exception is recorded and the status set to ERROR.
 */
export async function withSpan<T>(
  name: string,
  options: SpanCallOptions,
  fn: () => Promise<T>,
): Promise<T> {
  const { kind = SpanKind.INTERNAL, attributes, parentContext } = options;
  const run = <R>(cb: () => R): R =>
    parentContext ? context.with(parentContext, cb) : cb();
  return run(() =>
    tracer.startActiveSpan(name, { kind, attributes }, async (span: Span) => {
      try {
        const result = await fn();
        return result;
      } catch (error) {
        span.recordException(error instanceof Error ? error : new Error(String(error)));
        span.setStatus({ code: SpanStatusCode.ERROR });
        throw error;
      } finally {
        span.end();
      }
    }),
  );
}
