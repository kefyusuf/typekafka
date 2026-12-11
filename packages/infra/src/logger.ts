import { trace } from '@opentelemetry/api';
import { pino, type Logger } from 'pino';

export type AppLogger = Logger;

export interface CreateLoggerOptions {
  /** Service name stamped on every record. Defaults to $SERVICE_NAME or 'typekafka'. */
  serviceName?: string;
}

/**
 * Create the application pino logger.
 *
 * Deliberately does NOT call `loadConfig()`: error-path loggers are created
 * inside `main().catch(...)` handlers, where re-validating the whole
 * environment would throw a second error and mask the original startup
 * failure. The service name is read straight from the environment.
 *
 * Hardening: sensitive fields are redacted, and the active OTel
 * `trace_id`/`span_id` are mixed into every record when a span is active.
 */
export function createLogger(level: string, options: CreateLoggerOptions = {}): AppLogger {
  const serviceName =
    options.serviceName ?? (process.env['SERVICE_NAME']?.trim() || 'typekafka');
  return pino({
    level,
    base: {
      service: serviceName,
    },
    timestamp: pino.stdTimeFunctions.isoTime,
    mixin() {
      const sc = trace.getActiveSpan()?.spanContext();
      if (!sc || !trace.isSpanContextValid(sc)) return {};
      return { trace_id: sc.traceId, span_id: sc.spanId };
    },
    redact: {
      paths: [
        'password',
        '*.password',
        'authorization',
        '*.authorization',
        'headers.authorization',
        '*.headers.authorization',
        'req.headers.authorization',
        'token',
        '*.token',
        'sasl.password',
        '*.sasl.password',
        'credentials',
        '*.credentials',
      ],
      censor: '[Redacted]',
    },
  });
}
