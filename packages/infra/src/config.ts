import { z } from 'zod';

const nonEmpty = (label: string) =>
  z.string().trim().min(1, `${label} is required`);

/** TCP port must be in the bindable range (0 and >65535 are never valid here). */
const tcpPort = (label: string) =>
  z.coerce.number().int(`${label} must be an integer`).min(1, `${label} must be >= 1`).max(65535, `${label} must be <= 65535`);

/** Empty (feature off) or a syntactically valid URL. */
const optionalUrl = (label: string) =>
  z
    .string()
    .trim()
    .refine((v) => v === '' || (() => { try { new URL(v); return true; } catch { return false; } })(), {
      message: `${label} must be empty or a valid URL`,
    })
    .default('');

export const BrokerEnvSchema = z.object({
  BROKER_DRIVER: z.enum(['in-memory', 'confluent']).default('in-memory'),
  BROKER_BROKERS: z
    .string()
    .refine(
      (v) => v.split(',').map((s) => s.trim()).filter(Boolean).length > 0,
      { message: 'BROKER_BROKERS must list at least one broker host:port' },
    )
    .default('kafka:9092'),
  BROKER_CLIENT_ID: nonEmpty('BROKER_CLIENT_ID').default('typekafka-demo'),
  BROKER_SASL_USERNAME: z.string().optional(),
  BROKER_SASL_PASSWORD: z.string().optional(),
  // Optional (no default): present-but-credential-less is a config error
  // caught in loadConfig; absent + credentials present means PLAIN.
  BROKER_SASL_MECHANISM: z
    .enum(['PLAIN', 'SCRAM-SHA-256', 'SCRAM-SHA-512'])
    .optional(),
  BROKER_SSL_CA_PATH: z.string().default(''),
  BROKER_SSL_CERT_PATH: z.string().default(''),
  BROKER_SSL_KEY_PATH: z.string().default(''),
  BROKER_SSL_KEY_PASSWORD: z.string().default(''),
  SCHEMA_REGISTRY_URL: optionalUrl('SCHEMA_REGISTRY_URL'),
  BROKER_MEMORY_AUTO_COMMIT: z
    .enum(['true', 'false'])
    .default('true')
    .transform((v) => v === 'true'),
  CONSUMER_GROUP_ID: nonEmpty('CONSUMER_GROUP_ID').default('notification-service'),
  CONSUMER_FROM_BEGINNING: z
    .enum(['true', 'false'])
    .default('true')
    .transform((v) => v === 'true'),
  LOG_LEVEL: z
    .enum(['trace', 'debug', 'info', 'warn', 'error', 'fatal'])
    .default('info'),
  WEB_PORT: tcpPort('WEB_PORT').default(3000),
  TELEMETRY_GROUP_ID: z.string().trim().min(1).default('web-telemetry'),
  SERVICE_NAME: nonEmpty('SERVICE_NAME').default('typekafka'),
  CUSTOMER_VIEW_PORT: tcpPort('CUSTOMER_VIEW_PORT').default(3001),
  CUSTOMER_VIEW_GROUP_ID: z.string().trim().min(1).default('customer-view'),
  OTEL_EXPORTER_OTLP_ENDPOINT: optionalUrl('OTEL_EXPORTER_OTLP_ENDPOINT'),
  OTEL_SERVICE_NAME: z.string().default(''),
  METRICS_PORT: z
    .string()
    .trim()
    .refine(
      (v) => v === '' || (/^\d+$/.test(v) && Number(v) >= 1 && Number(v) <= 65535),
      { message: 'METRICS_PORT must be empty or an integer in 1..65535' },
    )
    .default(''),
  // OPTIONAL demo-only HTTP basic-auth for the app UIs and /metrics surfaces.
  // Format "user:password" in plain text. OFF unless set. For production,
  // source credentials from a secrets manager instead of an env var.
  HTTP_BASIC_AUTH: z.string().optional(),
});

export type BrokerEnv = z.infer<typeof BrokerEnvSchema>;

export interface AppConfig {
  driver: BrokerEnv['BROKER_DRIVER'];
  brokers: string[];
  clientId: string;
  sasl?: { username: string; password: string; mechanism?: BrokerEnv['BROKER_SASL_MECHANISM'] };
  ssl?: { ca?: string; cert?: string; key?: string; keyPassword?: string };
  /** Schema Registry URL (Avro codec). Empty -> JSON codec. */
  schemaRegistryUrl: string;
  memoryAutoCommit: boolean;
  consumerGroupId: string;
  consumerFromBeginning: boolean;
  logLevel: BrokerEnv['LOG_LEVEL'];
  webPort: number;
  telemetryGroupId: string;
  serviceName: string;
  customerViewPort: number;
  customerViewGroupId: string;
  otelEndpoint: string;
  otelServiceName: string;
  metricsPort: string;
  /** Demo-only basic-auth (`user:password`) for HTTP/metrics surfaces. Off unless set. */
  httpBasicAuth?: string;
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): AppConfig {
  const parsed = BrokerEnvSchema.safeParse(env);

  if (!parsed.success) {
    const details = parsed.error.issues
      .map((i) => `  - ${i.path.join('.')}: ${i.message}`)
      .join('\n');
    throw new Error(`Invalid environment configuration:\n${details}`);
  }

  const e = parsed.data;

  // Cross-field fail-fast: partial security configs must never silently
  // downgrade (e.g. username without password used to become plaintext).
  const problems: string[] = [];
  const hasSaslUser = Boolean(e.BROKER_SASL_USERNAME);
  const hasSaslPass = Boolean(e.BROKER_SASL_PASSWORD);
  if (hasSaslUser !== hasSaslPass) {
    problems.push(
      hasSaslUser
        ? 'BROKER_SASL_USERNAME is set but BROKER_SASL_PASSWORD is missing (partial SASL config would silently downgrade to plaintext)'
        : 'BROKER_SASL_PASSWORD is set but BROKER_SASL_USERNAME is missing (partial SASL config would silently downgrade to plaintext)',
    );
  }
  if (e.BROKER_SASL_MECHANISM && !hasSaslUser && !hasSaslPass) {
    problems.push('BROKER_SASL_MECHANISM is set without BROKER_SASL_USERNAME/BROKER_SASL_PASSWORD');
  }
  const hasCert = Boolean(e.BROKER_SSL_CERT_PATH);
  const hasKey = Boolean(e.BROKER_SSL_KEY_PATH);
  if (hasCert !== hasKey) {
    problems.push(
      hasCert
        ? 'BROKER_SSL_CERT_PATH is set but BROKER_SSL_KEY_PATH is missing (mTLS requires both cert and key)'
        : 'BROKER_SSL_KEY_PATH is set but BROKER_SSL_CERT_PATH is missing (mTLS requires both cert and key)',
    );
  }
  if (e.BROKER_SSL_KEY_PASSWORD && !hasKey) {
    problems.push('BROKER_SSL_KEY_PASSWORD is set without BROKER_SSL_KEY_PATH');
  }
  if (problems.length > 0) {
    throw new Error(
      `Invalid environment configuration:\n${problems.map((p) => `  - ${p}`).join('\n')}`,
    );
  }

  return {
    driver: e.BROKER_DRIVER,
    brokers: e.BROKER_BROKERS.split(',').map((s) => s.trim()).filter(Boolean),
    clientId: e.BROKER_CLIENT_ID,
    sasl:
      e.BROKER_SASL_USERNAME && e.BROKER_SASL_PASSWORD
        ? {
            username: e.BROKER_SASL_USERNAME,
            password: e.BROKER_SASL_PASSWORD,
            mechanism: e.BROKER_SASL_MECHANISM ?? 'PLAIN',
          }
        : undefined,
    ssl:
      e.BROKER_SSL_CA_PATH ||
      e.BROKER_SSL_CERT_PATH ||
      e.BROKER_SSL_KEY_PATH ||
      e.BROKER_SSL_KEY_PASSWORD
        ? {
            ...(e.BROKER_SSL_CA_PATH ? { ca: e.BROKER_SSL_CA_PATH } : {}),
            ...(e.BROKER_SSL_CERT_PATH ? { cert: e.BROKER_SSL_CERT_PATH } : {}),
            ...(e.BROKER_SSL_KEY_PATH ? { key: e.BROKER_SSL_KEY_PATH } : {}),
            ...(e.BROKER_SSL_KEY_PASSWORD ? { keyPassword: e.BROKER_SSL_KEY_PASSWORD } : {}),
          }
        : undefined,
    schemaRegistryUrl: e.SCHEMA_REGISTRY_URL,
    memoryAutoCommit: e.BROKER_MEMORY_AUTO_COMMIT,
    consumerGroupId: e.CONSUMER_GROUP_ID,
    consumerFromBeginning: e.CONSUMER_FROM_BEGINNING,
    logLevel: e.LOG_LEVEL,
    webPort: e.WEB_PORT,
    telemetryGroupId: e.TELEMETRY_GROUP_ID,
    serviceName: e.SERVICE_NAME,
    customerViewPort: e.CUSTOMER_VIEW_PORT,
    customerViewGroupId: e.CUSTOMER_VIEW_GROUP_ID,
    otelEndpoint: e.OTEL_EXPORTER_OTLP_ENDPOINT,
    otelServiceName: e.OTEL_SERVICE_NAME,
    metricsPort: e.METRICS_PORT,
    httpBasicAuth: e.HTTP_BASIC_AUTH,
  };
}
