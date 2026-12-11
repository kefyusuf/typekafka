import type { MessageCodec } from './codec/index.js';

export type BrokerDriver = 'in-memory' | 'confluent';

export type SaslMechanism = 'PLAIN' | 'SCRAM-SHA-256' | 'SCRAM-SHA-512';

export interface SaslOptions {
  username: string;
  password: string;
  /** Defaults to `PLAIN`. */
  mechanism?: SaslMechanism;
}

export interface SslOptions {
  /** CA certificate file path (PEM) — required for self-signed brokers. */
  ca?: string;
  /** Client certificate file path (PEM) for mutual TLS. */
  cert?: string;
  /** Client private key file path (PEM) for mutual TLS. */
  key?: string;
  /** Password for an encrypted client private key (`ssl.key.password`). */
  keyPassword?: string;
  /** Inline PEM contents, used in preference to the path fields above. */
  caPem?: string;
  certPem?: string;
  keyPem?: string;
}

export interface BrokerConnectionConfig {
  brokers: string[];
  clientId: string;
  sasl?: SaslOptions;
  /**
   * TLS for the confluent driver: `true` for TLS with driver defaults, or an
   * options object with PEM file paths / inline PEM material.
   */
  ssl?: boolean | SslOptions;
}

/**
 * Minimal logger contract for drivers. Structurally compatible with pino's
 * `Logger` so apps can forward their structured logger (rebalance events,
 * connection notices, ...) into the Kafka client.
 */
export interface BrokerLogger {
  info(msg: string): void;
  info(obj: unknown, msg?: string): void;
  warn(msg: string): void;
  warn(obj: unknown, msg?: string): void;
  error(msg: string): void;
  error(obj: unknown, msg?: string): void;
  debug(msg: string): void;
  debug(obj: unknown, msg?: string): void;
}

export interface BrokerConfig {
  driver: BrokerDriver;
  connection: BrokerConnectionConfig;
  /**
   * When `false`, a produce() call throws if the broker isn't connected yet
   * (fail-fast). When `true`, produce() enqueues and auto-connects.
   */
  autoConnect?: boolean;
  /** For the in-memory driver: commit offsets automatically after handler resolve. */
  memoryAutoCommit?: boolean;
  /** Forwarded to the underlying driver for structured logging. */
  logger?: BrokerLogger;
  /** Message (de)serialization strategy. Defaults to `JsonCodec`. */
  codec?: MessageCodec;
}
