import { describe, expect, it } from 'vitest';
import { loadConfig } from '../src/config.js';

describe('loadConfig fail-fast validation', () => {
  it('rejects partial SASL config instead of silently downgrading to plaintext', () => {
    expect(() => loadConfig({ BROKER_SASL_USERNAME: 'app' })).toThrow(/SASL_PASSWORD is missing/);
    expect(() => loadConfig({ BROKER_SASL_PASSWORD: 'secret' })).toThrow(/SASL_USERNAME is missing/);
    expect(() => loadConfig({ BROKER_SASL_MECHANISM: 'SCRAM-SHA-256' })).toThrow(/MECHANISM/);
  });

  it('accepts complete SASL config and defaults the mechanism to PLAIN', () => {
    const cfg = loadConfig({ BROKER_SASL_USERNAME: 'app', BROKER_SASL_PASSWORD: 'secret' });
    expect(cfg.sasl).toEqual({ username: 'app', password: 'secret', mechanism: 'PLAIN' });

    const scram = loadConfig({
      BROKER_SASL_USERNAME: 'app',
      BROKER_SASL_PASSWORD: 'secret',
      BROKER_SASL_MECHANISM: 'SCRAM-SHA-512',
    });
    expect(scram.sasl?.mechanism).toBe('SCRAM-SHA-512');
  });

  it('rejects empty broker list', () => {
    expect(() => loadConfig({ BROKER_BROKERS: '' })).toThrow(/BROKER_BROKERS/);
    expect(() => loadConfig({ BROKER_BROKERS: ' , ' })).toThrow(/BROKER_BROKERS/);
  });

  it('rejects out-of-range ports', () => {
    expect(() => loadConfig({ WEB_PORT: '99999' })).toThrow(/WEB_PORT/);
    expect(() => loadConfig({ WEB_PORT: '0' })).toThrow(/WEB_PORT/);
    expect(() => loadConfig({ CUSTOMER_VIEW_PORT: '-1' })).toThrow(/CUSTOMER_VIEW_PORT/);
    expect(() => loadConfig({ METRICS_PORT: '70000' })).toThrow(/METRICS_PORT/);
    expect(loadConfig({ WEB_PORT: '8080' }).webPort).toBe(8080);
  });

  it('rejects malformed non-empty URLs but allows empty (feature off)', () => {
    expect(() => loadConfig({ SCHEMA_REGISTRY_URL: 'not a url' })).toThrow(/SCHEMA_REGISTRY_URL/);
    expect(() => loadConfig({ OTEL_EXPORTER_OTLP_ENDPOINT: '::::' })).toThrow(/OTEL_EXPORTER_OTLP_ENDPOINT/);
    expect(loadConfig({ SCHEMA_REGISTRY_URL: 'http://schema-registry:8081' }).schemaRegistryUrl).toBe(
      'http://schema-registry:8081',
    );
    expect(loadConfig({}).schemaRegistryUrl).toBe('');
  });

  it('rejects partial mTLS (cert without key, key password without key)', () => {
    expect(() => loadConfig({ BROKER_SSL_CERT_PATH: '/cert.pem' })).toThrow(/BROKER_SSL_KEY_PATH is missing/);
    expect(() => loadConfig({ BROKER_SSL_KEY_PATH: '/key.pem' })).toThrow(/BROKER_SSL_CERT_PATH is missing/);
    expect(() => loadConfig({ BROKER_SSL_KEY_PASSWORD: 'pw' })).toThrow(/BROKER_SSL_KEY_PASSWORD/);

    const cfg = loadConfig({
      BROKER_SSL_CA_PATH: '/ca.pem',
      BROKER_SSL_CERT_PATH: '/cert.pem',
      BROKER_SSL_KEY_PATH: '/key.pem',
      BROKER_SSL_KEY_PASSWORD: 'pw',
    });
    expect(cfg.ssl).toEqual({ ca: '/ca.pem', cert: '/cert.pem', key: '/key.pem', keyPassword: 'pw' });
  });

  it('rejects blank SERVICE_NAME', () => {
    expect(() => loadConfig({ SERVICE_NAME: '   ' })).toThrow(/SERVICE_NAME/);
  });
});
