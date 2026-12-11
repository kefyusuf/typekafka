import { describe, expect, it } from 'vitest';
import { initTracing, normalizeOtlpTracesUrl } from '../src/tracing.js';

describe('normalizeOtlpTracesUrl', () => {
  it('appends /v1/traces to bare collector origins', () => {
    expect(normalizeOtlpTracesUrl('http://otel-collector:4318')).toBe(
      'http://otel-collector:4318/v1/traces',
    );
    expect(normalizeOtlpTracesUrl('http://otel-collector:4318/')).toBe(
      'http://otel-collector:4318/v1/traces',
    );
  });

  it('leaves fully-qualified traces URLs untouched', () => {
    expect(normalizeOtlpTracesUrl('http://otel-collector:4318/v1/traces')).toBe(
      'http://otel-collector:4318/v1/traces',
    );
    expect(normalizeOtlpTracesUrl('https://example.com/custom/v1/traces/')).toBe(
      'https://example.com/custom/v1/traces',
    );
  });
});

describe('initTracing', () => {
  it('returns a noop tracing when the endpoint is empty or whitespace', async () => {
    for (const endpoint of ['', '   ']) {
      const tracing = initTracing({ endpoint });
      await expect(tracing.shutdown()).resolves.toBeUndefined();
    }
  });
});
