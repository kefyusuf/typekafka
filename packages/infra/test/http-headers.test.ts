import { describe, expect, it } from 'vitest';
import type { Request, Response } from 'express';
import {
  createJsonErrorHandler,
  securityHeadersMiddleware,
} from '../src/http-headers.js';
import { createMetrics, startMetricsServer } from '../src/metrics.js';

function fakeRes() {
  const headers = new Map<string, string>();
  return {
    headers,
    setHeader(name: string, value: string) {
      headers.set(name.toLowerCase(), value);
    },
    hasHeader(name: string) {
      return headers.has(name.toLowerCase());
    },
  };
}

describe('securityHeadersMiddleware', () => {
  it('sets nosniff, frame-options and referrer-policy, then calls next', () => {
    const res = fakeRes();
    let nextCalled = 0;

    securityHeadersMiddleware()(
      {} as Request,
      res as unknown as Response,
      () => {
        nextCalled += 1;
      },
    );

    expect(res.headers.get('x-content-type-options')).toBe('nosniff');
    expect(res.headers.get('x-frame-options')).toBe('DENY');
    expect(res.headers.get('referrer-policy')).toBe('no-referrer');
    expect(nextCalled).toBe(1);
  });

  it('sets CSP, Permissions-Policy, COOP and CORP hardening headers', () => {
    const res = fakeRes();
    securityHeadersMiddleware()({} as Request, res as unknown as Response, () => {});

    const csp = res.headers.get('content-security-policy') ?? '';
    expect(csp).toContain("default-src 'self'");
    expect(csp).toContain("frame-ancestors 'none'");
    expect(res.headers.get('permissions-policy')).toContain('camera=()');
    expect(res.headers.get('cross-origin-opener-policy')).toBe('same-origin');
    expect(res.headers.get('cross-origin-resource-policy')).toBe('same-origin');
  });

  it('does not overwrite headers already set by an earlier handler', () => {
    const res = fakeRes();
    res.setHeader('X-Frame-Options', 'SAMEORIGIN');

    securityHeadersMiddleware()({} as Request, res as unknown as Response, () => {});

    expect(res.headers.get('x-frame-options')).toBe('SAMEORIGIN');
    expect(res.headers.get('x-content-type-options')).toBe('nosniff');
  });
});

describe('startMetricsServer security headers', () => {
  it('serves /metrics with the security headers applied', async () => {
    const metrics = createMetrics();
    const server = await startMetricsServer(0, metrics.registry);
    try {
      const res = await fetch(`http://127.0.0.1:${server.port}/metrics`);
      expect(res.status).toBe(200);
      expect(res.headers.get('x-content-type-options')).toBe('nosniff');
      expect(res.headers.get('x-frame-options')).toBe('DENY');
      expect(res.headers.get('referrer-policy')).toBe('no-referrer');
    } finally {
      await server.close();
    }
  });

  it('applies the security headers to error responses too', async () => {
    const metrics = createMetrics();
    const server = await startMetricsServer(0, metrics.registry);
    try {
      const res = await fetch(`http://127.0.0.1:${server.port}/nope`);
      expect(res.status).toBe(404);
      expect(res.headers.get('x-content-type-options')).toBe('nosniff');
    } finally {
      await server.close();
    }
  });
});

describe('createJsonErrorHandler', () => {
  function fakeJsonRes() {
    return {
      statusCode: 0,
      body: undefined as unknown,
      headersSent: false,
      status(code: number) {
        this.statusCode = code;
        return this;
      },
      json(payload: unknown) {
        this.body = payload;
        return this;
      },
    };
  }

  const next = () => {};

  it('maps malformed JSON (SyntaxError) to a JSON 400 without stack text', () => {
    const res = fakeJsonRes();
    createJsonErrorHandler()(new SyntaxError('Unexpected token'), {} as Request, res as unknown as Response, next);
    expect(res.statusCode).toBe(400);
    expect(res.body).toEqual({ error: 'Malformed JSON body' });
  });

  it('maps oversized bodies to 413', () => {
    const res = fakeJsonRes();
    const err = Object.assign(new Error('too large'), { type: 'entity.too.large', status: 413 });
    createJsonErrorHandler()(err, {} as Request, res as unknown as Response, next);
    expect(res.statusCode).toBe(413);
    expect(res.body).toEqual({ error: 'Request body too large' });
  });

  it('maps unknown errors to a generic 500 with no internals leaked', () => {
    const res = fakeJsonRes();
    createJsonErrorHandler()(new Error('secret internal detail'), {} as Request, res as unknown as Response, next);
    expect(res.statusCode).toBe(500);
    expect(res.body).toEqual({ error: 'Internal server error' });
    expect(JSON.stringify(res.body)).not.toContain('secret internal detail');
  });
});