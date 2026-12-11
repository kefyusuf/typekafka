import type { ServerResponse } from 'node:http';
import type { ErrorRequestHandler, RequestHandler } from 'express';

const SECURITY_HEADERS: ReadonlyArray<readonly [string, string]> = [
  ['X-Content-Type-Options', 'nosniff'],
  ['X-Frame-Options', 'DENY'],
  ['Referrer-Policy', 'no-referrer'],
  // OWASP baseline. `style-src 'unsafe-inline'` is retained only while the
  // demo UI ships an inline <style> block; it is removed when the UI moves
  // to external CSS (tracked with the UI hardening work).
  [
    'Content-Security-Policy',
    "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'; base-uri 'self'; object-src 'none'; form-action 'self'",
  ],
  ['Permissions-Policy', 'camera=(), microphone=(), geolocation=(), payment=()'],
  ['Cross-Origin-Opener-Policy', 'same-origin'],
  ['Cross-Origin-Resource-Policy', 'same-origin'],
];

/**
 * Minimal dependency-free hardening for the demo HTTP surfaces (a small
 * helmet substitute). Rate limiting is intentionally out of scope: the
 * threat model is local development behind localhost binding, not internet
 * exposure. Pair with `app.disable('x-powered-by')` on every Express app.
 */
export function applySecurityHeaders(res: ServerResponse): void {
  for (const [name, value] of SECURITY_HEADERS) {
    if (!res.hasHeader(name)) res.setHeader(name, value);
  }
}

export function securityHeadersMiddleware(): RequestHandler {
  return (_req, res, next) => {
    applySecurityHeaders(res);
    next();
  };
}

export interface HttpErrorLogger {
  error: (obj: unknown, msg?: string) => void;
}

interface HttpErrorLike {
  status?: unknown;
  statusCode?: unknown;
  type?: unknown;
}

/**
 * Last-resort 4-argument JSON error handler: malformed JSON bodies return
 * `400`, oversized bodies `413`, everything else a generic `500` — always
 * structured JSON, never Express's default HTML error page and never a
 * stack trace. Register LAST, after all routes.
 */
export function createJsonErrorHandler(logger?: HttpErrorLogger): ErrorRequestHandler {
  return (err, _req, res, _next) => {
    const candidate = err as unknown as HttpErrorLike | null;
    const type = typeof candidate?.type === 'string' ? candidate.type : undefined;
    const status =
      typeof candidate?.status === 'number'
        ? candidate.status
        : typeof candidate?.statusCode === 'number'
          ? candidate.statusCode
          : undefined;

    if (type === 'entity.too.large' || status === 413) {
      res.status(413).json({ error: 'Request body too large' });
      return;
    }
    if (err instanceof SyntaxError || status === 400) {
      res.status(400).json({ error: 'Malformed JSON body' });
      return;
    }

    logger?.error({ err: err as unknown }, 'unhandled HTTP error');
    if (!res.headersSent) {
      res.status(500).json({ error: 'Internal server error' });
    }
  };
}
