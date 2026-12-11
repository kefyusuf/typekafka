import { createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import type { RequestHandler } from 'express';

const REALM = 'typekafka';

/**
 * Per-process random HMAC key. Candidate and expected credentials are both
 * reduced to fixed-length HMAC digests before comparison, so
 * `timingSafeEqual` always compares equal-length buffers: neither the
 * username nor the password length leaks through the comparison timing
 * (the previous length pre-check short-circuited and acted as a length
 * oracle). Digests are never persisted or logged.
 */
const HMAC_KEY = randomBytes(32);

function digest(value: Buffer): Buffer {
  return createHmac('sha256', HMAC_KEY).update(value).digest();
}

export interface BasicCredentials {
  user: string;
  pass: string;
}

/**
 * Parse a configured `user:password` credential string. Fails fast (throws)
 * on malformed input — a missing `:` or empty user/password half would
 * otherwise silently configure an empty-password login (the historical
 * `HTTP_BASIC_AUTH=admin` bug, where `Basic YWRtaW4=` authenticated).
 */
export function parseBasicCredentials(credentials: string): BasicCredentials {
  const sep = credentials.indexOf(':');
  if (sep === -1) {
    throw new Error(
      'Malformed HTTP basic-auth credentials: expected "user:password" (missing ":").',
    );
  }
  const user = credentials.slice(0, sep);
  const pass = credentials.slice(sep + 1);
  if (!user || !pass) {
    throw new Error(
      'Malformed HTTP basic-auth credentials: username and password must both be non-empty.',
    );
  }
  return { user, pass };
}

/**
 * Validates a raw `Authorization` header against `user:password` credentials
 * using constant-time comparison. Returns `true` only when both the username
 * and password match. The scheme is matched case-insensitively (RFC 7617
 * §2: the "Basic" scheme token is case-insensitive) and a candidate without
 * a `:` separator is rejected outright. Never logs the password.
 */
export function validateBasicCredentials(
  authHeader: string | undefined,
  credentials: string,
): boolean {
  if (!authHeader) return false;
  const space = authHeader.indexOf(' ');
  if (space === -1) return false;
  if (authHeader.slice(0, space).toLowerCase() !== 'basic') return false;

  let expected: BasicCredentials;
  try {
    expected = parseBasicCredentials(credentials);
  } catch {
    return false;
  }

  const decoded = Buffer.from(authHeader.slice(space + 1).trim(), 'base64');
  const sep = decoded.indexOf(0x3a); // ':'
  if (sep === -1) return false;
  const candidateUser = decoded.subarray(0, sep);
  const candidatePass = decoded.subarray(sep + 1);

  // Both comparisons always run (no short-circuit between them), and both
  // operate on fixed-length digests so length/timing reveal nothing.
  const userOk = timingSafeEqual(
    digest(candidateUser),
    digest(Buffer.from(expected.user, 'utf8')),
  );
  const passOk = timingSafeEqual(
    digest(candidatePass),
    digest(Buffer.from(expected.pass, 'utf8')),
  );
  return userOk && passOk;
}

/**
 * Express basic-auth middleware. When `credentials` is undefined or empty the
 * middleware is a no-op passthrough (demos run unchanged) — with a startup
 * warning when that happens under `NODE_ENV=production`. Otherwise every
 * request must carry a valid `Authorization: Basic` header or it receives a
 * `401` with an RFC 7617 `WWW-Authenticate` challenge (`charset="UTF-8"`
 * advertises UTF-8 decoding of credentials). Health probes should be mounted
 * before this middleware is applied.
 *
 * Malformed credentials throw at construction time (fail fast at startup,
 * not per-request).
 */
export function createBasicAuthMiddleware(credentials?: string): RequestHandler {
  if (!credentials) {
    if (process.env['NODE_ENV'] === 'production') {
      console.warn(
        '[typekafka] WARNING: HTTP basic auth is disabled while NODE_ENV=production. ' +
          'All HTTP routes (including /metrics and order placement) are unauthenticated.',
      );
    }
    return (_req, _res, next) => next();
  }

  // Fail fast on malformed configuration rather than per-request.
  parseBasicCredentials(credentials);

  return (req, res, next) => {
    if (validateBasicCredentials(req.headers['authorization'], credentials)) {
      next();
      return;
    }
    res.setHeader(
      'WWW-Authenticate',
      `Basic realm="${REALM}", charset="UTF-8"`,
    );
    res.statusCode = 401;
    res.end('Unauthorized');
  };
}
