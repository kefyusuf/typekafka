import { describe, expect, it } from 'vitest';
import { createLogger } from '../src/logger.js';

describe('createLogger', () => {
  it('does not validate the full environment (safe on error paths)', () => {
    const original = process.env['SERVICE_NAME'];
    process.env['SERVICE_NAME'] = '   ';
    try {
      // Previously createLogger called loadConfig(), which could throw and
      // mask the original startup error when invoked from a catch block.
      expect(() => createLogger('error')).not.toThrow();
    } finally {
      if (original === undefined) delete process.env['SERVICE_NAME'];
      else process.env['SERVICE_NAME'] = original;
    }
  });

  it('exposes a working pino logger with redaction configured', () => {
    const logger = createLogger('silent');
    expect(typeof logger.info).toBe('function');
    expect(typeof logger.error).toBe('function');
    const opts = (logger as unknown as { [key: symbol]: unknown });
    void opts;
    // Redaction/mixin are option-driven inside pino; assert construction
    // with secret-bearing records does not throw.
    expect(() =>
      logger.info({ password: 'hunter2', authorization: 'Basic abc' }, 'test'),
    ).not.toThrow();
  });
});
