import { describe, expect, it, vi } from 'vitest';
import { createLogger } from '../src/logger.js';
import { runGracefulShutdown, type Shutdownable } from '../src/shutdown.js';

const logger = createLogger('silent');

function resource(name: string, order: string[], fail = false): Shutdownable {
  return {
    name,
    shutdown: async () => {
      order.push(name);
      if (fail) throw new Error(`${name} cleanup failed`);
    },
  };
}

describe('runGracefulShutdown', () => {
  it('runs cleanups in LIFO (reverse registration) order and exits 0', async () => {
    const order: string[] = [];
    const exit = vi.fn();
    const code = await runGracefulShutdown(
      [resource('tracing', order), resource('broker', order), resource('http', order)],
      { logger, exit },
    );
    // Registered [tracing, broker, http] -> executed http, broker, tracing.
    expect(order).toEqual(['http', 'broker', 'tracing']);
    expect(code).toBe(0);
    expect(exit).toHaveBeenCalledWith(0);
  });

  it('isolates failures: remaining resources still run and exit is 1', async () => {
    const order: string[] = [];
    const exit = vi.fn();
    const code = await runGracefulShutdown(
      [
        resource('tracing', order),
        resource('broker', order, true),
        resource('http', order),
      ],
      { logger, exit },
    );
    expect(order).toEqual(['http', 'broker', 'tracing']);
    expect(code).toBe(1);
    expect(exit).toHaveBeenCalledWith(1);
  });

  it('times out and exits 1 when a cleanup hangs', async () => {
    const exit = vi.fn();
    const hanging: Shutdownable = {
      name: 'hanging',
      shutdown: () => new Promise<void>(() => {}),
    };
    const code = await runGracefulShutdown([hanging], {
      logger,
      exit,
      timeoutMs: 30,
    });
    expect(code).toBe(1);
    expect(exit).toHaveBeenCalledWith(1);
  });

  it('handles no resources', async () => {
    const exit = vi.fn();
    const code = await runGracefulShutdown([], { logger, exit });
    expect(code).toBe(0);
    expect(exit).toHaveBeenCalledWith(0);
  });
});
