import type { AppLogger } from './logger.js';

export interface Shutdownable {
  /** Name used in logs. */
  readonly name: string;
  shutdown(): Promise<void> | void;
}

export interface ShutdownOptions {
  timeoutMs?: number;
  logger: AppLogger;
  /** Process exit injection (tests). Defaults to `process.exit`. */
  exit?: (code: number) => void;
}

/**
 * Run all resource cleanups in REVERSE registration order (LIFO), isolating
 * failures: every resource gets its own try/catch so one throwing cleanup
 * never prevents the remaining resources from shutting down. Logs are
 * flushed before exit. Returns (and exits with) 1 if any cleanup failed or
 * the overall timeout fired, else 0.
 *
 * Registration contract (apps follow this): register in REVERSE of the
 * desired shutdown sequence so LIFO execution yields:
 *   HTTP stop → consumers/relay drain → broker disconnect → DB close →
 *   metrics server → tracing shutdown LAST (final spans still flushed).
 */
export async function runGracefulShutdown(
  resources: Shutdownable[],
  options: ShutdownOptions,
): Promise<number> {
  const { timeoutMs = 10_000, logger } = options;
  const exit = options.exit ?? ((code: number) => process.exit(code));

  logger.info('graceful shutdown requested');

  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<'timeout'>((resolve) => {
    timer = setTimeout(() => resolve('timeout'), timeoutMs);
    timer.unref?.();
  });

  const work = (async (): Promise<number> => {
    const failures: string[] = [];
    for (const resource of [...resources].reverse()) {
      logger.info({ resource: resource.name }, 'shutting down resource');
      try {
        await resource.shutdown();
      } catch (error) {
        failures.push(resource.name);
        logger.error(
          { err: error, resource: resource.name },
          'resource shutdown failed; continuing with remaining resources',
        );
      }
    }
    if (timer) clearTimeout(timer);
    if (failures.length > 0) {
      logger.error({ failures }, 'graceful shutdown completed with failures');
      exit(1);
      return 1;
    }
    logger.info('graceful shutdown complete');
    exit(0);
    return 0;
  })();

  const winner = await Promise.race([
    work.then((code) => ({ type: 'done' as const, code })),
    timeout.then(() => ({ type: 'timeout' as const, code: 1 })),
  ]);
  if (winner.type === 'timeout') {
    logger.error('graceful shutdown timed out, forcing exit');
    exit(1);
  }
  return winner.code;
}

/**
 * Registers SIGINT/SIGTERM handlers that drain all registered resources (see
 * {@link runGracefulShutdown}) then exits. Also converts
 * `unhandledRejection`/`uncaughtException` into a controlled shutdown
 * (log + drain + exit 1) instead of an abrupt crash mid-write. A second
 * signal during shutdown forces immediate exit 1.
 */
export function registerGracefulShutdown(
  resources: Shutdownable[],
  options: ShutdownOptions,
): void {
  const { logger } = options;
  let shuttingDown = false;

  const shutdown = async (signal: string): Promise<void> => {
    if (shuttingDown) {
      logger.error({ signal }, 'second shutdown signal received; forcing exit');
      (options.exit ?? ((code: number) => process.exit(code)))(1);
      return;
    }
    shuttingDown = true;
    await runGracefulShutdown(resources, options);
    // Best-effort log flush before the process goes away (pino sync
    // destinations are already flushed; async ones benefit).
    try {
      logger.flush?.();
    } catch {
      /* flush is best-effort */
    }
  };

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  process.on('unhandledRejection', (reason) => {
    logger.error({ err: reason }, 'unhandled promise rejection; initiating shutdown');
    void shutdown('unhandledRejection');
  });
  process.on('uncaughtException', (error) => {
    logger.error({ err: error }, 'uncaught exception; initiating shutdown');
    void shutdown('uncaughtException');
  });
}
