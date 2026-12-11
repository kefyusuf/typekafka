import { setTimeout as sleep } from 'node:timers/promises';

export interface RetryOptions {
  attempts: number;
  baseDelayMs?: number;
  maxDelayMs?: number;
  factor?: number;
  jitter?: boolean;
  /**
   * Predicate for whether a failure is worth retrying in-process.
   * Return `false` for permanent errors (validation, authorization) so they
   * fail fast into the retry-topic/DLQ path instead of burning attempts.
   * Defaults to retrying everything.
   */
  shouldRetry?: (error: unknown) => boolean;
  /**
   * Aborts the backoff wait (and any further attempts) when fired. The
   * in-flight task itself is not interrupted — only the waits between
   * attempts are cancellable.
   */
  signal?: AbortSignal;
}

export interface RetryState {
  attempt: number;
  delayMs: number;
}

export const DEFAULT_RETRY: Required<Omit<RetryOptions, 'attempts' | 'shouldRetry' | 'signal'>> = {
  baseDelayMs: 100,
  maxDelayMs: 10_000,
  factor: 2,
  jitter: true,
};

/**
 * Run `task` with exponential backoff + full jitter.
 * Re-throws the last error when all attempts are exhausted, when
 * `shouldRetry` rejects the error, or when `signal` aborts.
 */
export async function withRetry<T>(
  task: () => Promise<T>,
  options: RetryOptions,
  onAttempt?: (state: RetryState, error: unknown) => void,
): Promise<T> {
  const opts = { ...DEFAULT_RETRY, ...options };
  const attempts = Math.max(1, opts.attempts);

  let lastError: unknown;
  for (let attempt = 1; attempt <= attempts; attempt++) {
    opts.signal?.throwIfAborted();
    try {
      return await task();
    } catch (error) {
      lastError = error;
      if (attempt === attempts) break;
      if (opts.shouldRetry && !opts.shouldRetry(error)) break;
      opts.signal?.throwIfAborted();

      const base = opts.baseDelayMs * Math.pow(opts.factor, attempt - 1);
      const capped = Math.min(base, opts.maxDelayMs);
      const delay = opts.jitter ? capped * Math.random() : capped;

      onAttempt?.({ attempt, delayMs: Math.round(delay) }, error);
      await sleep(delay, undefined, opts.signal ? { signal: opts.signal } : undefined);
    }
  }

  throw lastError;
}
