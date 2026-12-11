/**
 * Strict CLI integer parsing for the producer.
 *
 * The previous `Math.max(1, parseInt(value, 10))` silently turned
 * `--count=abc` into 1 produced event (NaN → max(1, NaN) is NaN... and the
 * loop condition `i <= NaN` was false, producing 0 events with a success
 * log). Invalid input must fail fast instead.
 */
export function parseProducerCount(raw: string | undefined): number {
  const value = raw ?? '10';
  if (!/^\d+$/.test(value.trim())) {
    throw new Error(`Invalid --count "${value}": expected a non-negative integer`);
  }
  return Number(value);
}

export function parseProducerDelayMs(raw: string | undefined): number {
  const value = raw ?? '500';
  if (!/^\d+$/.test(value.trim())) {
    throw new Error(`Invalid --delay "${value}": expected a non-negative integer (ms)`);
  }
  return Number(value);
}
