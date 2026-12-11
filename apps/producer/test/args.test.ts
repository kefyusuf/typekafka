import { describe, expect, it } from 'vitest';
import { parseProducerCount, parseProducerDelayMs } from '../src/args.js';

describe('producer CLI args', () => {
  it('parses valid counts and delays', () => {
    expect(parseProducerCount('5')).toBe(5);
    expect(parseProducerCount('0')).toBe(0);
    expect(parseProducerCount(undefined)).toBe(10);
    expect(parseProducerDelayMs('250')).toBe(250);
    expect(parseProducerDelayMs(undefined)).toBe(500);
  });

  it('fails fast on malformed values instead of silently producing nothing', () => {
    expect(() => parseProducerCount('abc')).toThrow(/--count/);
    expect(() => parseProducerCount('-1')).toThrow(/--count/);
    expect(() => parseProducerCount('1.5')).toThrow(/--count/);
    expect(() => parseProducerCount('')).toThrow(/--count/);
    expect(() => parseProducerDelayMs('soon')).toThrow(/--delay/);
    expect(() => parseProducerDelayMs('-5')).toThrow(/--delay/);
  });
});
