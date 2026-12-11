import { MessageParseError } from '../errors.js';
import type { MessageCodec } from './types.js';

/**
 * Default JSON codec — reproduces the adapters' original behavior exactly.
 *
 * When the payload is not valid JSON, `deserialize` falls back to the raw text
 * so the app-layer Zod validation still runs and can route the message to the
 * DLQ instead of reprocessing it forever.
 *
 * `serialize` is strict about producer input: only an explicit `null` becomes
 * a Kafka tombstone. `undefined` (almost certainly a bug where a value was
 * forgotten) and values `JSON.stringify` cannot encode (circular refs,
 * BigInt) fail loudly with a `MessageParseError` instead of silently
 * emitting a tombstone or crashing with a bare `TypeError`.
 */
export class JsonCodec implements MessageCodec {
  readonly kind = 'json' as const;

  serialize(topic: string, value: unknown): Promise<Buffer | string | null> {
    // A null value is a Kafka tombstone (compacted-topic delete); pass it
    // through instead of the string 'null'.
    if (value === null) return Promise.resolve(null);
    if (value === undefined) {
      return Promise.reject(
        new MessageParseError(
          `json serialization failed for "${topic}": value is undefined (only explicit null produces a tombstone)`,
          topic,
          value,
        ),
      );
    }
    let text: string | undefined;
    try {
      text = JSON.stringify(value);
    } catch (error) {
      return Promise.reject(
        new MessageParseError(
          `json serialization failed for "${topic}": value is not JSON-serializable`,
          topic,
          value,
          error,
        ),
      );
    }
    if (text === undefined) {
      return Promise.reject(
        new MessageParseError(
          `json serialization failed for "${topic}": value is not JSON-serializable`,
          topic,
          value,
        ),
      );
    }
    return Promise.resolve(text);
  }

  deserialize(
    _topic: string,
    raw: Buffer | string | null | undefined,
  ): Promise<unknown> {
    if (raw === null || raw === undefined) return Promise.resolve(null);
    const text = Buffer.isBuffer(raw) ? raw.toString('utf8') : String(raw);
    try {
      return Promise.resolve(JSON.parse(text) as unknown);
    } catch {
      return Promise.resolve(text);
    }
  }
}
