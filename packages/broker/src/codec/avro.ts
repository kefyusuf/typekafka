import { Agent as HttpsAgent } from 'node:https';
import {
  AvroDeserializer,
  AvroSerializer,
  Compatibility,
  SchemaRegistryClient,
  SerdeType,
  type Client,
} from '@confluentinc/schemaregistry';
import { BrokerError, MessageParseError } from '../errors.js';
import { JsonCodec } from './json.js';
import type { MessageCodec } from './types.js';

/** Confluent subject convention for value payloads. */
const avroSubject = (topic: string): string => `${topic}-value`;

export interface AvroCodecOptions {
  /** Schema Registry client (real `SchemaRegistryClient` or `MockClient` in tests). */
  client: Client;
  /** Per-topic curated Avro schemas (see `topicToAvroSchema` in @typekafka/domain). */
  schemas: Record<string, Record<string, unknown>>;
  /**
   * Pin `BACKWARD` compatibility on each subject *before* registering the
   * curated schema. Defaults to `true`. Set to `false` when the application
   * identity has no permission to mutate compatibility (least-privilege
   * Registry RBAC) and compatibility is provisioned out-of-band instead.
   */
  manageCompatibility?: boolean;
}

/**
 * Avro + Schema Registry codec behind the `MessageCodec` seam.
 *
 * Topics listed in `schemas` use the Confluent wire format (magic byte + schema id
 * + Avro payload) and are registered under the `{topic}-value` subject with
 * `BACKWARD` compatibility on first use. Every other topic keeps the exact
 * `JsonCodec` behavior (DLQ / retry / telemetry payloads are plain JSON).
 *
 * Wire-safety properties:
 * - Tombstones (`null`) pass through in both directions — they are the
 *   standard Kafka delete marker for compacted topics and need no schema.
 * - The writer schema is pinned to the exact schema id returned by
 *   registration (`useSchemaId`), never re-resolved as "latest" at produce
 *   time, so rolling deploys cannot silently switch wire schemas.
 * - The reader schema *is* the latest registered schema
 *   (`useLatestVersion` on the deserializer), which is what makes Avro
 *   default-value resolution work under `BACKWARD` compatibility: records
 *   written by older producers gain fields added by newer schemas.
 * - A failed `init()` (transient Registry outage) does not brick the codec:
 *   the cached promise is discarded so the next call retries registration.
 */
export class AvroCodec implements MessageCodec {
  readonly kind = 'avro' as const;

  private readonly json = new JsonCodec();
  private readonly deserializer: AvroDeserializer;
  private readonly serializers = new Map<string, AvroSerializer>();
  private readonly schemaIds = new Map<string, number>();
  private initPromise?: Promise<void>;

  constructor(private readonly options: AvroCodecOptions) {
    // Reader = latest schema: enables writer→reader default resolution.
    this.deserializer = new AvroDeserializer(this.options.client, SerdeType.VALUE, {
      useLatestVersion: true,
    });
  }

  /**
   * Register every curated schema and pin `BACKWARD` compatibility. Timing-safe
   * to call concurrently; a failed attempt is NOT cached, so a transient
   * Schema Registry outage recovers on the next call instead of bricking the
   * codec for the process lifetime.
   */
  init(): Promise<void> {
    this.initPromise ??= this.registerAll().catch((error: unknown) => {
      this.initPromise = undefined;
      throw error;
    });
    return this.initPromise;
  }

  private async registerAll(): Promise<void> {
    const manageCompatibility = this.options.manageCompatibility ?? true;
    for (const [topic, schema] of Object.entries(this.options.schemas)) {
      const subject = avroSubject(topic);
      try {
        if (manageCompatibility) {
          // Pin BEFORE registering: schemas registered afterwards are then
          // checked against BACKWARD from their very first version.
          await this.options.client.updateCompatibility(subject, Compatibility.BACKWARD);
        }
        const schemaId = await this.options.client.register(subject, {
          schema: JSON.stringify(schema),
          schemaType: 'AVRO',
        }, true);
        this.schemaIds.set(topic, schemaId);
      } catch (error) {
        throw new BrokerError(
          `schema registry registration failed for subject "${subject}"`,
          error,
        );
      }
    }
  }

  /** Per-topic serializer pinned to the registered schema id (never "latest"). */
  private serializerFor(topic: string): AvroSerializer {
    let serializer = this.serializers.get(topic);
    if (!serializer) {
      const schemaId = this.schemaIds.get(topic);
      if (schemaId === undefined) {
        throw new BrokerError(
          `avro serializer for "${topic}" requested before schema registration completed`,
        );
      }
      serializer = new AvroSerializer(this.options.client, SerdeType.VALUE, {
        autoRegisterSchemas: false,
        useSchemaId: schemaId,
      });
      this.serializers.set(topic, serializer);
    }
    return serializer;
  }

  async serialize(topic: string, value: unknown): Promise<Buffer | string | null> {
    // Tombstone: standard Kafka delete marker, no schema involvement.
    if (value === null) return null;
    if (topic in this.options.schemas) {
      await this.init();
      try {
        return await this.serializerFor(topic).serialize(topic, value);
      } catch (error) {
        throw new MessageParseError(
          `avro serialization failed for "${topic}"`,
          topic,
          value,
          error,
        );
      }
    }
    return this.json.serialize(topic, value);
  }

  async deserialize(
    topic: string,
    raw: Buffer | string | null | undefined,
  ): Promise<unknown> {
    // Tombstone: delivered as a null value for compacted-topic consumers.
    if (raw === null || raw === undefined) return null;
    if (topic in this.options.schemas) {
      if (!Buffer.isBuffer(raw)) {
        throw new MessageParseError(
          `avro deserialization failed for "${topic}": expected a Buffer (Confluent wire format)`,
          topic,
          raw,
        );
      }
      try {
        return await this.deserializer.deserialize(topic, raw);
      } catch (error) {
        throw new MessageParseError(
          `avro deserialization failed for "${topic}"`,
          topic,
          raw,
          error,
        );
      }
    }
    return this.json.deserialize(topic, raw);
  }
}

export interface CreateAvroCodecOptions {
  baseURLs: string[];
  schemas: Record<string, Record<string, unknown>>;
  /** Basic auth for Schema Registry (user/password pair). */
  auth?: { username: string; password: string };
  /** TLS material for `https://` registries (client certs / custom CA). */
  tls?: { ca?: string | Buffer; cert?: string | Buffer; key?: string | Buffer };
  /** Per-request timeout in milliseconds (axios `timeout`). */
  timeoutMs?: number;
  /** See {@link AvroCodecOptions.manageCompatibility}. */
  manageCompatibility?: boolean;
}

/** Build an AvroCodec from registry URLs (owns the SR client construction). */
export function createAvroCodec(options: CreateAvroCodecOptions): AvroCodec {
  const httpsAgent = options.tls
    ? new HttpsAgent({
        ca: options.tls.ca,
        cert: options.tls.cert,
        key: options.tls.key,
      })
    : undefined;
  return new AvroCodec({
    client: new SchemaRegistryClient({
      baseURLs: options.baseURLs,
      ...(options.auth
        ? {
            basicAuthCredentials: {
              credentialsSource: 'USER_INFO' as const,
              userInfo: `${options.auth.username}:${options.auth.password}`,
            },
          }
        : {}),
      ...(options.timeoutMs !== undefined || httpsAgent
        ? {
            createAxiosDefaults: {
              ...(options.timeoutMs !== undefined ? { timeout: options.timeoutMs } : {}),
              ...(httpsAgent ? { httpsAgent } : {}),
            },
          }
        : {}),
    }),
    schemas: options.schemas,
    manageCompatibility: options.manageCompatibility,
  });
}
