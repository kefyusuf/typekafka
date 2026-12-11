export * from './types.js';
export * from './json.js';
// NOTE: AvroCodec/createAvroCodec live behind the `@typekafka/broker/avro`
// subpath so the Schema Registry client (axios, Azure/GCP identity chains,
// …) is never dragged into JSON-only consumers via the root barrel. The
// Confluent adapter itself is behind `@typekafka/broker/confluent` sibling
// subpath conventions; InMemory testing utilities are `@typekafka/broker/testing`.
