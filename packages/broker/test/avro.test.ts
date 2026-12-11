import { describe, expect, it, vi } from 'vitest';
import { MockClient } from '@confluentinc/schemaregistry';
import { AvroSerializer, SerdeType } from '@confluentinc/schemaregistry';
import { BrokerError, MessageParseError } from '../src/errors.js';
import { AvroCodec, createAvroCodec } from '../src/codec/avro.js';

const orderSchema = {
  type: 'record',
  name: 'OrderCreated',
  fields: [
    { name: 'orderId', type: 'string' },
    { name: 'totalCents', type: 'long' },
  ],
};

const schemas = { 'orders.created': orderSchema };

const makeClient = () => new MockClient({ baseURLs: ['http://localhost:8081'] });

describe('AvroCodec', () => {
  it('registers every curated schema and pins BACKWARD compatibility', async () => {
    const client = makeClient();
    const codec = new AvroCodec({ client, schemas });
    await codec.init();
    const subject = 'orders.created-value';
    expect(await client.getLatestSchemaMetadata(subject)).toBeDefined();
    expect(await client.getCompatibility(subject)).toBe('BACKWARD');
  });

  it('round-trips an event through the Confluent wire format', async () => {
    const codec = new AvroCodec({ client: makeClient(), schemas });
    const wire = await codec.serialize('orders.created', {
      orderId: 'ord_1',
      totalCents: 2500,
    });
    expect(Buffer.isBuffer(wire)).toBe(true);
    expect((wire as Buffer)[0]).toBe(0x00); // magic byte
    const decoded = await codec.deserialize('orders.created', wire as Buffer);
    expect(decoded).toMatchObject({ orderId: 'ord_1', totalCents: 2500 });
  });

  it('fails serialization with a MessageParseError when the value does not match', async () => {
    const codec = new AvroCodec({ client: makeClient(), schemas });
    await expect(
      codec.serialize('orders.created', { nope: true }),
    ).rejects.toBeInstanceOf(MessageParseError);
  });

  it('rejects non-Buffer avro payloads with a MessageParseError', async () => {
    const codec = new AvroCodec({ client: makeClient(), schemas });
    await expect(
      codec.deserialize('orders.created', '{}'),
    ).rejects.toBeInstanceOf(MessageParseError);
  });

  it('falls back to JSON for topics without an Avro schema', async () => {
    const codec = new AvroCodec({ client: makeClient(), schemas });
    const wire = await codec.serialize('app.dlq', { orderId: 'ord_1' });
    expect(Buffer.isBuffer(wire)).toBe(false);
    expect(JSON.parse(wire as string)).toEqual({ orderId: 'ord_1' });
    expect(await codec.deserialize('app.dlq', wire as string)).toEqual({
      orderId: 'ord_1',
    });
  });

  it('surfaces registration failures as BrokerError', async () => {
    const client = makeClient();
    client.register = async () => {
      throw new Error('registry down');
    };
    const codec = new AvroCodec({ client, schemas });
    await expect(codec.init()).rejects.toBeInstanceOf(BrokerError);
  });

  it('passes tombstones (null) through serialize and deserialize untouched', async () => {
    const codec = new AvroCodec({ client: makeClient(), schemas });
    expect(await codec.serialize('orders.created', null)).toBeNull();
    expect(await codec.deserialize('orders.created', null)).toBeNull();
    expect(await codec.deserialize('orders.created', undefined)).toBeNull();
  });

  it('recovers from a transient registration failure on the next init()', async () => {
    const client = makeClient();
    const realRegister = client.register.bind(client);
    let attempts = 0;
    client.register = async (...args: Parameters<typeof client.register>) => {
      attempts++;
      if (attempts === 1) throw new Error('registry temporarily down');
      return realRegister(...args);
    };
    const codec = new AvroCodec({ client, schemas });
    await expect(codec.init()).rejects.toBeInstanceOf(BrokerError);
    // The rejected promise must not be cached: a retry re-registers and works.
    await codec.init();
    expect(attempts).toBe(2);
    const wire = await codec.serialize('orders.created', { orderId: 'ord_1', totalCents: 1 });
    expect(Buffer.isBuffer(wire)).toBe(true);
  });

  it('pins BACKWARD compatibility before registering the schema', async () => {
    const client = makeClient();
    const order: string[] = [];
    const realUpdate = client.updateCompatibility.bind(client);
    const realRegister = client.register.bind(client);
    client.updateCompatibility = async (...args: Parameters<typeof client.updateCompatibility>) => {
      order.push('updateCompatibility');
      return realUpdate(...args);
    };
    client.register = async (...args: Parameters<typeof client.register>) => {
      order.push('register');
      return realRegister(...args);
    };
    const codec = new AvroCodec({ client, schemas });
    await codec.init();
    expect(order).toEqual(['updateCompatibility', 'register']);
  });

  it('skips compatibility mutation when manageCompatibility is false', async () => {
    const client = makeClient();
    client.updateCompatibility = vi.fn(async () => {
      throw new Error('RBAC forbids compatibility mutation');
    }) as typeof client.updateCompatibility;
    const codec = new AvroCodec({ client, schemas, manageCompatibility: false });
    await codec.init();
    expect(client.updateCompatibility).not.toHaveBeenCalled();
    expect(await client.getLatestSchemaMetadata('orders.created-value')).toBeDefined();
  });

  it('pins each topic writer to its own registered schema id', async () => {
    const paymentSchema = {
      type: 'record',
      name: 'PaymentCompleted',
      fields: [
        { name: 'paymentId', type: 'string' },
        { name: 'amountCents', type: 'long' },
      ],
    };
    const client = makeClient();
    const codec = new AvroCodec({
      client,
      schemas: { 'orders.created': orderSchema, 'payments.completed': paymentSchema },
    });
    const orderWire = (await codec.serialize('orders.created', {
      orderId: 'ord_9',
      totalCents: 42,
    })) as Buffer;
    const paymentWire = (await codec.serialize('payments.completed', {
      paymentId: 'pay_9',
      amountCents: 42,
    })) as Buffer;
    // Wire format: magic byte + 4-byte big-endian schema id.
    const orderId = orderWire.readInt32BE(1);
    const paymentId = paymentWire.readInt32BE(1);
    expect(orderId).not.toBe(paymentId);
    expect(await codec.deserialize('orders.created', orderWire)).toMatchObject({
      orderId: 'ord_9',
    });
    expect(await codec.deserialize('payments.completed', paymentWire)).toMatchObject({
      paymentId: 'pay_9',
    });
  });

  it('resolves reader defaults when decoding records written by an older schema', async () => {
    const client = makeClient();
    const codec = new AvroCodec({ client, schemas });
    const wire = (await codec.serialize('orders.created', {
      orderId: 'ord_1',
      totalCents: 2500,
    })) as Buffer;
    // Rolling deploy: a newer writer schema adds `note` with a default.
    const evolved = {
      ...orderSchema,
      fields: [...orderSchema.fields, { name: 'note', type: 'string', default: 'n/a' }],
    };
    await client.register(
      'orders.created-value',
      { schema: JSON.stringify(evolved), schemaType: 'AVRO' },
      true,
    );
    const decoded = (await codec.deserialize('orders.created', wire)) as Record<string, unknown>;
    expect(decoded).toMatchObject({ orderId: 'ord_1', totalCents: 2500, note: 'n/a' });
  });

  it('round-trips int32 boundary quantity exactly; beyond int32 fails serialization', async () => {
    const codec = new AvroCodec({ client: makeClient(), schemas });
    const atMax = { orderId: 'ord_1', totalCents: 100, quantity: 2_147_483_647 };
    const schemaWithQty = {
      'orders.created': {
        type: 'record',
        name: 'OrderCreated',
        fields: [
          { name: 'orderId', type: 'string' },
          { name: 'totalCents', type: 'long' },
          { name: 'quantity', type: 'int' },
        ],
      },
    };
    const bounded = new AvroCodec({ client: makeClient(), schemas: schemaWithQty });
    const wire = await bounded.serialize('orders.created', atMax);
    expect(await bounded.deserialize('orders.created', wire as Buffer)).toMatchObject(atMax);
    await expect(
      bounded.serialize('orders.created', { ...atMax, quantity: 2_147_483_648 }),
    ).rejects.toBeInstanceOf(MessageParseError);
    void codec;
  });

  it('reads records written under the previous schema version (defaults filled)', async () => {
    const client = makeClient();
    const subject = 'orders.created-value';
    // v1 schema: no currency/schemaVersion (pre-#56 shape).
    const v1 = {
      type: 'record',
      name: 'OrderCreated',
      fields: [
        { name: 'orderId', type: 'string' },
        { name: 'totalCents', type: 'long' },
      ],
    };
    const v1Id = await client.register(subject, { schema: JSON.stringify(v1), schemaType: 'AVRO' }, true);
    const oldWriter = new AvroSerializer(client, SerdeType.VALUE, {
      autoRegisterSchemas: false,
      useSchemaId: v1Id,
    });
    const oldBytes = await oldWriter.serialize('orders.created', {
      orderId: 'ord_old',
      totalCents: 999,
    });

    // Current codec registers v2 (adds currency/schemaVersion with defaults)
    // as latest; the deserializer resolves old bytes against it.
    const codec = new AvroCodec({
      client,
      schemas: {
        'orders.created': {
          type: 'record',
          name: 'OrderCreated',
          fields: [
            { name: 'orderId', type: 'string' },
            { name: 'totalCents', type: 'long' },
            { name: 'currency', type: 'string', default: 'USD' },
            { name: 'schemaVersion', type: 'int', default: 1 },
          ],
        },
      },
    });
    await codec.init(); // registers v2 as latest; deserializer resolves against it
    const decoded = (await codec.deserialize('orders.created', oldBytes)) as Record<
      string,
      unknown
    >;
    expect(decoded).toMatchObject({
      orderId: 'ord_old',
      totalCents: 999,
      currency: 'USD',
      schemaVersion: 1,
    });
  });

  it('createAvroCodec builds a codec with an internal SchemaRegistryClient', async () => {
    const codec = createAvroCodec({
      baseURLs: ['http://localhost:8081'],
      schemas,
    });
    expect(codec.kind).toBe('avro');
    // JSON fallback path works without touching the registry (no network in tests).
    await expect(codec.serialize('app.dlq', { ok: true })).resolves.toBe(
      '{"ok":true}',
    );
  });
});
