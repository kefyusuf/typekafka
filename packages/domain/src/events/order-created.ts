import { z } from 'zod';

export const OrderItemSchema = z.object({
  sku: z.string().min(1),
  quantity: z.number().int().positive(),
  priceCents: z.number().int().nonnegative(),
});

/**
 * OrderCreated wire contract.
 *
 * `currency` (ISO 4217 alpha-3, default USD) and `schemaVersion` (literal 1)
 * carry defaults so payloads produced before those fields existed still
 * parse (replay/DLQ tolerance), while new producers always emit them.
 * The refine enforces the money invariant `totalCents ===
 * sum(quantity * priceCents)` — a mismatched total is a producer bug and
 * must dead-letter at parse time, not corrupt downstream aggregation.
 */
export const OrderCreatedSchema = z
  .object({
    type: z.literal('order.created'),
    eventId: z.string().uuid(),
    occurredAt: z.string().datetime(),
    orderId: z.string().min(1),
    customerId: z.string().min(1),
    currency: z.literal('USD').default('USD'),
    schemaVersion: z.literal(1).default(1),
    items: z.array(OrderItemSchema).min(1),
    totalCents: z.number().int().nonnegative(),
  })
  .refine(
    (order) =>
      order.totalCents ===
      order.items.reduce((sum, item) => sum + item.quantity * item.priceCents, 0),
    {
      message: 'totalCents must equal sum(quantity * priceCents) across items',
      path: ['totalCents'],
    },
  );

export type OrderCreated = z.infer<typeof OrderCreatedSchema>;
export type OrderItem = z.infer<typeof OrderItemSchema>;
