import { z } from 'zod';

export const CustomerUpdatedSchema = z.object({
  type: z.literal('customer.updated'),
  eventId: z.string().uuid(),
  occurredAt: z.string().datetime(),
  customerId: z.string().min(1),
  currency: z.literal('USD').default('USD'),
  schemaVersion: z.literal(1).default(1),
  totalSpentCents: z.number().int().nonnegative(),
  orderCount: z.number().int().nonnegative(),
  lastOrderAt: z.string().datetime(),
  updatedAt: z.string().datetime(),
});

export type CustomerUpdated = z.infer<typeof CustomerUpdatedSchema>;
