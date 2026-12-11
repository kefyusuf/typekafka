import { z } from 'zod';
import { INT32_MAX, MAX_MONEY_CENTS } from '../constants.js';

export const CustomerUpdatedSchema = z.object({
  type: z.literal('customer.updated'),
  eventId: z.string().uuid(),
  occurredAt: z.string().datetime(),
  customerId: z.string().min(1),
  currency: z.literal('USD').default('USD'),
  schemaVersion: z.literal(1).default(1),
  totalSpentCents: z.number().int().nonnegative().max(MAX_MONEY_CENTS),
  orderCount: z.number().int().nonnegative().max(INT32_MAX),
  lastOrderAt: z.string().datetime(),
  updatedAt: z.string().datetime(),
});

export type CustomerUpdated = z.infer<typeof CustomerUpdatedSchema>;
