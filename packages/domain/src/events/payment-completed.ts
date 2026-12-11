import { z } from 'zod';
import { MAX_MONEY_CENTS } from '../constants.js';

/**
 * PaymentCompleted wire contract. `customerId` ties the payment to the
 * customer-360 aggregation without joining back to the order topic, and
 * `currency`/`schemaVersion` follow the order contract (defaults keep
 * pre-change payloads parseable on replay).
 */
export const PaymentCompletedSchema = z.object({
  type: z.literal('payment.completed'),
  eventId: z.string().uuid(),
  occurredAt: z.string().datetime(),
  orderId: z.string().min(1),
  paymentId: z.string().min(1),
  customerId: z.string().min(1),
  currency: z.literal('USD').default('USD'),
  schemaVersion: z.literal(1).default(1),
  amountCents: z.number().int().positive().max(MAX_MONEY_CENTS),
  method: z.enum(['card', 'bank_transfer', 'wallet']),
});

export type PaymentCompleted = z.infer<typeof PaymentCompletedSchema>;
