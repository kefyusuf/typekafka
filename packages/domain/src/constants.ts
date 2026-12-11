/**
 * Orders whose total exceeds this threshold (in cents) are treated as
 * "oversized" by the sample/notification pipeline — e.g. the notification
 * handler simulates a provider timeout for them to exercise retry + DLQ.
 */
export const OVERSIZED_THRESHOLD_CENTS = 100_000;

/**
 * The common numeric domain of the wire contract (Zod ∩ Avro ∩ JSON):
 *
 * - **int32 fields** (`OrderItem.quantity`, `CustomerUpdated.orderCount`)
 *   are Avro `int`: representable range 1..2^31-1 (quantity, positive) and
 *   0..2^31-1 (orderCount). Zod and Avro enforce the same bounds; values
 *   outside are REJECTED (no silent narrowing/truncation).
 * - **Money fields** (`priceCents`, `totalCents`, `amountCents`,
 *   `totalSpentCents`) are Avro `long` intersected with JavaScript's
 *   safe-integer range: integers in [0, Number.MAX_SAFE_INTEGER] are
 *   exact in JSON, Zod and Avro; anything beyond is rejected, never
 *   rounded.
 * - **Aggregate arithmetic** (order totals, customer spend/counts) is
 *   checked exactly (BigInt for the order-total invariant; safe-integer
 *   guards in the aggregation reducer) and throws on overflow instead
 *   of wrapping or losing precision.
 *
 * See the Schema Registry guide ("Numeric domain & compatibility") for
 * the per-field table and reader-version support.
 */
export const INT32_MAX = 2_147_483_647;
export const MAX_MONEY_CENTS = Number.MAX_SAFE_INTEGER;
