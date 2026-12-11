import type { KafkaMessage } from '@typekafka/broker';
import type { CustomerUpdated } from '@typekafka/domain';

export class CustomerStore {
  private readonly customers = new Map<string, CustomerUpdated>();

  apply(message: KafkaMessage<CustomerUpdated | null>): void {
    const key = message.key;
    if (key === null) {
      throw new Error('customer changelog records must be keyed by customerId');
    }
    if (message.value === null) {
      this.customers.delete(key);
      return;
    }
    this.customers.set(key, message.value);
  }

  get(customerId: string): CustomerUpdated | undefined {
    return this.customers.get(customerId);
  }

  list(): CustomerUpdated[] {
    return Array.from(this.customers.values());
  }

  /**
   * One page of customers in stable customerId order. `cursor` is the last
   * customerId of the previous page (exclusive); `nextCursor` is null when
   * the page is the last one.
   */
  listPage(options: {
    limit: number;
    cursor?: string;
  }): { customers: CustomerUpdated[]; nextCursor: string | null } {
    const sorted = Array.from(this.customers.values()).sort((a, b) =>
      a.customerId < b.customerId ? -1 : a.customerId > b.customerId ? 1 : 0,
    );
    const start = options.cursor
      ? sorted.findIndex((c) => c.customerId > options.cursor!)
      : 0;
    const from = start === -1 ? sorted.length : start;
    const customers = sorted.slice(from, from + options.limit);
    const last = customers[customers.length - 1];
    const hasMore = from + customers.length < sorted.length;
    return { customers, nextCursor: hasMore && last ? last.customerId : null };
  }

  delete(customerId: string): boolean {
    return this.customers.delete(customerId);
  }

  get size(): number {
    return this.customers.size;
  }
}
