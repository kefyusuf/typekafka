/**
 * Structured metadata carried over from native driver errors
 * (librdkafka/KafkaJS `LibrdKafkaError` and friends) so callers can branch
 * on retriability/fatality instead of parsing message strings.
 */
export interface BrokerErrorMeta {
  /** Native error code, e.g. a librdkafka `ERR__TRANSPORT` string. */
  code?: string;
  isRetriable?: boolean;
  isFatal?: boolean;
  isTxnRequiresAbort?: boolean;
}

export class BrokerError extends Error {
  readonly code?: string;
  readonly isRetriable?: boolean;
  readonly isFatal?: boolean;
  readonly isTxnRequiresAbort?: boolean;

  constructor(
    message: string,
    override readonly cause?: unknown,
    meta?: BrokerErrorMeta,
  ) {
    super(message, { cause });
    this.name = 'BrokerError';
    this.code = meta?.code;
    this.isRetriable = meta?.isRetriable;
    this.isFatal = meta?.isFatal;
    this.isTxnRequiresAbort = meta?.isTxnRequiresAbort;
  }
}

/**
 * Extract driver-error metadata (`code`, `isRetriable`, `isFatal`,
 * `isTxnRequiresAbort`) from an unknown thrown value, when present.
 * Returns an empty object for plain errors.
 */
export function brokerErrorMetaFrom(error: unknown): BrokerErrorMeta {
  if (typeof error !== 'object' || error === null) return {};
  const source = error as Record<string, unknown>;
  const meta: BrokerErrorMeta = {};
  if (typeof source['code'] === 'string' || typeof source['code'] === 'number') {
    meta.code = String(source['code']);
  }
  if (typeof source['isRetriable'] === 'boolean') meta.isRetriable = source['isRetriable'];
  if (typeof source['isFatal'] === 'boolean') meta.isFatal = source['isFatal'];
  if (typeof source['isTxnRequiresAbort'] === 'boolean') {
    meta.isTxnRequiresAbort = source['isTxnRequiresAbort'];
  }
  return meta;
}

/** Thrown when the broker has already been connected / is not connected. */
export class BrokerStateError extends BrokerError {
  constructor(message: string) {
    super(message);
    this.name = 'BrokerStateError';
  }
}

/** Thrown when a message cannot be parsed / validated against its schema. */
export class MessageParseError extends BrokerError {
  constructor(
    message: string,
    readonly topic: string,
    readonly raw: unknown,
    cause?: unknown,
  ) {
    super(message, cause, brokerErrorMetaFrom(cause));
    this.name = 'MessageParseError';
  }
}

/** Thrown when a message handler fails in a retryable way. */
export class RetryableMessageError extends BrokerError {
  constructor(
    message: string,
    readonly topic: string,
    readonly retryCount: number,
    cause?: unknown,
  ) {
    super(message, cause, brokerErrorMetaFrom(cause));
    this.name = 'RetryableMessageError';
  }
}
