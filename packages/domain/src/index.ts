// Core domain barrel: event contracts + aggregation only.
// Infrastructure/demo concerns live behind subpaths:
//   @typekafka/domain/telemetry  — telemetry topic + schema
//   @typekafka/domain/testing    — deterministic sample-event fixtures
//   @typekafka/domain/handlers   — example notification handler
export * from './events/index.js';
export * from './aggregation/customer-state.js';
export * from './constants.js';
