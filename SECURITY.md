# Security

## Reporting a vulnerability

Do **not** open a public issue for a security vulnerability. Report it privately through GitHub's [private vulnerability reporting](https://github.com/kefyusuf/typekafka/security/advisories/new) ("Security" tab → "Report a vulnerability").

You can expect:

- An acknowledgement within 72 hours
- A status update at least every 7 days until the issue is resolved

## Scope

This project is a reference and learning example, not production software. The demo stack (single-node KRaft, as configured in `docker-compose.yml`) has no production hardening, and the threat model covers local development and learning scenarios only. Do not deploy it as-is to production.

## Supported versions

This is a pre-1.0 reference implementation; fixes land on `main` only.

| Version | Supported |
|---|---|
| `main` (latest) | ✅ security fixes via commits/Dependabot |
| 0.1.x (tagged snapshots) | ❌ upgrade to `main` |
| < 0.1.0 | ❌ unsupported |

## Supported drivers

The Kafka driver `@confluentinc/kafka-javascript` receives security fixes from its upstream maintainers, and Node.js LTS releases receive security fixes through the official Node.js security process. Keep your dependencies and your Node.js version current to pick up those fixes.
