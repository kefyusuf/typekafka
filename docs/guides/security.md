# Security — SASL_SSL + PLAIN auth + topic ACLs

This guide explains how `typekafka` secures its Kafka stack: a **SASL_SSL** listener (TLS transport encryption + SASL/PLAIN username/password authentication) on a dedicated `kafka-secured` cluster, with **topic-scoped ACLs** so the app user can only touch what it needs — all without changing any application or domain code.

## Why TLS + auth + ACLs

A plaintext Kafka cluster trusts whatever connects to it and lets any client read or write every topic. That is fine for a demo broker on `localhost`, but a poor template for a real deployment, where you want three separate guarantees:

- **Confidentiality** — TLS encrypts the wire traffic, so credentials and payloads can't be sniffed in transit.
- **Authentication** — SASL/PLAIN proves a client is who it claims to be; the broker rejects anything without valid credentials.
- **Authorization** — an authenticated principal still only gets the **topic-scoped ACLs** you grant it. The `app` user can publish to and consume from `orders.*` topics and read consumer groups — nothing else.

## What this profile ships

Everything lives behind the `security` compose profile (`docker compose --profile security up`):

| Service | What it is |
|---|---|
| `kafka-secured` | A second single-node KRaft cluster (`apache/kafka:3.7.0`) with a **SASL_SSL** listener on `9095`, PLAIN users `admin` (super user) + `app` + `ui` (read-only), and the KRaft `StandardAuthorizer` enforcing topic-scoped ACLs |
| `security-certs-init` | One-shot job that provisions the broker keystore/JAAS into the broker-only volume and exports only `ca.pem` to the shared volume |
| `security-init` | One-shot job that provisions least-privilege ACLs for `app`/`ui` against the secured cluster as `admin`, then exits |
| `producer-secured` | The normal producer image pointed at `kafka-secured:9095` with the `app` credentials + CA path |
| `consumer-secured` | The normal consumer image, same credentials, long-running worker |

The base stack is untouched — the primary `kafka` cluster stays plaintext and the default `docker compose up` starts nothing secured.

> **Unauthenticated UIs — keep them off untrusted networks.** The observability and security compose profiles publish management UIs with **no authentication**:
> - `kafka-ui` on **8080** (cluster/topic browsing, SASL creds in its config)
> - `prometheus` on **9090** (metrics, target scraping config)
> - `grafana` on **3002** (dashboards; login required with the demo `admin` password — `GF_USERS_ALLOW_SIGN_UP: "false"` only disables account creation)
>
> These are demo conveniences. Do not expose them to untrusted networks; for anything beyond `localhost`, put them behind an authenticating reverse proxy or remove their `ports:` mappings.

## How it fits together

```
security-certs-init (one-shot)             security-init (one-shot)
  keystore+JAAS → broker-only volume         runtime-generated admin creds
  ca.pem only → shared volume                  │  SASL_SSL (admin)
              │                                  ▼
producer-secured / consumer-secured        User:app: least-privilege on orders./payments./telemetry. + customers + group
   apps (BROKER_SASL_* + BROKER_SSL_CA_PATH)   User:ui: read-only (kafka-ui)
              │  SASL_SSL
              ▼
    kafka-secured:9095  ── StandardAuthorizer ──►  deny-by-default
        ├── broker-only volume: keystore.p12, *_creds, kafka_jaas.conf (0600)
        ├── shared volume: ca.pem ONLY (public)
        └── listeners: SASL_SSL://:9095 (clients) · CONTROLLER://:9093 (internal)
```

## Authentication — SASL/PLAIN

The SASL_SSL listener runs **PLAIN** (username + password), with three principals defined in the broker JAAS file that `security-certs-init` generates into the broker-only volume (loaded via `KAFKA_OPTS=-Djava.security.auth.login.config=/etc/kafka/secrets/kafka_jaas.conf`, regenerated on every start so password rotation via `.env` takes effect):

```
KafkaServer {
  org.apache.kafka.common.security.plain.PlainLoginModule required
  username="admin" password="admin-secret"
  user_admin="admin-secret" user_app="app-secret" user_ui="ui-secret";
};
```

- `admin` — the super user that runs the init job and admin tooling.
- `app` — the identity the secured producer/consumer connect as.
- `ui` — the read-only identity kafka-ui connects as (never the superuser).

### Protocol auto-selection (Node driver)

The confluent driver selects `security.protocol` from two inputs: SASL is enabled by `BROKER_SASL_USERNAME` / `BROKER_SASL_PASSWORD`, TLS by any of the `BROKER_SSL_*` paths:

| `BROKER_SASL_*` | `BROKER_SSL_*` | `security.protocol` |
|---|---|---|
| set | set | `sasl_ssl` |
| set | empty | `sasl_plaintext` |
| empty | set | `ssl` |
| empty | empty | `plaintext` |

This mapping lives in `ConfluentKafkaAdapter.buildGlobalConfig` and is covered by `packages/infra/test/broker.test.ts` and `packages/broker/test/confluent.test.ts`. The in-memory driver has no TLS support at all — it never touches the network.

## Certificates

A dedicated one-shot init container (`security-certs-init`, `compose/security/certs-init.sh`) generates the self-signed server certificate **inside a container**, once per volume lifetime, so the long-running broker never starts as root:

- `keystore.p12` — a PKCS12 keystore (alias `server`, CN `kafka-secured`, SAN `DNS:kafka-secured,DNS:localhost,IP:127.0.0.1`) used by the broker. It lives **only** in the broker-only `security-broker-certs` volume (mode `0600`, owned by `appuser`), mounted exclusively into `kafka-secured` at `/etc/kafka/secrets`. The `*_creds` password files and `kafka_jaas.conf` (which contains every SASL password) live there too; the JAAS file is regenerated on every init run so password rotation via `.env` takes effect on the next `up`.
- `ca.pem` — the self-signed CA exported from that keystore in PEM form. This is the **only** artifact exported to the shared `security-certs` volume, mounted read-only into the apps at `/certs/ca.pem` as their trust anchor. Client containers can never read the broker private key or passwords.

> **Why `keytool` and not `openssl`?** The original plan called for openssl, but it is **not guaranteed** in the temurin-based `apache/kafka` image. The JRE's `keytool` always is, so the init container uses it instead — the Windows-safe equivalent, and it needs **no host scripts and nothing extra installed** in the image.

Clients do **server-auth only**: they trust the broker's certificate via the CA PEM and never present a certificate of their own. Client certificates (`BROKER_SSL_CERT_PATH` + `BROKER_SSL_KEY_PATH`) are supported by the driver but unused here — they are only needed for mutual TLS.

## Authorization — topic-scoped ACLs

`kafka-secured` runs the KRaft `StandardAuthorizer` (KIP-801 stores ACLs in the cluster metadata log) with a deny-by-default posture:

```
KAFKA_AUTHORIZER_CLASS_NAME: org.apache.kafka.metadata.authorizer.StandardAuthorizer
KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND: "false"
KAFKA_SUPER_USERS: User:admin;User:ANONYMOUS
```

- `allow.everyone.if.no.acl.found=false` means an authenticated principal with **no matching ACL is denied** — the authorizer is the enforcement point, not a bystander.
- `User:admin` is super, so the init job and admin tooling bypass the ACL table.
- `User:ANONYMOUS` is also super because the **internal CONTROLLER listener is PLAINTEXT**: in KRaft the controller principal has no SASL identity, so it must be treated as a trusted super user or the cluster's own metadata operations would be denied.

`security-init` (`compose/security/provision-acls.sh`, wrapped by `compose/security/security-init.sh` which generates the admin client properties from the environment at runtime — no password file is stored in the repo) runs as `admin` and grants least-privilege ACLs:

- **`User:app` on `orders.`/`payments.` (prefixed)** — `Read Write Describe Create`. The apps create their topics at startup (`orders.created`, `payments.completed`, `orders.retry`, `orders.dlq`), so **CREATE** must be allowed or topic creation fails with a `Topic creation errors` authorization error.
- **`User:app` on `telemetry.` (prefixed)** — `Write Describe Create` (produce-only; the web telemetry reader runs on the plaintext cluster).
- **`User:app` on `customers` (literal)** — `Read Write Describe Create`.
- **`User:app` on group `notification-service` (literal)** — `Read`. Offset commits go through `__consumer_offsets`, governed by the **group** ACL; there is deliberately no wildcard group anymore.
- **`User:app` on transactional-id `typekafka-` (prefixed)** — `Write Describe` (Kafka 3.7's TRANSACTIONAL_ID resource accepts only those; `IdempotentWrite` is not grantable there).
- **`User:ui` (kafka-ui)** — read-only: `Describe` on the cluster, `Read`+`Describe` on all topics, `Describe` on all groups. It no longer connects as the admin superuser.
- **Everything else is denied** — `test.deny`, `foo.bar`, or any topic outside the whitelist returns `TOPIC_AUTHORIZATION_FAILED`, because `allow.everyone.if.no.acl.found=false`.

## Node app configuration

Securing an app is env-only. The secured producer/consumer set four variables over the base image:

| Env | Value in the profile | Meaning |
|---|---|---|
| `BROKER_BROKERS` | `kafka-secured:9095` | Point at the SASL_SSL listener |
| `BROKER_SASL_USERNAME` | `app` | PLAIN username → enables SASL |
| `BROKER_SASL_PASSWORD` | `app-secret` | PLAIN password |
| `BROKER_SSL_CA_PATH` | `/certs/ca.pem` | Trust anchor for the broker's cert (from the `security-certs` volume) |

The driver maps `BROKER_SSL_CA_PATH` → `ssl.ca.location` (TLS on → protocol `sasl_ssl` when SASL is also set). A client **truststore is not needed** — the CA PEM is the trust anchor and the handshake is server-auth only. `BROKER_SSL_CERT_PATH` / `BROKER_SSL_KEY_PATH` are only mapped when you want mTLS.

## Run it

The secured cluster is self-contained — you don't need the base stack up:

```bash
docker compose --profile security up
```

This starts `kafka-secured` (which generates the certs and bootstraps KRaft), runs the one-shot `security-init` ACL job, then starts `producer-secured` and `consumer-secured` once the ACLs are in place.

## Verify

The whole flow is scripted and reproducible:

```bash
scripts/verify-security.sh
```

It brings up the secured profile, waits for `kafka-secured` to be healthy and `security-init` to finish, then prints the producer/consumer logs, the `app` ACL list, and two real denials (bad password + ACL). A non-zero exit from either denial case is the expected, correct outcome.

Manual spot-checks:

1. **ACLs are listed** — from inside the secured broker, with the admin client:
   ```bash
   docker compose exec kafka-secured /opt/kafka/bin/kafka-acls.sh \
     --bootstrap-server localhost:9095 --command-config /tmp/admin-client.properties --list
   ```
   You should see the least-privilege `User:app` entries (dot-prefixed `orders.`/`payments.`/`telemetry.` + literal `customers` + the `notification-service` group only) and the read-only `User:ui` entries. (`/tmp/admin-client.properties` is generated on the fly by the broker healthcheck from the container env.)
2. **The pipeline ran over SASL_SSL** — `docker compose logs producer-secured` shows `event produced` lines, and `docker compose logs -f consumer-secured` shows `payment recorded` / `notification: order placed` — all authenticated as `app` over TLS.
3. **Topic access is enforced** — list topics with the admin creds (works, `admin` is super), then confirm the `app` user's view is limited to the whitelist above.

### Verified run (captured output)

Producer authenticates and publishes the demo events, consumer processes them over SASL_SSL with retry/DLQ:

```
producer-secured  Admin client connected                 # SASL_SSL handshake as User:app
producer-secured  event produced  topic=orders.created   partition=1 offset=0
producer-secured  event produced  topic=payments.completed ...
producer-secured  event produced  topic=customers        ...
producer-secured  producer finished, disconnecting

consumer-secured  notification: order placed
consumer-secured  payment recorded  orderId=ORD-00001 ...
consumer-secured  retry handler failed, will retry        # simulated notification timeout -> retry
consumer-secured  retry handler exhausted, re-scheduling on next retry tier
```

ACL table actually provisioned (least-privilege shape):

```
ResourcePattern(resourceType=TOPIC, name=orders.,   patternType=PREFIXED): User:app READ/WRITE/DESCRIBE/CREATE
ResourcePattern(resourceType=TOPIC, name=payments., patternType=PREFIXED): User:app READ/WRITE/DESCRIBE/CREATE
ResourcePattern(resourceType=TOPIC, name=telemetry.,patternType=PREFIXED): User:app WRITE/DESCRIBE/CREATE
ResourcePattern(resourceType=TOPIC, name=customers, patternType=LITERAL):  User:app READ/WRITE/DESCRIBE/CREATE
ResourcePattern(resourceType=GROUP, name=notification-service, patternType=LITERAL): User:app READ
ResourcePattern(resourceType=TRANSACTIONAL_ID, name=typekafka-, patternType=PREFIXED): User:app WRITE/DESCRIBE
ResourcePattern(resourceType=CLUSTER, name=kafka-cluster,      patternType=LITERAL):  User:ui DESCRIBE
ResourcePattern(resourceType=TOPIC, name=*,                     patternType=LITERAL):  User:ui READ/DESCRIBE
ResourcePattern(resourceType=GROUP, name=*,                     patternType=LITERAL):  User:ui DESCRIBE
```

Two denials the broker enforces:

```
# app user, WRONG password -> SASL auth failure
org.apache.kafka.common.errors.SaslAuthenticationException: Authentication failed: Invalid username or password

# app user, correct password, but topic not in the whitelist -> ACL denial
org.apache.kafka.common.errors.TopicAuthorizationException: Not authorized to access topics: [test.deny]
```

## Demo the ACL denial

ACLs are real. The `app` principal authenticates fine but is restricted to its whitelist:

```bash
# 1) Bad credentials — SASL authentication fails before any topic is touched
MSYS_NO_PATHCONV=1 docker compose exec kafka-secured /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9095 --topic orders.created \
  --from-beginning --max-messages 1 --timeout-ms 15000 \
  --consumer.config /tmp/admin-client.properties \
  --consumer-property 'sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="app" password="WRONG";'
# -> SaslAuthenticationException: Invalid username or password

# 2) Valid credentials, but topic outside the whitelist — authorization fails
MSYS_NO_PATHCONV=1 docker compose exec kafka-secured /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9095 --topic test.deny \
  --from-beginning --max-messages 1 --timeout-ms 15000 \
  --consumer.config /tmp/admin-client.properties \
  --consumer-property 'sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="app" password="app-secret";'
# -> TopicAuthorizationException: Not authorized to access topics: [test.deny]
```

The first proves **authentication** is enforced; the second proves **authorization** (the ACL table) is the enforcement point — `allow.everyone.if.no.acl.found=false` denies everything not explicitly granted.

## Troubleshooting

- **`unable to find valid certification path` / PKIX errors** — the client can't verify the broker's certificate. `BROKER_SSL_CA_PATH` is missing, wrong, or points at an empty path; confirm `/certs/ca.pem` exists in the app container (`docker compose exec producer-secured cat /certs/ca.pem`).
- **`SASL authentication failed`** — credentials don't match a JAAS user. Check `BROKER_SASL_USERNAME` / `BROKER_SASL_PASSWORD` against the `user_*` entries in the generated `/etc/kafka/secrets/kafka_jaas.conf` (regenerated by `security-certs-init` from `.env` on every start).
- **`TOPIC_AUTHORIZATION_FAILED` / `GROUP_AUTHORIZATION_FAILED`** — the client authenticated but has no ACL for the resource. Check `docker compose logs security-init` completed, or rerun `docker compose run --rm security-init`; remember `allow.everyone.if.no.acl.found=false` denies everything not explicitly granted.
- **CLI tools can't connect** — they don't read the app env vars. `security-init` generates an admin client properties file at runtime from the environment (SASL_SSL + PEM truststore `ssl.truststore.type=PEM` → `/certs/ca.pem` in the shared volume, `0600`); no password file is stored in the repo. Inside `kafka-secured`, the healthcheck's generated `/tmp/admin-client.properties` serves the same purpose.
- **Healthcheck keeps failing / stale certs** — the `security-certs` volume is reused across runs; `docker compose down -v` to regenerate certs and start clean.

## What changes, what doesn't

- **No code changes** — securing an app is env-only: point `BROKER_BROKERS` at the secured listener, add `BROKER_SASL_*` + `BROKER_SSL_CA_PATH`. Apps and domain code are untouched.
- **No behavior change by default** — with the SSL paths and SASL creds empty, the driver keeps `security.protocol=plaintext` exactly as before.
- **Confluent-driver only** — TLS/auth/ACL support lives in `ConfluentKafkaAdapter`; the in-memory driver has no network, no TLS, and no notion of principals.
- **Not a CA or PKI** — the certs are self-signed for the demo; a real deployment swaps in your own CA and the same env vars still work.

## App UIs and `/metrics` basic-auth (env-gated)

The web UI, customer view, and the standalone prometheus `/metrics` endpoints ship **open by default** so demos run unchanged. To close them in anything beyond `localhost`, set a single env var:

```
HTTP_BASIC_AUTH=user:password
```

- **Apps (web, customer-view)** — `createBasicAuthMiddleware` (`packages/infra/src/http-auth.ts`) is applied to every route except the health probe (`/api/health`, `/health`), which stays open so orchestrators can keep probing without credentials. When `HTTP_BASIC_AUTH` is unset the middleware is a no-op passthrough.
- **Standalone metrics server** — the `producer`/`consumer` prometheus exporter (`startMetricsServer`) challenges `/metrics` with the same `HTTP_BASIC_AUTH` when set.
- **Constant-time, length-hiding** — candidate and expected credentials are HMAC-digested (per-process random key) and compared with `crypto.timingSafeEqual` over fixed-length digests, so neither length leaks; the password is never logged.
- **Health probes** — `/api/health` and `/health` never require auth, so k8s/Docker healthchecks keep working under auth.

The credential is plain text (`user:password`) and is **demo-only**. For production, source it from a secrets manager / injected secret rather than an `.env` file, and restrict the prometheus port to a trusted network behind an authenticating reverse proxy.

The management UIs are also locked down when their env vars are set:

| UI | Env | Effect |
|---|---|---|
| Grafana | `GRAFANA_ADMIN_PASSWORD` | Sets `GF_SECURITY_ADMIN_PASSWORD` (default `admin`) |
| kafka-ui | `KAFKA_UI_PASSWORD` | Password for the read-only broker principal `User:ui` (the UI itself stays unauthenticated and localhost-bound; `AUTH_TYPE=LOGIN_FORM` is opt-in only — see the compose comment) |
| web / customer-view | `HTTP_BASIC_AUTH` | `Authorization: Basic` challenge on all non-health routes |

All three are OFF (open) until you provide a value — the default compose experience is unchanged.
