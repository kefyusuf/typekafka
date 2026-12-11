#!/bin/sh
# One-shot certificate/JAAS provisioning for the `security` profile.
#
# Runs in the dedicated `security-certs-init` container so the long-running
# broker never starts as root and never generates secrets itself:
#   - Broker-private material (keystore.p12 with the TLS private key,
#     *_creds password files, kafka_jaas.conf with ALL passwords) is written
#     ONLY to the broker-only volume (mode 0600, owned by appuser uid 1000),
#     mounted exclusively into kafka-secured (+ this init container).
#   - The single public artifact, ca.pem (the self-signed CA certificate),
#     is exported to the shared `security-certs` volume that client
#     containers (producer-secured, consumer-secured, kafka-ui,
#     security-init) mount read-only. Clients never see the broker key.
#
# Certificates are generated once and reused across restarts (stable broker
# identity); the JAAS file is REGENERATED on every run so password rotation
# via .env takes effect on the next `docker compose up`.
set -eu

umask 077

BROKER_DIR=/broker-certs
SHARED_DIR=/shared-certs

KEYSTORE="$BROKER_DIR/keystore.p12"
TRUSTSTORE="$BROKER_DIR/truststore.p12"
CA_PEM="$SHARED_DIR/ca.pem"
KEY_CREDS="$BROKER_DIR/key_creds"
KS_CREDS="$BROKER_DIR/keystore_creds"
TRUST_CREDS="$BROKER_DIR/truststore_creds"
JAAS="$BROKER_DIR/kafka_jaas.conf"

# Demo passwords are env-driven (see .env.example); defaults keep the local
# profile runnable out of the box and MUST be overridden outside local dev.
ADMIN_PASSWORD="${KAFKA_ADMIN_PASSWORD:-admin-secret}"
APP_PASSWORD="${BROKER_SASL_APP_PASSWORD:-app-secret}"
UI_PASSWORD="${KAFKA_UI_PASSWORD:-ui-secret}"
STORE_PASSWORD="${KAFKA_SSL_STORE_PASSWORD:-changeit}"

# Passwords are interpolated into a JAAS file inside double quotes.
# Characters that could break out of the quoted string or terminate the
# statement (" ; newline) are rejected outright instead of escaped, so a
# malicious/broken .env can never inject extra JAAS users or options.
# Literal newline/CR sentinels (command substitution would strip them).
NL=$(printf '\nX'); NL=${NL%X}
CR=$(printf '\rX'); CR=${CR%X}

reject_unsafe() {
  name="$1"
  value="$2"
  case "$value" in
    *'"'*|*';'*|*"$NL"*|*"$CR"*)
      echo "ERROR: $name contains characters that are unsafe in a JAAS file (quote, semicolon, newline). Choose a different password." >&2
      exit 1
      ;;
  esac
  if [ -z "$value" ]; then
    echo "ERROR: $name must not be empty." >&2
    exit 1
  fi
}
reject_unsafe KAFKA_ADMIN_PASSWORD "$ADMIN_PASSWORD"
reject_unsafe BROKER_SASL_APP_PASSWORD "$APP_PASSWORD"
reject_unsafe KAFKA_UI_PASSWORD "$UI_PASSWORD"
reject_unsafe KAFKA_SSL_STORE_PASSWORD "$STORE_PASSWORD"

mkdir -p "$BROKER_DIR" "$SHARED_DIR"
# The shared volume may pre-exist owned by appuser (previous stack layout
# chowned it); make the directory writable for this one-shot init. The
# exported ca.pem itself is chmod 0644 below.
chmod 0777 "$SHARED_DIR" 2>/dev/null || true
# Re-runs find broker files owned by appuser (chowned at the end of the
# previous run); root without CAP_FOWNER cannot chmod another user's files,
# so take ownership back first (CAP_CHOWN is granted to this init only).
chown -R 0:0 "$BROKER_DIR"

# Each artifact is generated independently so an interrupted first run can
# always be resumed by simply re-running this init container.
if [ ! -f "$KEYSTORE" ]; then
  echo "Generating self-signed broker keystore (demo CA)..."

  # CA keypair doubles as the server certificate (demo only; a real setup
  # uses a dedicated CA + SANs per deployment).
  keytool -genkeypair \
    -keyalg RSA \
    -alias server \
    -dname "CN=kafka-secured" \
    -validity 3650 \
    -storetype PKCS12 \
    -keystore "$KEYSTORE" \
    -storepass "$STORE_PASSWORD" \
    -keypass "$STORE_PASSWORD" \
    -ext "SAN=DNS:kafka-secured,DNS:localhost,IP:127.0.0.1"
fi

if [ ! -f "$CA_PEM" ]; then
  # Export ONLY the public CA certificate to the shared volume.
  keytool -exportcert \
    -alias server \
    -rfc \
    -keystore "$KEYSTORE" \
    -storepass "$STORE_PASSWORD" \
    -file "$CA_PEM"
fi

if [ ! -f "$TRUSTSTORE" ]; then
  # Broker-side truststore (private volume): trusts its own CA.
  keytool -importcert \
    -alias ca \
    -file "$CA_PEM" \
    -keystore "$TRUSTSTORE" \
    -storetype PKCS12 \
    -storepass "$STORE_PASSWORD" \
    -noprompt
fi

# Credential files always reflect the current env password.
printf '%s' "$STORE_PASSWORD" > "$KEY_CREDS"
printf '%s' "$STORE_PASSWORD" > "$KS_CREDS"
printf '%s' "$STORE_PASSWORD" > "$TRUST_CREDS"

# Always regenerate JAAS so password rotation in .env takes effect.
cat > "$JAAS" <<EOF
KafkaServer {
  org.apache.kafka.common.security.plain.PlainLoginModule required
  username="admin"
  password="$ADMIN_PASSWORD"
  user_admin="$ADMIN_PASSWORD"
  user_app="$APP_PASSWORD"
  user_ui="$UI_PASSWORD";
};
EOF

# Private material: owner-only (broker runs as uid 1000 `appuser`).
chmod 0600 "$KEYSTORE" "$TRUSTSTORE" "$KEY_CREDS" "$KS_CREDS" "$TRUST_CREDS" "$JAAS"
# Public CA certificate: world-readable so client containers can verify TLS.
chmod 0644 "$CA_PEM"

# The broker volume is root-owned by Docker; hand the private files to the
# image's appuser (uid/gid 1000 in apache/kafka:3.7.0) so kafka-secured can
# run directly as that user with no root entrypoint dance.
chown -R 1000:1000 "$BROKER_DIR"

echo "security-certs-init: broker-private material in $BROKER_DIR (0600), public CA exported to $CA_PEM"
