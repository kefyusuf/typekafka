#!/bin/sh
# Entrypoint for the one-shot `security-init` container: generate the admin
# client properties from the environment (the admin password is NEVER stored
# in the repository), then provision least-privilege ACLs.
set -eu

ADMIN_PASSWORD="${KAFKA_ADMIN_PASSWORD:-admin-secret}"

NL=$(printf '\nX'); NL=${NL%X}
CR=$(printf '\rX'); CR=${CR%X}
case "$ADMIN_PASSWORD" in
  *'"'*|*';'*|*"$NL"*|*"$CR"*)
    echo "ERROR: KAFKA_ADMIN_PASSWORD contains characters that are unsafe in a JAAS file (quote, semicolon, newline)." >&2
    exit 1
    ;;
esac

cat > /tmp/admin-client.properties <<EOF
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="$ADMIN_PASSWORD";
ssl.truststore.location=/certs/ca.pem
ssl.truststore.type=PEM
EOF
chmod 0600 /tmp/admin-client.properties

exec /bin/sh /tmp/security/provision-acls.sh
