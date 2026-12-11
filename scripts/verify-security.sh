#!/bin/sh
# Live verification for the security (SASL_SSL + ACL) profile.
# Brings up the secured cluster, confirms the pipeline runs over SASL_SSL,
# asserts the certificate-isolation posture (shared volume holds ca.pem
# ONLY), lists the provisioned ACLs, and proves two real denials (bad
# password + ACL). Any failed assertion exits non-zero.
#
# Usage: scripts/verify-security.sh
# Requires Docker + Docker Compose. Cleanup is scoped to the security
# profile (`docker compose --profile security down`) — no host-wide Docker
# pruning, so unrelated containers/networks are never touched.
set -eu

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

SECURITY_CONTAINERS="typekafka-security-certs-init typekafka-kafka-secured typekafka-security-init typekafka-producer-secured typekafka-consumer-secured"

cleanup() {
  # Scoped teardown of this profile only; never fails the script.
  docker compose --profile security down >/dev/null 2>&1 || true
}
trap cleanup EXIT

fail() {
  echo "VERIFY FAILED: $*" >&2
  exit 1
}

wait_healthy() {
  name="$1"
  tries="$2"
  i=0
  while [ "$i" -lt "$tries" ]; do
    status=$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{end}}' "$name" 2>/dev/null || true)
    [ "$status" = "healthy" ] && return 0
    i=$((i + 1))
    sleep 5
  done
  fail "$name did not become healthy (last status: ${status:-unknown})"
}

wait_exited_zero() {
  name="$1"
  tries="$2"
  i=0
  while [ "$i" -lt "$tries" ]; do
    state=$(docker inspect --format '{{.State.Status}}' "$name" 2>/dev/null || true)
    if [ "$state" = "exited" ]; then
      code=$(docker inspect --format '{{.State.ExitCode}}' "$name")
      [ "$code" = "0" ] || fail "$name exited with code $code, expected 0"
      return 0
    fi
    i=$((i + 1))
    sleep 5
  done
  fail "$name did not exit within the timeout (last state: ${state:-unknown})"
}

echo "=== cleaning previous security containers (scoped) ==="
for c in $SECURITY_CONTAINERS; do
  docker rm -f "$c" >/dev/null 2>&1 || true
done

echo "=== UP (security profile: producer-secured + consumer-secured pull certs-init + kafka-secured + security-init) ==="
docker compose --profile security up -d producer-secured consumer-secured

echo "=== wait kafka-secured healthy (max ~3 min) ==="
wait_healthy typekafka-kafka-secured 36
echo "kafka-secured=healthy"

echo "=== wait security-init + certs-init completed successfully ==="
wait_exited_zero typekafka-security-certs-init 12
wait_exited_zero typekafka-security-init 24
echo "security-init=exited(0)"

echo "=== wait producer-secured finished successfully ==="
wait_exited_zero typekafka-producer-secured 36
echo "producer-secured=exited(0)"

echo "=== certificate isolation: shared volume must contain ca.pem ONLY ==="
# consumer-secured is long-running (producer-secured has already exited).
shared_listing=$(MSYS_NO_PATHCONV=1 docker exec typekafka-consumer-secured ls -1 /certs)
echo "shared /certs contents:"
echo "$shared_listing"
[ "$shared_listing" = "ca.pem" ] || fail "shared certs volume must contain only ca.pem, got: $shared_listing"

echo "=== consumer-secured processed secured messages ==="
consumer_logs=$(docker logs typekafka-consumer-secured 2>&1)
case "$consumer_logs" in
  *"notification: order placed"*) echo "consumer-secured saw secured orders" ;;
  *) fail "consumer-secured logs do not show processed orders" ;;
esac

echo "producer-secured logs:"
docker logs typekafka-producer-secured | tail -5

echo "=== ACL LIST (admin) ==="
MSYS_NO_PATHCONV=1 docker exec typekafka-kafka-secured /opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server localhost:9095 --command-config /tmp/admin-client.properties --list

# Helper: run a kafka tool inside kafka-secured as the app user with the
# given password, capturing combined output to $tool_out and rc to $tool_rc.
run_as_app() {
  password="$1"
  shift
  tool_out=$(MSYS_NO_PATHCONV=1 docker exec typekafka-kafka-secured sh -c '
    pass="$1"; shift
    cat > /tmp/probe-client.properties <<EOF
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="app" password="$pass";
ssl.truststore.location=/etc/kafka/secrets/truststore.p12
ssl.truststore.type=PKCS12
ssl.truststore.password=$KAFKA_SSL_TRUSTSTORE_PASSWORD
EOF
    timeout 40 "$@" --command-config /tmp/probe-client.properties 2>&1
    echo "TOOL_RC=$?"
  ' sh "$password" "$@" 2>&1) || true
}

echo "=== denial #1: app user, WRONG password (SASL auth failure) ==="
run_as_app "WRONG-password" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9095 --list
case "$tool_out" in
  *"Authentication failed"*|*"Invalid username or password"*) echo "denied as expected (auth failure)" ;;
  *) fail "wrong-password probe was NOT denied: $tool_out" ;;
esac
case "$tool_out" in
  *"TOOL_RC=0"*) fail "wrong-password probe exited 0" ;;
esac

echo "=== denial #2: app user on test.deny (not whitelisted by ACL) ==="
# The 3.7 console consumer prints TOPIC_AUTHORIZATION_FAILED and may still
# exit 0, so assert on BOTH the output text and (if it ever exits non-zero)
# the code — success requires an actual denial signal.
tool_out=$(MSYS_NO_PATHCONV=1 docker exec typekafka-kafka-secured sh -c '
  cat > /tmp/probe-client.properties <<EOF
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="app" password="$BROKER_SASL_APP_PASSWORD";
ssl.truststore.location=/etc/kafka/secrets/truststore.p12
ssl.truststore.type=PKCS12
ssl.truststore.password=$KAFKA_SSL_TRUSTSTORE_PASSWORD
EOF
  timeout 40 /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9095 --topic test.deny \
    --from-beginning --max-messages 1 --timeout-ms 15000 \
    --consumer.config /tmp/probe-client.properties 2>&1
  echo "TOOL_RC=$?"
' 2>&1) || true
case "$tool_out" in
  *"TOPIC_AUTHORIZATION_FAILED"*|*"Not authorized to access topics"*)
    echo "denied as expected (ACL authorization failure)" ;;
  *"TOOL_RC=0"*)
    fail "test.deny probe exited 0 without a denial signal: $tool_out" ;;
  *"TOOL_RC="*)
    echo "denied as expected (non-zero exit)" ;;
  *) fail "test.deny probe was NOT denied: $tool_out" ;;
esac

echo "=== DONE: all security assertions passed ==="
