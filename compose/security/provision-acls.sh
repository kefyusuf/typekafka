#!/bin/sh
# Provision least-privilege ACLs on the secured cluster (PLAIN auth).
#
# Principals:
#   User:app  — the demo apps (producer-secured / consumer-secured). Scoped to
#               the business topic prefixes with only the operations the
#               pipeline needs (produce/consume/describe/create, plus
#               Write on its transactional-id space), its consumer group, and
#               its transactional-id space. No Delete/Alter/All, no wildcard
#               group, nothing outside the prefixes below (e.g. `test.deny`
#               is denied — scripts/verify-security.sh proves it).
#   User:ui   — kafka-ui. Read-only browsing: describe the cluster, read and
#               describe topics, describe groups. (Previously kafka-ui
#               connected as the `admin` superuser.)
#   User:admin — super user (KAFKA_SUPER_USERS); drives this provisioning via
#               the runtime-generated admin-client.properties.
set -e

BOOTSTRAP="kafka-secured:9095"
CONFIG="/tmp/admin-client.properties"
ACLS="/opt/kafka/bin/kafka-acls.sh"

grant() {
  # grant <principal> <operation...> -- <extra kafka-acls args...>
  principal="$1"
  shift
  ops=""
  while [ "$1" != "--" ]; do
    ops="$ops --operation $1"
    shift
  done
  shift
  # shellcheck disable=SC2086 # ops is an intentional flag list
  $ACLS --bootstrap-server "$BOOTSTRAP" --command-config "$CONFIG" \
    --add --allow-principal "$principal" $ops "$@"
}

# --- User:app: business topics (dot-delimited prefixes) ---------------------
for prefix in orders. payments.; do
  # NB: IdempotentWrite is only a valid operation for transactional-id
  # resources (granted below), not for topics.
  grant User:app Read Write Describe Create -- \
    --topic "$prefix" --resource-pattern-type prefixed
done

# Telemetry is produce-only for the secured consumer (web-telemetry reads it
# on the plaintext cluster, not here).
grant User:app Write Describe Create -- \
  --topic telemetry. --resource-pattern-type prefixed

# Compacted customer changelog (literal topic).
grant User:app Read Write Describe Create -- \
  --topic customers --resource-pattern-type literal

# --- User:app: consumer group + transactional ids ---------------------------
# consumer-secured's group; offset commits ride on the group Read ACL.
grant User:app Read -- --group notification-service --resource-pattern-type literal

# Transactional producers (transactional.id = "<clientId>-tx"). In Kafka
# 3.7 the TRANSACTIONAL_ID resource accepts Write/Describe (IdempotentWrite
# is not grantable via kafka-acls there); Write is the transactional op.
grant User:app Write Describe -- \
  --transactional-id "typekafka-" --resource-pattern-type prefixed

# --- User:ui: read-only browsing ---------------------------------------------
grant User:ui Describe -- \
  --cluster

grant User:ui Read Describe -- \
  --topic "*" --resource-pattern-type literal

grant User:ui Describe -- \
  --group "*" --resource-pattern-type literal

echo 'ACLs provisioned for app (least-privilege) and ui (read-only)'
