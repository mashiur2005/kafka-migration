#!/usr/bin/env bash
set -euo pipefail

KAFKA_STEP="${KAFKA_STEP:-1}"
KAFKA_CFG="${KAFKA_HOME}/config/kraft/server.properties"
TEMPLATE="/etc/kafka-config/step-${KAFKA_STEP}/${KAFKA_PROCESS_ROLES}.properties"

# ── Select and render server.properties from the correct step template ───────
if [ ! -f "${TEMPLATE}" ]; then
    echo "ERROR: config template not found: ${TEMPLATE}"
    exit 1
fi

envsubst < "${TEMPLATE}" > "${KAFKA_CFG}"
echo "Loaded config: ${TEMPLATE}"

# ── Format storage on first boot ─────────────────────────────────────────────
if [ ! -f "/var/kafka/data/meta.properties" ]; then
    echo "Formatting storage (cluster-id=${KAFKA_CLUSTER_ID})"
    "${KAFKA_HOME}/bin/kafka-storage.sh" format \
        -t "${KAFKA_CLUSTER_ID}" \
        -c "${KAFKA_CFG}"
fi

echo "Starting Kafka  node=${KAFKA_NODE_ID}  roles=${KAFKA_PROCESS_ROLES}  step=${KAFKA_STEP}"
exec "${KAFKA_HOME}/bin/kafka-server-start.sh" "${KAFKA_CFG}"
