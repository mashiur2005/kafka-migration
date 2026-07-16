#!/usr/bin/env bash
# End-to-end verify for scala-clients: builds the Gradle project, then runs the
# Producer, Consumer, and Streams apps in a container on the cluster's docker
# network to confirm they work with the generated truststore/keystore against
# a live, already-running SASL_PLAIN+TLS cluster.
#
# Prerequisites (not managed by this script — see ../README.md):
#   - The main cluster is already up on KAFKA_STEP=2 or 3
#   - ../ssl/ca.{crt,key} and ../ssl/kafka.truststore.p12 already exist
#     (../scripts/generate-certs.sh has been run)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
JAR="${SCRIPT_DIR}/build/libs/kafka-sasl-ssl-clients-all.jar"
IMAGE="eclipse-temurin:17-jre"

RUN_ID="scala-verify-$$"
PRODUCER_TOPIC="${RUN_ID}"
STREAMS_IN_TOPIC="${RUN_ID}-streams-in"
STREAMS_OUT_TOPIC="${RUN_ID}-streams-out"
STREAMS_CONTAINER="${RUN_ID}-streams"
ADMIN_CFG="/tmp/${RUN_ID}-admin.properties"
MESSAGE_COUNT=5

PASS=0
FAIL=0

green() { printf '\033[0;32m✅ %s\033[0m\n' "$*"; }
red()   { printf '\033[0;31m❌ %s\033[0m\n' "$*"; }
info()  { printf '\033[0;34m── %s\033[0m\n' "$*"; }
pass()  { green "$1"; PASS=$((PASS + 1)); }
fail()  { red   "$1"; FAIL=$((FAIL + 1)); }

cleanup() {
    docker rm -f "${STREAMS_CONTAINER}" &>/dev/null || true
    for t in "${PRODUCER_TOPIC}" "${STREAMS_IN_TOPIC}" "${STREAMS_OUT_TOPIC}"; do
        docker exec broker1 /opt/kafka/bin/kafka-topics.sh \
            --bootstrap-server broker1:9093 --command-config "${ADMIN_CFG}" \
            --delete --topic "$t" &>/dev/null || true
    done
    docker exec broker1 rm -f "${ADMIN_CFG}" &>/dev/null || true
}
trap cleanup EXIT

cd "${SCRIPT_DIR}"

# ── Step 1: Cluster prerequisites ────────────────────────────────────────────
info "Step 1: Cluster prerequisites"
for svc in controller1 controller2 controller3 broker1 broker2 broker3 broker4 broker5; do
    STATUS=$(docker inspect -f '{{.State.Running}}' "$svc" 2>/dev/null || echo "false")
    if [[ "$STATUS" == "true" ]]; then
        pass "$svc is running"
    else
        fail "$svc is NOT running"
    fi
done

if [[ "$FAIL" -gt 0 ]]; then
    red "Cluster is not fully up — start it first (see ../README.md), then re-run."
    exit 1
fi

NETWORK=$(docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}' broker1)
info "Detected docker network: ${NETWORK}"

# ── Step 2: TLS material ─────────────────────────────────────────────────────
info "Step 2: TLS material"
if [[ -f "${PROJECT_DIR}/ssl/ca.crt" && -f "${PROJECT_DIR}/ssl/kafka.truststore.p12" ]]; then
    pass "Project CA + truststore present"
else
    fail "Project CA/truststore missing — run ../scripts/generate-certs.sh first"
    exit 1
fi

if [[ ! -f "${SCRIPT_DIR}/ssl/kafka-client.keystore.p12" || ! -f "${SCRIPT_DIR}/ssl/kafka.truststore.p12" ]]; then
    info "Client cert not found — generating..."
    "${SCRIPT_DIR}/generate-client-cert.sh"
fi

if [[ -f "${SCRIPT_DIR}/ssl/kafka-client.keystore.p12" && -f "${SCRIPT_DIR}/ssl/kafka.truststore.p12" ]]; then
    pass "Client keystore + truststore present"
else
    fail "Client keystore/truststore missing after generation attempt"
    exit 1
fi

# ── Step 3: Gradle build ─────────────────────────────────────────────────────
info "Step 3: Gradle build"
if "${SCRIPT_DIR}/gradlew" build -q; then
    pass "gradlew build succeeded"
else
    fail "gradlew build failed"
    exit 1
fi

if [[ -f "$JAR" ]]; then
    pass "Fat jar present: $(basename "$JAR")"
else
    fail "Fat jar not found after build"
    exit 1
fi

# ── Admin client config inside broker1 (used for topic cleanup) ─────────────
docker exec broker1 bash -c "cat > ${ADMIN_CFG} <<'EOF'
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username=\"admin\" password=\"admin-secret\";
ssl.truststore.type=PKCS12
ssl.truststore.location=/etc/kafka/ssl/kafka.truststore.p12
ssl.truststore.password=kafka123
EOF"

# ── Step 4: Producer ─────────────────────────────────────────────────────────
info "Step 4: Producer"
PRODUCE_OUT=$(docker run --rm --network "${NETWORK}" -v "${SCRIPT_DIR}:/app" -w /app \
    -e TOPIC="${PRODUCER_TOPIC}" -e MESSAGE_COUNT="${MESSAGE_COUNT}" \
    "${IMAGE}" java -cp build/libs/kafka-sasl-ssl-clients-all.jar kafkassl.ProducerApp 2>&1) || true
echo "$PRODUCE_OUT"

SENT_COUNT=$(echo "$PRODUCE_OUT" | grep -c "^\[ProducerApp\] sent" || true)
if [[ "$SENT_COUNT" -eq "$MESSAGE_COUNT" ]]; then
    pass "Producer sent $SENT_COUNT/$MESSAGE_COUNT messages over SASL_SSL (+ client cert)"
else
    fail "Producer sent $SENT_COUNT/$MESSAGE_COUNT messages"
fi

# ── Step 5: Consumer ─────────────────────────────────────────────────────────
info "Step 5: Consumer"
CONSUME_OUT=$(docker run --rm --network "${NETWORK}" -v "${SCRIPT_DIR}:/app" -w /app \
    -e TOPIC="${PRODUCER_TOPIC}" -e MAX_MESSAGES="${MESSAGE_COUNT}" -e TIMEOUT_MS=20000 \
    "${IMAGE}" java -cp build/libs/kafka-sasl-ssl-clients-all.jar kafkassl.ConsumerApp 2>&1) || true
echo "$CONSUME_OUT"

RECEIVED_COUNT=$(echo "$CONSUME_OUT" | grep -c "^\[ConsumerApp\] received" || true)
if [[ "$RECEIVED_COUNT" -eq "$MESSAGE_COUNT" ]]; then
    pass "Consumer received $RECEIVED_COUNT/$MESSAGE_COUNT messages over SASL_SSL (+ client cert)"
else
    fail "Consumer received $RECEIVED_COUNT/$MESSAGE_COUNT messages"
fi

# ── Step 6: Kafka Streams (uppercase transform) ─────────────────────────────
info "Step 6: Kafka Streams"

# Kafka Streams throws MissingSourceTopicException and shuts down immediately
# if its source topic doesn't exist yet at rebalance time — unlike a plain
# consumer, it does not wait around for auto-creation. Pre-create both topics.
docker exec broker1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server broker1:9093 --command-config "${ADMIN_CFG}" \
    --create --topic "${STREAMS_IN_TOPIC}" --partitions 1 --replication-factor 2 &>/dev/null
docker exec broker1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server broker1:9093 --command-config "${ADMIN_CFG}" \
    --create --topic "${STREAMS_OUT_TOPIC}" --partitions 1 --replication-factor 2 &>/dev/null

docker run -d --network "${NETWORK}" --name "${STREAMS_CONTAINER}" \
    -v "${SCRIPT_DIR}:/app" -w /app \
    -e INPUT_TOPIC="${STREAMS_IN_TOPIC}" -e OUTPUT_TOPIC="${STREAMS_OUT_TOPIC}" \
    -e APPLICATION_ID="${RUN_ID}-streams-app" \
    "${IMAGE}" java -cp build/libs/kafka-sasl-ssl-clients-all.jar kafkassl.StreamsApp >/dev/null

STREAMS_READY=0
for _ in $(seq 1 30); do
    if docker logs "${STREAMS_CONTAINER}" 2>&1 | grep -q "state:.*-> RUNNING"; then
        STREAMS_READY=1
        break
    fi
    sleep 1
done

if [[ "$STREAMS_READY" -eq 1 ]]; then
    pass "Streams app reached RUNNING state"
else
    fail "Streams app did not reach RUNNING state within 30s"
    docker logs "${STREAMS_CONTAINER}" 2>&1 | tail -20
fi

STREAM_PRODUCE_OUT=$(docker run --rm --network "${NETWORK}" -v "${SCRIPT_DIR}:/app" -w /app \
    -e TOPIC="${STREAMS_IN_TOPIC}" -e MESSAGE_COUNT=1 \
    "${IMAGE}" java -cp build/libs/kafka-sasl-ssl-clients-all.jar kafkassl.ProducerApp 2>&1) || true
echo "$STREAM_PRODUCE_OUT"

SENT_VALUE=$(echo "$STREAM_PRODUCE_OUT" | grep "^\[ProducerApp\] sent" | sed -E 's/.*value=([^ ]+).*/\1/')
EXPECTED_UPPER=$(echo "$SENT_VALUE" | tr '[:lower:]' '[:upper:]')

# Retry a couple of times — streams needs to notice the new input topic,
# rebalance onto it, and process the record before the output is visible.
STREAM_CONSUMED=""
for attempt in 1 2; do
    STREAM_CONSUME_OUT=$(docker run --rm --network "${NETWORK}" -v "${SCRIPT_DIR}:/app" -w /app \
        -e TOPIC="${STREAMS_OUT_TOPIC}" -e MAX_MESSAGES=1 -e TIMEOUT_MS=20000 \
        "${IMAGE}" java -cp build/libs/kafka-sasl-ssl-clients-all.jar kafkassl.ConsumerApp 2>&1) || true
    STREAM_CONSUMED=$(echo "$STREAM_CONSUME_OUT" | grep "^\[ConsumerApp\] received" | sed -E 's/.*value=([^ ]+).*/\1/')
    [[ "$STREAM_CONSUMED" == "$EXPECTED_UPPER" ]] && break
done
echo "$STREAM_CONSUME_OUT"

if [[ -n "$SENT_VALUE" && "$STREAM_CONSUMED" == "$EXPECTED_UPPER" ]]; then
    pass "Streams uppercased '${SENT_VALUE}' -> '${STREAM_CONSUMED}'"
else
    fail "Streams output mismatch — expected '${EXPECTED_UPPER}', got '${STREAM_CONSUMED:-<empty>}'"
fi

# ── Summary ───────────────────────────────────────────────────────────────────
echo ""
echo "────────────────────────────────────"
printf "Result: %d passed, %d failed\n" "$PASS" "$FAIL"
echo "────────────────────────────────────"
[[ "$FAIL" -eq 0 ]]
