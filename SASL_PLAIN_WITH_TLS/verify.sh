#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ENV_FILE="${SCRIPT_DIR}/.env"
BOOTSTRAP="broker1:9092"
BOOTSTRAP_CONTROLLER="controller1:9095"
TEST_TOPIC="verify-test-$$"
PASS=0
FAIL=0

green() { printf '\033[0;32m✅ %s\033[0m\n' "$*"; }
red()   { printf '\033[0;31m❌ %s\033[0m\n' "$*"; }
info()  { printf '\033[0;34m── %s\033[0m\n' "$*"; }

pass() { green "$1"; PASS=$((PASS + 1)); }
fail() { red   "$1"; FAIL=$((FAIL + 1)); }

# ── Switch to step-1 and restart cluster ─────────────────────────────────────
info "Switching to KAFKA_STEP=1 and restarting cluster..."
sed -i.bak "s/^KAFKA_STEP=.*/KAFKA_STEP=1/" "${ENV_FILE}" && rm -f "${ENV_FILE}.bak"

cd "${SCRIPT_DIR}"
docker compose down --volumes -t 10 2>&1 | grep -E "Removed|Stopped|error" || true
docker compose up --build -d 2>&1 | grep -E "Started|Created|Built|error" || true

info "Waiting for cluster to be ready..."
TIMEOUT=60
ELAPSED=0
until docker exec controller1 /opt/kafka/bin/kafka-metadata-quorum.sh \
    --bootstrap-controller "${BOOTSTRAP_CONTROLLER}" describe --status &>/dev/null; do
    if [[ ${ELAPSED} -ge ${TIMEOUT} ]]; then
        echo "Timed out waiting for cluster after ${TIMEOUT}s"; exit 1
    fi
    sleep 3; ELAPSED=$((ELAPSED + 3))
done
green "Cluster ready (${ELAPSED}s)"

# ── 1. All containers running ────────────────────────────────────────────────
info "Step 1: Container health"
for svc in controller1 controller2 controller3 broker1 broker2 broker3 broker4 broker5; do
    STATUS=$(docker inspect -f '{{.State.Running}}' "$svc" 2>/dev/null || echo "false")
    if [[ "$STATUS" == "true" ]]; then
        pass "$svc is running"
    else
        fail "$svc is NOT running"
    fi
done

# ── 2. KRaft quorum status ───────────────────────────────────────────────────
info "Step 2: KRaft quorum"
QUORUM=$(docker exec controller1 /opt/kafka/bin/kafka-metadata-quorum.sh \
    --bootstrap-controller "$BOOTSTRAP_CONTROLLER" describe --status 2>&1)
echo "$QUORUM"

if echo "$QUORUM" | grep -q "LeaderId:"; then
    pass "Quorum leader elected"
else
    fail "No quorum leader found"
fi

VOTER_COUNT=$(echo "$QUORUM" | grep -o '"id": [0-9]' | wc -l | tr -d ' ')
if [[ "$VOTER_COUNT" -ge 3 ]]; then
    pass "All 3 controller voters present"
else
    fail "Expected 3 voters, found $VOTER_COUNT"
fi

LAG=$(echo "$QUORUM" | awk '/MaxFollowerLag:/{print $2}')
if [[ "${LAG:-99}" -le 5 ]]; then
    pass "MaxFollowerLag=${LAG} (within acceptable threshold)"
else
    fail "MaxFollowerLag=${LAG} (excessive replication lag)"
fi

# ── 3. All 5 brokers registered ──────────────────────────────────────────────
info "Step 3: Broker registration"
BROKERS=$(docker exec broker1 /opt/kafka/bin/kafka-broker-api-versions.sh \
    --bootstrap-server "$BOOTSTRAP" 2>&1 | grep -c "^broker" || true)
if [[ "$BROKERS" -eq 5 ]]; then
    pass "All 5 brokers registered"
else
    fail "Expected 5 brokers, found $BROKERS"
fi

# ── 4. Topic creation with RF=2 ──────────────────────────────────────────────
info "Step 4: Topic create / describe"
docker exec broker1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --create --topic "$TEST_TOPIC" \
    --partitions 5 --replication-factor 2 &>/dev/null

DESCRIBE=$(docker exec broker1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --describe --topic "$TEST_TOPIC" 2>&1)
echo "$DESCRIBE"

PART_COUNT=$(echo "$DESCRIBE" | grep -c "Partition:" || true)

# ISR values are comma-separated (e.g. "8,4") — count commas+1 per partition
ISR_FULL=$(echo "$DESCRIBE" | grep "Partition:" | \
    grep -oE 'Isr: [0-9,]+' | \
    awk -F',' '{print NF}' | grep -c "^2$" || true)

if [[ "$PART_COUNT" -eq 5 ]] && [[ "$ISR_FULL" -eq 5 ]]; then
    pass "All 5 partitions have full ISR (RF=2)"
else
    fail "ISR not full — $ISR_FULL/5 partitions in sync"
fi

# ── 5. Produce and consume ───────────────────────────────────────────────────
info "Step 5: Produce → consume"
MSG="verify-$(date +%s)"
echo "$MSG" | docker exec -i broker1 /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --topic "$TEST_TOPIC" 2>/dev/null

CONSUMED=$(docker exec broker1 /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --topic "$TEST_TOPIC" \
    --from-beginning \
    --max-messages 1 \
    --timeout-ms 10000 2>/dev/null | head -1)

if [[ "$CONSUMED" == "$MSG" ]]; then
    pass "Produced and consumed message matches: '$CONSUMED'"
else
    fail "Message mismatch — sent: '$MSG', got: '$CONSUMED'"
fi

# ── Cleanup ──────────────────────────────────────────────────────────────────
docker exec broker1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --delete --topic "$TEST_TOPIC" &>/dev/null

# ── Summary ──────────────────────────────────────────────────────────────────
echo ""
echo "────────────────────────────────────"
printf "Result: %d passed, %d failed\n" "$PASS" "$FAIL"
echo "────────────────────────────────────"
[[ "$FAIL" -eq 0 ]]
