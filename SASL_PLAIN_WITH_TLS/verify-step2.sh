#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ENV_FILE="${SCRIPT_DIR}/.env"
BOOTSTRAP="broker1:9093"
BOOTSTRAP_CONTROLLER="controller1:9095"
TEST_TOPIC="verify-step2-$$"
CLIENT_CFG="/tmp/client-sasl-ssl.properties"
CLIENT_USER_CFG="/tmp/client-user-sasl-ssl.properties"
ACL_TOPIC="acl-verify-$$"
PASS=0
FAIL=0

green() { printf '\033[0;32m✅ %s\033[0m\n' "$*"; }
red()   { printf '\033[0;31m❌ %s\033[0m\n' "$*"; }
info()  { printf '\033[0;34m── %s\033[0m\n' "$*"; }

pass() { green "$1"; PASS=$((PASS + 1)); }
fail() { red   "$1"; FAIL=$((FAIL + 1)); }

# ── Phase 1: start cluster with KAFKA_STEP=2 (no authorizer on controllers) ───
# StandardAuthorizer deadlocks pure controllers on a fresh cluster: authorize()
# throws AuthorizerNotReadyException before the Raft quorum can form (chicken-
# and-egg). Fix: boot with step-2 (no authorizer), let the Raft log be written,
# then restart controllers with step-3. On restart they load committed entries
# from local disk, loadingComplete becomes true before any VOTE arrives.
info "Phase 1: starting cluster with KAFKA_STEP=2 (controllers without authorizer)..."
sed -i.bak "s/^KAFKA_STEP=.*/KAFKA_STEP=2/" "${ENV_FILE}" && rm -f "${ENV_FILE}.bak"

cd "${SCRIPT_DIR}"
docker compose down --volumes -t 10 2>&1 | grep -E "Removed|Stopped|error" || true
docker compose up --build -d 2>&1 | grep -E "Started|Created|Built|error" || true

info "Waiting for cluster to be ready (phase 1)..."
TIMEOUT=60
ELAPSED=0
until docker exec controller1 /opt/kafka/bin/kafka-metadata-quorum.sh \
    --bootstrap-controller "${BOOTSTRAP_CONTROLLER}" describe --status &>/dev/null; do
    if [[ ${ELAPSED} -ge ${TIMEOUT} ]]; then
        echo "Timed out waiting for cluster after ${TIMEOUT}s"; exit 1
    fi
    sleep 3; ELAPSED=$((ELAPSED + 3))
done
green "Phase 1 cluster ready (${ELAPSED}s)"

# ── Phase 2: switch controllers to KAFKA_STEP=3 (with StandardAuthorizer) ─────
info "Phase 2: restarting controllers with KAFKA_STEP=3 (StandardAuthorizer enabled)..."
sed -i.bak "s/^KAFKA_STEP=.*/KAFKA_STEP=3/" "${ENV_FILE}" && rm -f "${ENV_FILE}.bak"
docker compose up -d --no-deps controller1 controller2 controller3 \
    2>&1 | grep -E "Started|Created|Recreated|error" || true

info "Waiting for quorum to reform after controller restart..."
TIMEOUT=60
ELAPSED=0
until docker exec controller1 /opt/kafka/bin/kafka-metadata-quorum.sh \
    --bootstrap-controller "${BOOTSTRAP_CONTROLLER}" describe --status &>/dev/null; do
    if [[ ${ELAPSED} -ge ${TIMEOUT} ]]; then
        echo "Timed out waiting for quorum after ${TIMEOUT}s"; exit 1
    fi
    sleep 3; ELAPSED=$((ELAPSED + 3))
done

# Wait for all 5 brokers to reconnect to the new controllers (appear as quorum observers)
TIMEOUT=30
ELAPSED=0
until docker exec controller1 /opt/kafka/bin/kafka-metadata-quorum.sh \
    --bootstrap-controller "${BOOTSTRAP_CONTROLLER}" describe --status 2>/dev/null | \
    grep -q '"id": 8'; do
    if [[ ${ELAPSED} -ge ${TIMEOUT} ]]; then break; fi
    sleep 2; ELAPSED=$((ELAPSED + 2))
done
green "Phase 2 cluster ready — controllers running with StandardAuthorizer"

SASL_USER="${KAFKA_SASL_INTER_BROKER_USER:-admin}"
SASL_PASS="${KAFKA_SASL_INTER_BROKER_PASSWORD:-admin-secret}"
SSL_TS_PASS="${KAFKA_SSL_TRUSTSTORE_PASSWORD:-kafka123}"
ACL_TEST_USER="${KAFKA_SASL_ACL_TEST_USER:-client}"
ACL_TEST_PASS="${KAFKA_SASL_ACL_TEST_PASSWORD:-client-secret}"

# ── Write client properties inside broker1 ───────────────────────────────────
docker exec broker1 bash -c "cat > ${CLIENT_CFG} <<'EOF'
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username=\"${SASL_USER}\" password=\"${SASL_PASS}\";
ssl.truststore.type=PKCS12
ssl.truststore.location=/etc/kafka/ssl/kafka.truststore.p12
ssl.truststore.password=${SSL_TS_PASS}
ssl.endpoint.identification.algorithm=
EOF"

docker exec broker1 bash -c "cat > ${CLIENT_USER_CFG} <<'EOF'
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username=\"${ACL_TEST_USER}\" password=\"${ACL_TEST_PASS}\";
ssl.truststore.type=PKCS12
ssl.truststore.location=/etc/kafka/ssl/kafka.truststore.p12
ssl.truststore.password=${SSL_TS_PASS}
ssl.endpoint.identification.algorithm=
EOF"

# After Phase 2 controller restart, brokers detect the new active controller a few seconds
# later and briefly set StandardAuthorizer.loadingComplete=false while reloading metadata.
# During that ~1-2s window, SASL connections throw AuthorizerNotReadyException. Requiring
# 3 consecutive successful checks (2s apart) ensures we're past the loading cycle.
info "Waiting for all 5 brokers to be stable (SASL_SSL + auth sync after controller restart)..."
PROBE_ELAPSED=0
CONSECUTIVE=0
until [[ ${CONSECUTIVE} -ge 3 ]]; do
    COUNT=$(docker exec broker1 /opt/kafka/bin/kafka-broker-api-versions.sh \
        --bootstrap-server "$BOOTSTRAP" \
        --command-config "${CLIENT_CFG}" 2>/dev/null | grep -c "^broker" 2>/dev/null || echo 0)
    if [[ "$COUNT" -eq 5 ]]; then
        CONSECUTIVE=$((CONSECUTIVE + 1))
    else
        CONSECUTIVE=0
    fi
    if [[ ${PROBE_ELAPSED} -ge 60 ]]; then
        echo "Brokers not stable after 60s"; exit 1
    fi
    sleep 2; PROBE_ELAPSED=$((PROBE_ELAPSED + 2))
done
green "All 5 brokers stable for 3 consecutive checks (${PROBE_ELAPSED}s)"

# ApiVersions bypasses the authorizer — consumer group operations (FindCoordinator,
# JoinGroup) do not. Wait until kafka-consumer-groups.sh --list succeeds to confirm
# the authorizer is fully ready for the group coordinator path too.
info "Waiting for consumer group coordinator path to be ready..."
CG_ELAPSED=0
until docker exec broker1 /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --command-config "${CLIENT_CFG}" \
    --list &>/dev/null; do
    if [[ ${CG_ELAPSED} -ge 30 ]]; then
        echo "Consumer group coordinator not ready after 30s — continuing anyway"
        break
    fi
    sleep 2; CG_ELAPSED=$((CG_ELAPSED + 2))
done
green "Consumer group coordinator ready (${CG_ELAPSED}s)"

# ── 1. All containers running ─────────────────────────────────────────────────
info "Step 1: Container health"
for svc in controller1 controller2 controller3 broker1 broker2 broker3 broker4 broker5; do
    STATUS=$(docker inspect -f '{{.State.Running}}' "$svc" 2>/dev/null || echo "false")
    if [[ "$STATUS" == "true" ]]; then
        pass "$svc is running"
    else
        fail "$svc is NOT running"
    fi
done

# ── 2. Confirm step-2 config loaded ──────────────────────────────────────────
info "Step 2: Config validation"
BROKER_PROTO=$(docker exec broker1 grep "^listener.security.protocol.map" \
    /opt/kafka/config/kraft/server.properties 2>&1)
echo "  broker1 → ${BROKER_PROTO}"
if echo "$BROKER_PROTO" | grep -q "SASL_SSL:SASL_SSL"; then
    pass "Broker loaded SASL_SSL protocol map (step-2 template)"
else
    fail "Broker did not load SASL_SSL config — is KAFKA_STEP=2 set?"
fi

BROKER_SASL=$(docker exec broker1 grep "^sasl.enabled.mechanisms" \
    /opt/kafka/config/kraft/server.properties 2>&1)
echo "  broker1 → ${BROKER_SASL}"
if echo "$BROKER_SASL" | grep -q "PLAIN"; then
    pass "SASL mechanism=PLAIN confirmed"
else
    fail "SASL mechanism PLAIN not found in broker config"
fi

JAAS_PROP_SET=$(docker exec broker1 grep -qc "^listener.name.sasl_ssl.plain.sasl.jaas.config=" \
    /opt/kafka/config/kraft/server.properties && echo "yes" || echo "no")
if [[ "$JAAS_PROP_SET" == "yes" ]]; then
    pass "listener.name.sasl_ssl.plain.sasl.jaas.config set on broker"
else
    fail "listener.name.sasl_ssl.plain.sasl.jaas.config missing on broker"
fi

# ── 3. KRaft quorum status ────────────────────────────────────────────────────
info "Step 3: KRaft quorum"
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

# ── 4. All 5 brokers registered (via SASL_SSL) ───────────────────────────────
info "Step 4: Broker registration"
BROKERS=$(docker exec broker1 /opt/kafka/bin/kafka-broker-api-versions.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --command-config "${CLIENT_CFG}" 2>&1 | grep -c "^broker" || true)
if [[ "$BROKERS" -eq 5 ]]; then
    pass "All 5 brokers registered (connected via SASL_SSL)"
else
    fail "Expected 5 brokers, found $BROKERS"
fi

# ── 5. Topic creation with RF=2 ──────────────────────────────────────────────
info "Step 5: Topic create / describe"
docker exec broker1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --command-config "${CLIENT_CFG}" \
    --create --topic "$TEST_TOPIC" \
    --partitions 5 --replication-factor 2

# Metadata propagation after create can take 1-2s; retry describe until partitions are visible
DESCRIBE=""
DESCRIBE_ATTEMPTS=0
until echo "$DESCRIBE" | grep -q "Partition:" || [[ $DESCRIBE_ATTEMPTS -ge 10 ]]; do
    [[ $DESCRIBE_ATTEMPTS -gt 0 ]] && sleep 1
    DESCRIBE=$(docker exec broker1 /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server "$BOOTSTRAP" \
        --command-config "${CLIENT_CFG}" \
        --describe --topic "$TEST_TOPIC" 2>&1) || true
    DESCRIBE_ATTEMPTS=$((DESCRIBE_ATTEMPTS + 1))
done
echo "$DESCRIBE"

PART_COUNT=$(echo "$DESCRIBE" | grep -c "Partition:" || true)
ISR_FULL=$(echo "$DESCRIBE" | grep "Partition:" | \
    grep -oE 'Isr: [0-9,]+' | \
    awk -F',' '{print NF}' | grep -c "^2$" || true)

if [[ "$PART_COUNT" -eq 5 ]] && [[ "$ISR_FULL" -eq 5 ]]; then
    pass "All 5 partitions have full ISR (RF=2)"
else
    fail "ISR not full — $ISR_FULL/5 partitions in sync"
fi

# ── 6. Produce and consume via SASL_SSL ──────────────────────────────────────
info "Step 6: Produce → consume (SASL_SSL)"
MSG="verify-step2-$(date +%s)"

# Retry the whole produce+consume cycle, not just the consume — a freshly-created
# topic's partition leader can briefly be unreachable right after create (e.g. a
# replica broker still finishing SASL_SSL listener setup), which shrinks the ISR
# below min.insync.replicas and fails the produce with NOT_ENOUGH_REPLICAS. If only
# the consume were retried, a failed produce would be silently lost forever.
CONSUMED=""
PRODUCE_ERR=""
PRODUCE_CONSUME_ATTEMPT=0
until [[ "$CONSUMED" == "$MSG" ]] || [[ $PRODUCE_CONSUME_ATTEMPT -ge 5 ]]; do
    [[ $PRODUCE_CONSUME_ATTEMPT -gt 0 ]] && sleep 2
    PRODUCE_ERR=$(echo "$MSG" | docker exec -i broker1 /opt/kafka/bin/kafka-console-producer.sh \
        --bootstrap-server "$BOOTSTRAP" \
        --producer.config "${CLIENT_CFG}" \
        --topic "$TEST_TOPIC" 2>&1 >/dev/null) || true
    if [[ -n "$PRODUCE_ERR" ]]; then
        echo "  producer stderr: ${PRODUCE_ERR}"
    fi

    # head -1 sends SIGPIPE → consumer exits 141; || true prevents set -e from killing the script
    CONSUMED=$(docker exec broker1 /opt/kafka/bin/kafka-console-consumer.sh \
        --bootstrap-server "$BOOTSTRAP" \
        --consumer.config "${CLIENT_CFG}" \
        --topic "$TEST_TOPIC" \
        --from-beginning \
        --max-messages 1 \
        --timeout-ms 8000 2>/dev/null | head -1) || true
    PRODUCE_CONSUME_ATTEMPT=$((PRODUCE_CONSUME_ATTEMPT + 1))
done

if [[ "$CONSUMED" == "$MSG" ]]; then
    pass "Produced and consumed message matches: '${CONSUMED}'"
else
    fail "Message mismatch — sent: '${MSG}', got: '${CONSUMED:-<empty>}'"
    echo "  (producer stderr was: ${PRODUCE_ERR:-<none>})"
fi

# ── 7. ACL enforcement ───────────────────────────────────────────────────────
info "Step 7: ACL enforcement"

# Verify StandardAuthorizer is configured
ACL_AUTHORIZER=$(docker exec broker1 grep "^authorizer.class.name" \
    /opt/kafka/config/kraft/server.properties 2>&1)
echo "  broker1 → ${ACL_AUTHORIZER}"
if echo "$ACL_AUTHORIZER" | grep -q "StandardAuthorizer"; then
    pass "ACL authorizer (StandardAuthorizer) enabled in broker config"
else
    fail "ACL authorizer not configured in broker"
fi

# Create a topic as admin to test ACL against
docker exec broker1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --command-config "${CLIENT_CFG}" \
    --create --topic "$ACL_TOPIC" \
    --partitions 1 --replication-factor 2 &>/dev/null

# Metadata propagation after create can take 1-2s; wait until the topic is visible
# so the deny test below hits an authorization error, not a "topic not found" race.
ACL_TOPIC_ATTEMPTS=0
until docker exec broker1 /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server "$BOOTSTRAP" \
        --command-config "${CLIENT_CFG}" \
        --describe --topic "$ACL_TOPIC" 2>/dev/null | grep -q "Partition:" \
    || [[ $ACL_TOPIC_ATTEMPTS -ge 10 ]]; do
    sleep 1; ACL_TOPIC_ATTEMPTS=$((ACL_TOPIC_ATTEMPTS + 1))
done

# Test that client user is denied without any ACL
ACL_DENY=$(echo "denied-msg" | docker exec -i broker1 \
    /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --producer.config "${CLIENT_USER_CFG}" \
    --topic "$ACL_TOPIC" \
    --producer-property acks=all \
    --producer-property delivery.timeout.ms=6000 \
    2>&1 || true)
if echo "$ACL_DENY" | grep -qiE "TopicAuthorizationException|TOPIC_AUTHORIZATION_FAILED|not authorized|authorization"; then
    pass "ACL enforced: '${ACL_TEST_USER}' denied produce without ACL"
else
    fail "ACL not enforced — output: $(echo "$ACL_DENY" | tail -2)"
fi

# Grant produce + consume ACLs to the client user
docker exec broker1 /opt/kafka/bin/kafka-acls.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --command-config "${CLIENT_CFG}" \
    --add --allow-principal "User:${ACL_TEST_USER}" \
    --operation Write --topic "$ACL_TOPIC" &>/dev/null
docker exec broker1 /opt/kafka/bin/kafka-acls.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --command-config "${CLIENT_CFG}" \
    --add --allow-principal "User:${ACL_TEST_USER}" \
    --operation Describe --topic "$ACL_TOPIC" &>/dev/null
docker exec broker1 /opt/kafka/bin/kafka-acls.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --command-config "${CLIENT_CFG}" \
    --add --allow-principal "User:${ACL_TEST_USER}" \
    --operation Read --topic "$ACL_TOPIC" &>/dev/null
docker exec broker1 /opt/kafka/bin/kafka-acls.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --command-config "${CLIENT_CFG}" \
    --add --allow-principal "User:${ACL_TEST_USER}" \
    --operation Read --group "*" &>/dev/null

# Produce and consume as client user after ACL grant. ACL propagation across the
# 3 controllers + 5 brokers can occasionally take longer than a couple of seconds;
# retry instead of relying on a single fixed sleep (same class of race as the
# metadata-propagation retries above).
ACL_MSG="acl-verify-$(date +%s)"
ACL_CONSUMED=""
ACL_PRODUCE_ERR=""
ACL_ATTEMPT=0
until [[ "$ACL_CONSUMED" == "$ACL_MSG" ]] || [[ $ACL_ATTEMPT -ge 6 ]]; do
    sleep 2
    ACL_PRODUCE_ERR=$(echo "$ACL_MSG" | docker exec -i broker1 /opt/kafka/bin/kafka-console-producer.sh \
        --bootstrap-server "$BOOTSTRAP" \
        --producer.config "${CLIENT_USER_CFG}" \
        --topic "$ACL_TOPIC" 2>&1 >/dev/null) || true

    ACL_CONSUMED=$(docker exec broker1 /opt/kafka/bin/kafka-console-consumer.sh \
        --bootstrap-server "$BOOTSTRAP" \
        --consumer.config "${CLIENT_USER_CFG}" \
        --topic "$ACL_TOPIC" \
        --from-beginning \
        --max-messages 1 \
        --timeout-ms 8000 2>/dev/null | head -1) || true
    ACL_ATTEMPT=$((ACL_ATTEMPT + 1))
done

if [[ "$ACL_CONSUMED" == "$ACL_MSG" ]]; then
    pass "ACL enforced: '${ACL_TEST_USER}' produce/consume allowed after ACL grant"
else
    fail "ACL produce/consume failed — expected '${ACL_MSG}', got '${ACL_CONSUMED:-<empty>}'"
    echo "  (producer stderr was: ${ACL_PRODUCE_ERR:-<none>})"
fi

# ── Cleanup ───────────────────────────────────────────────────────────────────
docker exec broker1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --command-config "${CLIENT_CFG}" \
    --delete --topic "$ACL_TOPIC" &>/dev/null
docker exec broker1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --command-config "${CLIENT_CFG}" \
    --delete --topic "$TEST_TOPIC" &>/dev/null
docker exec broker1 rm -f "${CLIENT_CFG}" "${CLIENT_USER_CFG}"

# Restore KAFKA_STEP=2 so the .env reflects the canonical step-2 state
sed -i.bak "s/^KAFKA_STEP=.*/KAFKA_STEP=2/" "${ENV_FILE}" && rm -f "${ENV_FILE}.bak"

# ── Summary ───────────────────────────────────────────────────────────────────
echo ""
echo "────────────────────────────────────"
printf "Result: %d passed, %d failed\n" "$PASS" "$FAIL"
echo "────────────────────────────────────"
[[ "$FAIL" -eq 0 ]]
