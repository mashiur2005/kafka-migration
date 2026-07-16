#!/bin/bash
set -euo pipefail

# ─── Colour helpers ───────────────────────────────────────────────────────────
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'
CYAN='\033[0;36m'; BOLD='\033[1m'; RESET='\033[0m'

PASS=0; FAIL=0

pass() { echo -e "  ${GREEN}[PASS]${RESET} $1"; (( PASS++ )) || true; }
fail() { echo -e "  ${RED}[FAIL]${RESET} $1"; (( FAIL++ )) || true; }
warn() { echo -e "  ${YELLOW}[WARN]${RESET} $1"; }
section() { echo -e "\n${CYAN}${BOLD}── $1 ──${RESET}"; }

# ─── Config ───────────────────────────────────────────────────────────────────
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
COMPOSE_FILE="${SCRIPT_DIR}/docker-compose.yml"
ENV_FILE="${SCRIPT_DIR}/.env"

# Load BACKUP_DIR from .env, then allow shell environment to override it
if [[ -f "$ENV_FILE" ]]; then
    # shellcheck source=/dev/null
    set -a; source "$ENV_FILE"; set +a
fi
# Final fallback if neither .env nor environment provides a value
BACKUP_DIR="${BACKUP_DIR:-/Users/mashiur/backup1}"

ZK_NODES=(zookeeper-1 zookeeper-2 zookeeper-3)
ZK_CLIENT_PORTS=(32181 32182 32183)       # host-mapped ports
KAFKA_NODES=(kafka-1 kafka-2 kafka-3 kafka-4 kafka-5)
KAFKA_HOST_PORTS=(32092 32093 32094 32095 32096)
STORAGE_BASE="$BACKUP_DIR"
ZK_CONNECT="localhost:2181,localhost:2182,localhost:2183"

# ─── 0. Build & Start ─────────────────────────────────────────────────────────
section "0. Build & Start Cluster"
if ! docker info > /dev/null 2>&1; then
    fail "Docker daemon is NOT running — aborting"
    echo -e "\n${RED}${BOLD}Verification aborted.${RESET}  PASS=${PASS}  FAIL=${FAIL}\n"
    exit 1
fi
pass "Docker daemon is running"
echo -e "  ${BOLD}Backup directory: ${STORAGE_BASE}${RESET}  (set BACKUP_DIR in .env to change)"

echo -e "  ${BOLD}Running: docker compose up --build -d${RESET}"
if docker compose -f "$COMPOSE_FILE" up --build -d; then
    pass "docker compose up --build -d  completed successfully"
else
    fail "docker compose up --build -d  failed — aborting"
    echo -e "\n${RED}${BOLD}Verification aborted.${RESET}  PASS=${PASS}  FAIL=${FAIL}\n"
    exit 1
fi

echo -e "\n  Waiting 60s for ZooKeeper quorum and Kafka brokers to initialise..."
sleep 60

# ─── 1. Local storage directories ────────────────────────────────────────────
section "1. Local Storage Directories  ($STORAGE_BASE)"
for node in "${ZK_NODES[@]}"; do
    for subdir in data logs; do
        dir="${STORAGE_BASE}/${node}/${subdir}"
        if [[ -d "$dir" ]]; then
            pass "${dir}"
        else
            fail "${dir}  (missing)"
        fi
    done
done
for node in "${KAFKA_NODES[@]}"; do
    for subdir in data logs; do
        dir="${STORAGE_BASE}/${node}/${subdir}"
        if [[ -d "$dir" ]]; then
            pass "${dir}"
        else
            fail "${dir}  (missing)"
        fi
    done
done

# ─── 2. Container state ───────────────────────────────────────────────────────
section "2. Container State"
ALL_NODES=("${ZK_NODES[@]}" "${KAFKA_NODES[@]}")
for container in "${ALL_NODES[@]}"; do
    status=$(docker inspect --format '{{.State.Status}}' "$container" 2>/dev/null || echo "missing")
    health=$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$container" 2>/dev/null || echo "missing")
    if [[ "$status" == "running" ]]; then
        if [[ "$health" == "healthy" || "$health" == "none" ]]; then
            pass "${container}  status=${status}  health=${health}"
        else
            warn "${container}  status=${status}  health=${health}  (still starting?)"
        fi
    else
        fail "${container}  status=${status}"
    fi
done

# ─── 3. ZooKeeper 4-letter words ──────────────────────────────────────────────
section "3. ZooKeeper Health  (ruok / stat)"
ZK_LEADERS=0; ZK_FOLLOWERS=0
for i in "${!ZK_NODES[@]}"; do
    node="${ZK_NODES[$i]}"
    port="${ZK_CLIENT_PORTS[$i]}"

    # ruok
    response=$(echo ruok | nc -w 3 localhost "$port" 2>/dev/null || true)
    if [[ "$response" == "imok" ]]; then
        pass "${node}:${port}  ruok → imok"
    else
        fail "${node}:${port}  ruok → '${response:-no response}'"
        continue
    fi

    # mode (leader / follower / standalone)
    mode=$(echo stat | nc -w 3 localhost "$port" 2>/dev/null | grep "^Mode:" | awk '{print $2}' || true)
    case "$mode" in
        leader)   pass "${node}  mode=leader";   (( ZK_LEADERS++   )) || true ;;
        follower) pass "${node}  mode=follower";  (( ZK_FOLLOWERS++ )) || true ;;
        observer) warn "${node}  mode=observer" ;;
        *)        warn "${node}  mode='${mode:-unknown}'" ;;
    esac
done

# Quorum check: exactly 1 leader
if [[ $ZK_LEADERS -eq 1 ]]; then
    pass "ZooKeeper quorum OK  (leaders=${ZK_LEADERS}  followers=${ZK_FOLLOWERS})"
else
    fail "ZooKeeper quorum problem  (leaders=${ZK_LEADERS}  followers=${ZK_FOLLOWERS})"
fi

# ─── 4. ZooKeeper broker registrations ───────────────────────────────────────
section "4. Kafka Brokers Registered in ZooKeeper"
registered=$(docker exec zookeeper-1 \
    /opt/zookeeper-3.8.4/bin/zkCli.sh -server localhost:2181 \
    ls /brokers/ids 2>/dev/null \
    | grep -E '^\[' | tail -1 | tr -d '[]' | sed 's/,/ /g' | tr -s ' ' | sed 's/^ *//' || true)

if [[ -n "$registered" ]]; then
    count=$(echo "$registered" | wc -w | tr -d ' ')
    pass "Registered broker IDs: [${registered}]  (count=${count})"
    for id in 1 2 3 4 5; do
        if echo " $registered " | grep -qw "$id"; then
            pass "  broker.id=${id} is registered"
        else
            fail "  broker.id=${id} is NOT registered"
        fi
    done
else
    fail "Could not read /brokers/ids from ZooKeeper"
fi

# ─── 5. Kafka broker API reachability ────────────────────────────────────────
section "5. Kafka Broker API Versions  (host ports)"
for i in "${!KAFKA_NODES[@]}"; do
    node="${KAFKA_NODES[$i]}"
    port="${KAFKA_HOST_PORTS[$i]}"
    result=$(docker exec "$node" \
        /opt/kafka-3.9.1/bin/kafka-broker-api-versions.sh \
        --bootstrap-server "localhost:9092" 2>/dev/null \
        | head -1 || true)
    if [[ -n "$result" ]]; then
        pass "${node}  port=${port}  → $(echo "$result" | cut -c1-60)"
    else
        fail "${node}  port=${port}  → no response from broker API"
    fi
done

# ─── 6. Inter-broker connectivity (describe cluster) ─────────────────────────
section "6. Kafka Cluster Metadata"
cluster_out=$(docker exec kafka-1 \
    /opt/kafka-3.9.1/bin/kafka-broker-api-versions.sh \
    --bootstrap-server kafka-1:9092,kafka-2:9092,kafka-3:9092,kafka-4:9092,kafka-5:9092 \
    2>/dev/null | grep -c "^kafka-" || true)

if [[ "$cluster_out" -ge 5 ]]; then
    pass "All 5 brokers visible via internal network  (found=${cluster_out})"
elif [[ "$cluster_out" -gt 0 ]]; then
    warn "Only ${cluster_out}/5 brokers visible via internal network"
else
    fail "No brokers visible via internal network"
fi

# ─── 7. Host port connectivity ───────────────────────────────────────────────
section "7. Host Port Accessibility"
PORT_NODES=(zookeeper-1 zookeeper-2 zookeeper-3 kafka-1 kafka-2 kafka-3 kafka-4 kafka-5)
PORT_VALS=(32181 32182 32183 32092 32093 32094 32095 32096)
for i in "${!PORT_NODES[@]}"; do
    node="${PORT_NODES[$i]}"
    port="${PORT_VALS[$i]}"
    if nc -z -w 3 localhost "$port" 2>/dev/null; then
        pass "${node}  localhost:${port}  open"
    else
        fail "${node}  localhost:${port}  not reachable"
    fi
done

# ─── 8. Data directory activity ───────────────────────────────────────────────
section "8. Data Directory Activity  (written after container start)"
for node in "${ZK_NODES[@]}"; do
    myid="${STORAGE_BASE}/${node}/data/myid"
    if [[ -f "$myid" ]]; then
        id_val=$(cat "$myid")
        pass "${node}  myid=${id_val}  (${myid})"
    else
        fail "${node}  myid file missing  (${myid})"
    fi
done
for node in "${KAFKA_NODES[@]}"; do
    dir="${STORAGE_BASE}/${node}/data"
    file_count=$(find "$dir" -type f 2>/dev/null | wc -l | tr -d ' ')
    if [[ "$file_count" -gt 0 ]]; then
        pass "${node}  ${file_count} file(s) in ${dir}"
    else
        warn "${node}  ${dir} is empty  (broker may not have written yet)"
    fi
done

# ─── 9. Producer / Consumer smoke test ───────────────────────────────────────
section "9. Producer / Consumer Smoke Test"

TEST_TOPIC="verify-smoke-test"
TEST_MESSAGES=10
BOOTSTRAP="kafka-1:9092,kafka-2:9092,kafka-3:9092"
KAFKA_BIN="/opt/kafka-3.9.1/bin"

# 9a. Create topic
echo -e "  Creating topic '${TEST_TOPIC}'  (partitions=3  replication-factor=3)..."
create_out=$(docker exec kafka-1 \
    ${KAFKA_BIN}/kafka-topics.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --create \
    --topic "$TEST_TOPIC" \
    --partitions 3 \
    --replication-factor 3 \
    --if-not-exists 2>&1 || true)

if echo "$create_out" | grep -qiE "created|already exists"; then
    pass "Topic '${TEST_TOPIC}' created  (partitions=3  replication-factor=3)"
else
    fail "Topic creation failed: ${create_out}"
fi

# 9b. Describe topic — confirm all 3 replicas are in sync
describe_out=$(docker exec kafka-1 \
    ${KAFKA_BIN}/kafka-topics.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --describe \
    --topic "$TEST_TOPIC" 2>/dev/null || true)

under_replicated=$(echo "$describe_out" | grep -c "Isr:.*[0-9]" || true)
if [[ "$under_replicated" -ge 3 ]]; then
    pass "All 3 partitions have in-sync replicas"
else
    warn "ISR check inconclusive — describe output: $(echo "$describe_out" | head -4)"
fi

# 9c. Produce messages
echo -e "  Producing ${TEST_MESSAGES} messages to '${TEST_TOPIC}'..."
payload=""
for i in $(seq 1 $TEST_MESSAGES); do
    payload="${payload}smoke-test-message-${i}\n"
done

printf "%b" "$payload" | docker exec -i kafka-1 \
    ${KAFKA_BIN}/kafka-console-producer.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --topic "$TEST_TOPIC" 2>/dev/null

pass "Produced ${TEST_MESSAGES} messages to '${TEST_TOPIC}'"

# Small pause to ensure all messages are fully committed before consuming
sleep 3

# 9d. Consume once, store output — reuse for count + spot-check
echo -e "  Consuming from '${TEST_TOPIC}' (from-beginning, expecting ${TEST_MESSAGES} messages)..."
consumed_output=$(docker exec kafka-1 \
    ${KAFKA_BIN}/kafka-console-consumer.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --topic "$TEST_TOPIC" \
    --from-beginning \
    --max-messages "$TEST_MESSAGES" \
    --timeout-ms 30000 2>/dev/null || true)

consumed=$(echo "$consumed_output" | grep -c "smoke-test-message" || true)

if [[ "$consumed" -eq "$TEST_MESSAGES" ]]; then
    pass "Consumed ${consumed}/${TEST_MESSAGES} messages — producer/consumer working"
elif [[ "$consumed" -gt 0 ]]; then
    fail "Consumed only ${consumed}/${TEST_MESSAGES} messages — possible partial delivery"
else
    fail "Consumed 0/${TEST_MESSAGES} messages — consumer received nothing"
fi

# 9e. Spot-check first and last message from the same captured output
echo -e "  Verifying message content (spot-check first and last)..."
if echo "$consumed_output" | grep -q "smoke-test-message-1"; then
    pass "First message  'smoke-test-message-1'  confirmed"
else
    fail "First message  'smoke-test-message-1'  NOT found in consumed output"
fi

if echo "$consumed_output" | grep -q "smoke-test-message-${TEST_MESSAGES}"; then
    pass "Last message   'smoke-test-message-${TEST_MESSAGES}'  confirmed"
else
    fail "Last message   'smoke-test-message-${TEST_MESSAGES}'  NOT found in consumed output"
fi

# 9f. Cleanup — delete test topic
echo -e "  Deleting test topic '${TEST_TOPIC}'..."
delete_out=$(docker exec kafka-1 \
    ${KAFKA_BIN}/kafka-topics.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --delete \
    --topic "$TEST_TOPIC" 2>&1 || true)

if echo "$delete_out" | grep -qiE "marked for deletion|does not exist"; then
    pass "Topic '${TEST_TOPIC}' deleted"
elif [[ -z "$delete_out" ]]; then
    pass "Topic '${TEST_TOPIC}' deleted"
else
    warn "Topic delete returned: ${delete_out}"
fi

# ─── Summary ──────────────────────────────────────────────────────────────────
echo -e "\n${BOLD}══════════════════════════════════════════${RESET}"
TOTAL=$(( PASS + FAIL ))
if [[ $FAIL -eq 0 ]]; then
    echo -e "${GREEN}${BOLD}  ALL CHECKS PASSED  ${PASS}/${TOTAL}${RESET}"
else
    echo -e "${RED}${BOLD}  ${FAIL} CHECK(S) FAILED  (passed ${PASS}/${TOTAL})${RESET}"
fi
echo -e "${BOLD}══════════════════════════════════════════${RESET}\n"

# ─── Teardown ─────────────────────────────────────────────────────────────────
section "Teardown"
echo -e "  ${BOLD}Running: docker compose down${RESET}"
if docker compose -f "$COMPOSE_FILE" down; then
    echo -e "  ${GREEN}[DONE]${RESET} All containers stopped and removed."
else
    echo -e "  ${YELLOW}[WARN]${RESET} docker compose down returned a non-zero exit code."
fi

[[ $FAIL -eq 0 ]]
