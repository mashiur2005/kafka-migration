#!/bin/bash
# Rolling upgrade of Kafka brokers: 2.5.0 → 3.9.1
#
# Phase 1 – Replace each broker's image one at a time.
#   New 3.9.1 brokers start with inter.broker.protocol.version=2.5 so they
#   can communicate with the remaining 2.5.0 brokers during the transition.
#
# Phase 2 – Once ALL brokers are on 3.9.1, do a second rolling restart to
#   clear inter.broker.protocol.version (defaults to 3.9) and unlock new
#   protocol features.
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# ── helpers ──────────────────────────────────────────────────────────────────

update_env() {
  local key=$1 value=$2
  if grep -q "^${key}=" .env; then
    sed -i.bak "s|^${key}=.*|${key}=${value}|" .env && rm -f .env.bak
  else
    echo "${key}=${value}" >> .env
  fi
}

wait_for_healthy() {
  local container=$1
  local max_wait=120
  local elapsed=0
  echo "  Waiting for ${container} to pass health check..."
  while [ $elapsed -lt $max_wait ]; do
    status=$(docker inspect --format='{{.State.Health.Status}}' "$container" 2>/dev/null || echo "missing")
    if [ "$status" = "healthy" ]; then
      echo "  ${container} is healthy."
      return 0
    fi
    printf "  [%ds] status=%s\n" "$elapsed" "$status"
    sleep 5
    elapsed=$((elapsed + 5))
  done
  echo "ERROR: ${container} did not become healthy within ${max_wait}s"
  return 1
}

# ── Phase 1: rolling image upgrade ───────────────────────────────────────────

echo "======================================================================"
echo " Kafka rolling upgrade — Phase 1: image swap (2.5.0 → 3.9.1)"
echo " inter.broker.protocol.version pinned to 2.5 during this phase."
echo "======================================================================"
echo ""

for i in 1 2 3 4 5; do
  echo "─────────────────────────────────────────────"
  echo " Upgrading kafka${i} to 3.9.1 (protocol: 2.5)"
  echo "─────────────────────────────────────────────"

  update_env "KAFKA${i}_IMAGE"            "kafka-sim/kafka:3.9.1"
  update_env "KAFKA${i}_PROTOCOL_VERSION" "2.5"

  docker compose up -d --no-deps --force-recreate "kafka${i}"

  wait_for_healthy "kafka${i}"
  echo "  kafka${i} upgraded to 3.9.1 (protocol version still 2.5)."
  echo ""

  # Allow the partition leaders to rebalance before the next broker restarts.
  sleep 10
done

echo "======================================================================"
echo " Phase 1 complete. All brokers now running 3.9.1."
echo " Starting Phase 2: bumping inter.broker.protocol.version to 3.9."
echo "======================================================================"
echo ""

# ── Phase 2: protocol version bump ───────────────────────────────────────────

for i in 1 2 3 4 5; do
  echo "─────────────────────────────────────────────"
  echo " Updating kafka${i}: clearing protocol version pin"
  echo "─────────────────────────────────────────────"

  # Empty string → entrypoint skips the setting → Kafka defaults to 3.9
  update_env "KAFKA${i}_PROTOCOL_VERSION" ""

  docker compose up -d --no-deps --force-recreate "kafka${i}"

  wait_for_healthy "kafka${i}"
  echo "  kafka${i} restarted with inter.broker.protocol.version=3.9 (default)."
  echo ""

  sleep 10
done

echo "======================================================================"
echo " Kafka upgrade complete. All brokers now running 3.9.1 @ protocol 3.9."
echo " Verify broker list:"
echo "   docker exec kafka1 kafka-broker-api-versions.sh \\"
echo "     --bootstrap-server kafka1:9092"
echo "======================================================================"
