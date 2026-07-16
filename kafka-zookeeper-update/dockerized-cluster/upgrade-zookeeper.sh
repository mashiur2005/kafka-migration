#!/bin/bash
# Rolling upgrade of ZooKeeper ensemble: 3.5.8 → 3.8.4
# Upgrades one node at a time, waiting for it to rejoin the quorum before
# moving to the next. The ensemble remains available throughout (2-of-3 quorum).
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# ── helpers ──────────────────────────────────────────────────────────────────

update_env() {
  local key=$1 value=$2
  if grep -q "^${key}=" .env; then
    # macOS-compatible sed (no -i without backup suffix on BSD sed)
    sed -i.bak "s|^${key}=.*|${key}=${value}|" .env && rm -f .env.bak
  else
    echo "${key}=${value}" >> .env
  fi
}

wait_for_healthy() {
  local container=$1
  local max_wait=90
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

# ── main ─────────────────────────────────────────────────────────────────────

echo "======================================================================"
echo " Rolling ZooKeeper upgrade: 3.5.8 → 3.8.4"
echo " Upgrading one node at a time. Quorum is maintained throughout."
echo "======================================================================"
echo ""

for i in 1 2 3; do
  echo "─────────────────────────────────────────────"
  echo " Upgrading zookeeper${i} to 3.8.4"
  echo "─────────────────────────────────────────────"

  update_env "ZK${i}_IMAGE" "kafka-sim/zookeeper:3.8.4"

  # --force-recreate ensures the container is replaced even if compose
  # considers it up-to-date (image digest changed but name is the same tag).
  docker compose up -d --no-deps --force-recreate "zookeeper${i}"

  wait_for_healthy "zookeeper${i}"
  echo "  zookeeper${i} upgraded successfully."
  echo ""

  # Brief pause so the re-elected leader settles before touching the next node.
  sleep 5
done

echo "======================================================================"
echo " ZooKeeper upgrade complete. All nodes now running 3.8.4."
echo " Verify with: echo ruok | nc localhost 2181"
echo "======================================================================"
