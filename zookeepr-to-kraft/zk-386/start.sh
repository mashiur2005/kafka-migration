#!/bin/bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Ports are fixed in docker-compose.yml
# (case statement used instead of associative array for bash 3 compatibility on macOS)
zk_port() {
  case "$1" in
    zk1) echo 2181 ;;
    zk2) echo 2182 ;;
    zk3) echo 2183 ;;
  esac
}
MAX_RETRIES=30  # 30 x 2s = 60s timeout per node

start_node() {
  node="$1"
  port=$(zk_port "${node}")

  echo "Starting ${node}..."
  docker compose -f "${SCRIPT_DIR}/docker-compose.yml" up --build -d "${node}"

  echo -n "  Waiting for ${node} (localhost:${port}): "
  retries=0
  until echo ruok | nc -w 2 localhost "${port}" 2>/dev/null | grep -q imok; do
    retries=$((retries + 1))
    if [ "${retries}" -ge "${MAX_RETRIES}" ]; then
      echo " TIMEOUT"
      echo "ERROR: ${node} did not become ready within $((MAX_RETRIES * 2))s." >&2
      exit 1
    fi
    sleep 2
    echo -n "."
  done
  echo " ready"
}

start_node zk1
start_node zk2
start_node zk3

echo ""
echo "ZooKeeper cluster is up."
echo "  zk1 -> localhost:2181"
echo "  zk2 -> localhost:2182"
echo "  zk3 -> localhost:2183"
