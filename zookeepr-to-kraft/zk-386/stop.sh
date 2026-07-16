#!/bin/bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

stop_node() {
  node="$1"
  echo "Stopping ${node}..."
  docker compose -f "${SCRIPT_DIR}/docker-compose.yml" stop "${node}"
  docker compose -f "${SCRIPT_DIR}/docker-compose.yml" rm -f "${node}"
  echo "  ${node} stopped."
}

# Stopped in reverse order as a convention (mirrors start order).
# For a full shutdown order does not matter — the cluster is going down regardless.
stop_node zk3
stop_node zk2
stop_node zk1

echo ""
# Remove the shared network only after all nodes are gone
docker compose -f "${SCRIPT_DIR}/docker-compose.yml" down --remove-orphans 2>/dev/null || true

echo "ZooKeeper cluster stopped."
