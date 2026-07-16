#!/bin/bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

stop_broker() {
  broker="$1"
  echo "Stopping ${broker}..."
  docker compose -f "${SCRIPT_DIR}/docker-compose.yml" stop "${broker}"
  docker compose -f "${SCRIPT_DIR}/docker-compose.yml" rm -f "${broker}"
  echo "  ${broker} stopped."
}

# Stopped in reverse order as a convention (mirrors start order).
# For a full shutdown order does not matter — the cluster is going down regardless.
stop_broker broker5
stop_broker broker4
stop_broker broker3
stop_broker broker2
stop_broker broker1

echo ""
docker compose -f "${SCRIPT_DIR}/docker-compose.yml" down --remove-orphans 2>/dev/null || true

echo "Kafka broker cluster stopped."
