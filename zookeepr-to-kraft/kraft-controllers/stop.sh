#!/bin/bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

stop_controller() {
  controller="$1"
  echo "Stopping ${controller}..."
  docker compose -f "${SCRIPT_DIR}/docker-compose.yml" stop "${controller}"
  docker compose -f "${SCRIPT_DIR}/docker-compose.yml" rm -f "${controller}"
  echo "  ${controller} stopped."
}

# Stopped in reverse order (mirrors start order)
stop_controller controller3
stop_controller controller2
stop_controller controller1

echo ""
docker compose -f "${SCRIPT_DIR}/docker-compose.yml" down --remove-orphans 2>/dev/null || true

echo "KRaft controller cluster stopped."
