#!/bin/bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STEP="${STEP:-step2}"

# Require CLUSTER_ID
if [ -z "${CLUSTER_ID}" ]; then
  echo "ERROR: CLUSTER_ID environment variable is not set." >&2
  echo "" >&2
  echo "Retrieve the cluster ID from ZooKeeper before running this script:" >&2
  echo "" >&2
  echo "  Option 1 — query ZooKeeper directly:" >&2
  echo "    docker exec zk1 zkCli.sh -server localhost:2181 get /cluster/id 2>/dev/null | grep version" >&2
  echo "" >&2
  echo "  Option 2 — via kafka-storage.sh on a running broker:" >&2
  echo "    docker exec broker1 /opt/kafka/bin/kafka-storage.sh info -c /config/step1/broker.properties 2>/dev/null | grep 'Cluster ID'" >&2
  echo "" >&2
  echo "Then run:" >&2
  echo "  CLUSTER_ID=<your-cluster-id> STEP=${STEP} $0" >&2
  exit 1
fi

# Controller host ports
controller_port() {
  case "$1" in
    controller1) echo 19093 ;;
    controller2) echo 29093 ;;
    controller3) echo 39093 ;;
  esac
}

MAX_RETRIES=40  # 40 x 3s = 120s timeout per controller

start_controller() {
  controller="$1"
  port=$(controller_port "${controller}")

  echo "Starting ${controller} (STEP=${STEP})..."
  STEP="${STEP}" CLUSTER_ID="${CLUSTER_ID}" \
    docker compose -f "${SCRIPT_DIR}/docker-compose.yml" up --build -d "${controller}"

  echo -n "  Waiting for ${controller} (localhost:${port}): "
  retries=0
  until nc -z localhost "${port}" 2>/dev/null; do
    retries=$((retries + 1))
    if [ "${retries}" -ge "${MAX_RETRIES}" ]; then
      echo " TIMEOUT"
      echo "ERROR: ${controller} did not become ready within $((MAX_RETRIES * 3))s." >&2
      exit 1
    fi
    sleep 3
    echo -n "."
  done
  echo " ready"
}

start_controller controller1
start_controller controller2
start_controller controller3

echo ""
echo "KRaft controller cluster is up (STEP=${STEP})."
echo "  controller1 -> localhost:19093"
echo "  controller2 -> localhost:29093"
echo "  controller3 -> localhost:39093"
echo ""
echo "Quorum voters: 6@controller1:9093,7@controller2:9093,8@controller3:9093"
