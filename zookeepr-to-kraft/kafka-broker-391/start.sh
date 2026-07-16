#!/bin/bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STEP="${STEP:-step1}"

# Verify ZooKeeper cluster is reachable before starting brokers
echo "Checking ZooKeeper availability..."
zk_ready=false
for zk_addr in "localhost:2181" "localhost:2182" "localhost:2183"; do
  host="${zk_addr%%:*}"
  port="${zk_addr##*:}"
  if echo ruok | nc -w 2 "${host}" "${port}" 2>/dev/null | grep -q imok; then
    echo "  ZooKeeper at ${zk_addr} is up."
    zk_ready=true
    break
  fi
done

if [ "${zk_ready}" = false ]; then
  echo "ERROR: No ZooKeeper node is reachable. Start the ZooKeeper cluster first (zk-386/start.sh)." >&2
  exit 1
fi

# PLAINTEXT_HOST ports are fixed in docker-compose.yml
# (case statement used instead of associative array for bash 3 compatibility on macOS)
broker_port() {
  case "$1" in
    broker1) echo 19092 ;;
    broker2) echo 29092 ;;
    broker3) echo 39092 ;;
    broker4) echo 49092 ;;
    broker5) echo 59092 ;;
  esac
}
MAX_RETRIES=40  # 40 x 3s = 120s timeout per broker

start_broker() {
  broker="$1"
  port=$(broker_port "${broker}")

  echo "Starting ${broker}..."
  STEP="${STEP}" docker compose -f "${SCRIPT_DIR}/docker-compose.yml" up --build -d "${broker}"

  echo -n "  Waiting for ${broker} (localhost:${port}): "
  retries=0
  until nc -z localhost "${port}" 2>/dev/null; do
    retries=$((retries + 1))
    if [ "${retries}" -ge "${MAX_RETRIES}" ]; then
      echo " TIMEOUT"
      echo "ERROR: ${broker} did not become ready within $((MAX_RETRIES * 3))s." >&2
      exit 1
    fi
    sleep 3
    echo -n "."
  done
  echo " ready"
}

start_broker broker1
start_broker broker2
start_broker broker3
start_broker broker4
start_broker broker5

echo ""
echo "Kafka broker cluster is up."
echo "  broker1 -> localhost:19092"
echo "  broker2 -> localhost:29092"
echo "  broker3 -> localhost:39092"
echo "  broker4 -> localhost:49092"
echo "  broker5 -> localhost:59092"
echo ""
echo "Bootstrap servers (internal): broker1:9092,broker2:9092,broker3:9092,broker4:9092,broker5:9092"
echo "Bootstrap servers (host):     localhost:19092,localhost:29092,localhost:39092,localhost:49092,localhost:59092"
