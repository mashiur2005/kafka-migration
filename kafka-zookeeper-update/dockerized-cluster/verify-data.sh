#!/bin/bash
# Consumes all messages from the demo topic on the UPGRADED cluster
# (Kafka 3.9.1 / ZK 3.8.4) and compares them against the seed reference.
# Exits 0 on success (no data loss), 1 on failure.
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

TOPIC="demo-migration-topic"
DATA_DIR="./data"
SEED_FILE="${DATA_DIR}/seed-messages.txt"
CONSUMED_FILE="${DATA_DIR}/consumed-messages.txt"
BOOTSTRAP="kafka1:9092"

if [ ! -f "$SEED_FILE" ]; then
  echo "ERROR: ${SEED_FILE} not found. Run seed-data.sh before the upgrade."
  exit 1
fi

NUM_MESSAGES=$(wc -l < "$SEED_FILE" | tr -d ' ')

echo "======================================================================"
echo " Verifying data integrity — Kafka 3.9.1 / ZooKeeper 3.8.4"
echo "======================================================================"
echo ""
echo "  Topic         : ${TOPIC}"
echo "  Expected msgs : ${NUM_MESSAGES}"
echo ""

echo "Consuming ${NUM_MESSAGES} messages from the beginning..."
timeout 60 docker exec kafka1 kafka-console-consumer.sh \
  --bootstrap-server "$BOOTSTRAP" \
  --topic "$TOPIC" \
  --from-beginning \
  --max-messages "$NUM_MESSAGES" \
  2>/dev/null > "$CONSUMED_FILE" || {
    CONSUMED=$(wc -l < "$CONSUMED_FILE" | tr -d ' ')
    echo ""
    echo "======================================================================"
    echo " FAIL: Consumer timed out after 60s."
    echo "       Received ${CONSUMED} / ${NUM_MESSAGES} messages — DATA LOSS detected!"
    echo "======================================================================"
    exit 1
  }

CONSUMED=$(wc -l < "$CONSUMED_FILE" | tr -d ' ')
echo "Received ${CONSUMED} messages."
echo ""

# Sort both files before diff: messages may be spread across 3 partitions
# and arrive in a different interleaving order than they were produced.
sort "$SEED_FILE"     > "${DATA_DIR}/seed_sorted.txt"
sort "$CONSUMED_FILE" > "${DATA_DIR}/consumed_sorted.txt"

if diff -q "${DATA_DIR}/seed_sorted.txt" "${DATA_DIR}/consumed_sorted.txt" > /dev/null 2>&1; then
  echo "======================================================================"
  echo " PASS: All ${NUM_MESSAGES} messages verified — no data loss!"
  echo "======================================================================"
else
  echo "======================================================================"
  echo " FAIL: Message content mismatch!"
  echo "======================================================================"
  diff "${DATA_DIR}/seed_sorted.txt" "${DATA_DIR}/consumed_sorted.txt"
  exit 1
fi
