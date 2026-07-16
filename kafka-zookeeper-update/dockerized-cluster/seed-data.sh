#!/bin/bash
# Creates a demo topic and produces 50 random messages on the INITIAL cluster
# (Kafka 2.5.0 / ZK 3.5.8). Saves the messages to data/seed-messages.txt as
# the ground truth for verify-data.sh to compare against after the upgrade.
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

TOPIC="demo-migration-topic"
NUM_MESSAGES=50
DATA_DIR="./data"
SEED_FILE="${DATA_DIR}/seed-messages.txt"
BOOTSTRAP="kafka1:9092"

if ! docker inspect --format='{{.State.Running}}' kafka1 2>/dev/null | grep -q true; then
  echo "ERROR: kafka1 is not running. Start the cluster first: docker compose up -d"
  exit 1
fi

mkdir -p "$DATA_DIR"

echo "======================================================================"
echo " Seeding demo data — Kafka 2.5.0 / ZooKeeper 3.5.8"
echo "======================================================================"
echo ""

echo "Creating topic: ${TOPIC}  (partitions=3, replication-factor=3, min.isr=2)"
# --if-not-exists is incompatible with --bootstrap-server in Kafka 2.5.0
if docker exec kafka1 kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list 2>/dev/null \
    | grep -q "^${TOPIC}$"; then
  echo "Topic already exists, skipping creation."
else
  docker exec kafka1 kafka-topics.sh \
    --bootstrap-server "$BOOTSTRAP" \
    --create \
    --topic "$TOPIC" \
    --partitions 3 \
    --replication-factor 3 \
    --config min.insync.replicas=2
fi
echo ""

echo "Generating ${NUM_MESSAGES} random messages..."
> "$SEED_FILE"
for i in $(seq 1 $NUM_MESSAGES); do
  echo "kafka-migration-msg-${i}-rand-${RANDOM}${RANDOM}" >> "$SEED_FILE"
done

echo "Producing messages to topic ${TOPIC}..."
docker exec -i kafka1 kafka-console-producer.sh \
  --bootstrap-server "$BOOTSTRAP" \
  --topic "$TOPIC" < "$SEED_FILE"

echo ""
echo "======================================================================"
echo " Done. ${NUM_MESSAGES} messages produced and saved to:"
echo "   ${SEED_FILE}"
echo ""
echo " Now run the upgrade steps:"
echo "   ./upgrade-zookeeper.sh"
echo "   ./upgrade-kafka.sh"
echo " Then verify with: ./verify-data.sh"
echo "======================================================================"
