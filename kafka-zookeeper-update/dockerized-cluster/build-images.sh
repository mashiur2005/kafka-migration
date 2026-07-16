#!/bin/bash
# Builds all four simulation images. Run this once before starting the cluster.
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "=== Building kafka-sim/zookeeper:3.5.8 ==="
docker build -t kafka-sim/zookeeper:3.5.8 "$SCRIPT_DIR/images/zookeeper-3.5.8"

echo "=== Building kafka-sim/zookeeper:3.8.4 ==="
docker build -t kafka-sim/zookeeper:3.8.4 "$SCRIPT_DIR/images/zookeeper-3.8.4"

echo "=== Building kafka-sim/kafka:2.5.0 ==="
docker build -t kafka-sim/kafka:2.5.0 "$SCRIPT_DIR/images/kafka-2.5.0"

echo "=== Building kafka-sim/kafka:3.9.1 ==="
docker build -t kafka-sim/kafka:3.9.1 "$SCRIPT_DIR/images/kafka-3.9.1"

echo ""
echo "All images built. Start the initial cluster with:"
echo "  docker compose up -d"
