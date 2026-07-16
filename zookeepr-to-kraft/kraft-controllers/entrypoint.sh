#!/bin/bash
set -e

CONFIG_FILE="${1:?Usage: entrypoint.sh <config-file>}"

# Format storage if this is a fresh data directory
if [ ! -f /data/meta.properties ]; then
  if [ -z "${CLUSTER_ID}" ]; then
    echo "ERROR: /data/meta.properties does not exist and CLUSTER_ID is not set." >&2
    echo "" >&2
    echo "Retrieve the cluster ID from ZooKeeper with one of these commands:" >&2
    echo "  docker exec zk1 zkCli.sh -server localhost:2181 get /cluster/id 2>/dev/null | grep '\"version\"'" >&2
    echo "  docker exec broker1 /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 2>/dev/null | grep -i cluster" >&2
    echo "" >&2
    echo "Then pass it as an environment variable:" >&2
    echo "  CLUSTER_ID=<your-cluster-id> ./start.sh" >&2
    exit 1
  fi
  echo "Formatting storage with CLUSTER_ID=${CLUSTER_ID} ..."
  /opt/kafka/bin/kafka-storage.sh format \
    --cluster-id "${CLUSTER_ID}" \
    --config "${CONFIG_FILE}"
fi

exec /opt/kafka/bin/kafka-server-start.sh "${CONFIG_FILE}"
