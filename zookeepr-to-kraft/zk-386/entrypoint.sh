#!/bin/bash
set -e

if [ -z "${ZOO_MY_ID}" ]; then
  echo "ERROR: ZOO_MY_ID environment variable is required"
  exit 1
fi

# Write myid into the data directory (host-mounted)
mkdir -p /data
echo "${ZOO_MY_ID}" > /data/myid

exec /opt/zookeeper/bin/zkServer.sh start-foreground /config/zookeeper.properties
