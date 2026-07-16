#!/bin/bash
set -e

ZK_DATA_DIR=${ZK_DATA_DIR:-/data/zookeeper/data}
ZK_DATA_LOG_DIR=${ZK_DATA_LOG_DIR:-/data/zookeeper/logs}
ZK_CLIENT_PORT=${ZK_CLIENT_PORT:-2181}
ZK_TICK_TIME=${ZK_TICK_TIME:-2000}
ZK_INIT_LIMIT=${ZK_INIT_LIMIT:-10}
ZK_SYNC_LIMIT=${ZK_SYNC_LIMIT:-5}
ZK_ID=${ZK_ID:-1}
ZK_SERVERS=${ZK_SERVERS:-"server.1=zookeeper-1:2888:3888;server.2=zookeeper-2:2888:3888;server.3=zookeeper-3:2888:3888"}
ZK_MAX_CLIENT_CNXNS=${ZK_MAX_CLIENT_CNXNS:-60}
ZK_AUTOPURGE_SNAP_RETAIN_COUNT=${ZK_AUTOPURGE_SNAP_RETAIN_COUNT:-3}
ZK_AUTOPURGE_PURGE_INTERVAL=${ZK_AUTOPURGE_PURGE_INTERVAL:-1}

mkdir -p "${ZK_DATA_DIR}" "${ZK_DATA_LOG_DIR}"

echo "${ZK_ID}" > "${ZK_DATA_DIR}/myid"

cat > /opt/zookeeper-3.8.4/conf/zoo.cfg <<EOF
tickTime=${ZK_TICK_TIME}
initLimit=${ZK_INIT_LIMIT}
syncLimit=${ZK_SYNC_LIMIT}
dataDir=${ZK_DATA_DIR}
dataLogDir=${ZK_DATA_LOG_DIR}
clientPort=${ZK_CLIENT_PORT}
maxClientCnxns=${ZK_MAX_CLIENT_CNXNS}
autopurge.snapRetainCount=${ZK_AUTOPURGE_SNAP_RETAIN_COUNT}
autopurge.purgeInterval=${ZK_AUTOPURGE_PURGE_INTERVAL}
4lw.commands.whitelist=mntr,conf,ruok,stat
quorumListenOnAllIPs=true
EOF

IFS=';' read -ra SERVERS <<< "${ZK_SERVERS}"
for server in "${SERVERS[@]}"; do
    echo "${server}" >> /opt/zookeeper-3.8.4/conf/zoo.cfg
done

echo "ZooKeeper ID: ${ZK_ID} — starting..."
exec /opt/zookeeper-3.8.4/bin/zkServer.sh start-foreground
