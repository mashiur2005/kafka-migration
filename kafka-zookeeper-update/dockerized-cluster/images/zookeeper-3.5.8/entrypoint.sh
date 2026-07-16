#!/bin/bash
set -e

# ZK 3.5.8 uses Netty 3.x which accesses internal JDK APIs restricted in Java 17
export JVMFLAGS="\
  --add-opens=java.base/java.lang=ALL-UNNAMED \
  --add-opens=java.base/java.io=ALL-UNNAMED \
  --add-opens=java.base/java.nio=ALL-UNNAMED \
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED"

ZOO_DATA_DIR=/var/lib/zookeeper/data
ZOO_LOG_DIR=/var/lib/zookeeper/log

mkdir -p "$ZOO_DATA_DIR" "$ZOO_LOG_DIR"
echo "${ZOO_MY_ID}" > "$ZOO_DATA_DIR/myid"

cat > /opt/zookeeper/conf/zoo.cfg <<EOF
tickTime=2000
initLimit=10
syncLimit=5
dataDir=${ZOO_DATA_DIR}
dataLogDir=${ZOO_LOG_DIR}
clientPort=2181
4lw.commands.whitelist=*
server.1=zookeeper1:2888:3888
server.2=zookeeper2:2888:3888
server.3=zookeeper3:2888:3888
EOF

exec /opt/zookeeper/bin/zkServer.sh start-foreground
