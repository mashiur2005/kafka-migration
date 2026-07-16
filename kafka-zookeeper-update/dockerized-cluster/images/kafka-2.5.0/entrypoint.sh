#!/bin/bash
set -e

# Kafka 2.5.0 was built before Java 17's strict module encapsulation.
# These flags restore the reflective access it needs.
export KAFKA_OPTS="\
  --add-opens=java.base/java.lang=ALL-UNNAMED \
  --add-opens=java.base/java.lang.invoke=ALL-UNNAMED \
  --add-opens=java.base/java.lang.reflect=ALL-UNNAMED \
  --add-opens=java.base/java.io=ALL-UNNAMED \
  --add-opens=java.base/java.net=ALL-UNNAMED \
  --add-opens=java.base/java.nio=ALL-UNNAMED \
  --add-opens=java.base/java.util=ALL-UNNAMED \
  --add-opens=java.base/java.util.concurrent=ALL-UNNAMED \
  --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED \
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
  --add-opens=java.base/sun.nio.cs=ALL-UNNAMED \
  --add-opens=java.base/sun.security.action=ALL-UNNAMED \
  --add-opens=java.base/sun.util.calendar=ALL-UNNAMED"

KAFKA_LOG_DIR=/var/lib/kafka/data
mkdir -p "$KAFKA_LOG_DIR"

cat > /opt/kafka/config/server.properties <<EOF
broker.id=${KAFKA_BROKER_ID}
listeners=PLAINTEXT://0.0.0.0:9092
advertised.listeners=PLAINTEXT://${KAFKA_ADVERTISED_HOST:-localhost}:9092
log.dirs=${KAFKA_LOG_DIR}
num.network.threads=3
num.io.threads=8
socket.send.buffer.bytes=102400
socket.receive.buffer.bytes=102400
socket.request.max.bytes=104857600
num.partitions=3
num.recovery.threads.per.data.dir=1
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
log.retention.hours=168
log.segment.bytes=1073741824
log.retention.check.interval.ms=300000
zookeeper.connect=${KAFKA_ZOOKEEPER_CONNECT:-zookeeper1:2181,zookeeper2:2181,zookeeper3:2181}
zookeeper.connection.timeout.ms=18000
group.initial.rebalance.delay.ms=0
inter.broker.protocol.version=${INTER_BROKER_PROTOCOL_VERSION:-2.5}
log.message.format.version=${LOG_MESSAGE_FORMAT_VERSION:-2.5}
EOF

exec /opt/kafka/bin/kafka-server-start.sh /opt/kafka/config/server.properties
