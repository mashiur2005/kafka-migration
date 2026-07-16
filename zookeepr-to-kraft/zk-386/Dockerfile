FROM eclipse-temurin:11-jre-jammy

ENV ZK_VERSION=3.8.6
ENV ZK_HOME=/opt/zookeeper
ENV ZK_URL=https://www.apache.org/dyn/closer.lua/zookeeper/zookeeper-${ZK_VERSION}/apache-zookeeper-${ZK_VERSION}-bin.tar.gz

RUN apt-get update && \
    apt-get install -y --no-install-recommends curl && \
    curl -fSL "${ZK_URL}?action=download" -o /tmp/zookeeper.tar.gz && \
    mkdir -p ${ZK_HOME} && \
    tar -xzf /tmp/zookeeper.tar.gz -C ${ZK_HOME} --strip-components=1 && \
    rm /tmp/zookeeper.tar.gz && \
    apt-get remove -y curl && \
    apt-get autoremove -y && \
    rm -rf /var/lib/apt/lists/*

COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

EXPOSE 2181 2888 3888

ENTRYPOINT ["/entrypoint.sh"]
