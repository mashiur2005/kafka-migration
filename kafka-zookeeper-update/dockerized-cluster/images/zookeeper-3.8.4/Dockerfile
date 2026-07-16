FROM ubuntu:18.04

ENV DEBIAN_FRONTEND=noninteractive \
    TZ=UTC \
    ZOO_VERSION=3.8.4 \
    ZOO_HOME=/opt/zookeeper
ENV PATH=$PATH:$ZOO_HOME/bin

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        software-properties-common \
        wget \
        netcat-openbsd \
        gnupg \
    && add-apt-repository -y ppa:openjdk-r/ppa \
    && apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

RUN wget -q \
    "https://archive.apache.org/dist/zookeeper/zookeeper-${ZOO_VERSION}/apache-zookeeper-${ZOO_VERSION}-bin.tar.gz" \
    -O /tmp/zookeeper.tar.gz && \
    tar -xzf /tmp/zookeeper.tar.gz -C /opt/ && \
    mv /opt/apache-zookeeper-${ZOO_VERSION}-bin ${ZOO_HOME} && \
    rm /tmp/zookeeper.tar.gz

RUN mkdir -p /var/lib/zookeeper/data /var/lib/zookeeper/log

COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

EXPOSE 2181 2888 3888

ENTRYPOINT ["/entrypoint.sh"]
