FROM ubuntu:18.04

ENV DEBIAN_FRONTEND=noninteractive \
    TZ=UTC \
    KAFKA_VERSION=3.9.1 \
    SCALA_VERSION=2.13 \
    KAFKA_HOME=/opt/kafka
ENV PATH=$PATH:$KAFKA_HOME/bin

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
    "https://archive.apache.org/dist/kafka/${KAFKA_VERSION}/kafka_${SCALA_VERSION}-${KAFKA_VERSION}.tgz" \
    -O /tmp/kafka.tgz && \
    tar -xzf /tmp/kafka.tgz -C /opt/ && \
    mv /opt/kafka_${SCALA_VERSION}-${KAFKA_VERSION} ${KAFKA_HOME} && \
    rm /tmp/kafka.tgz

RUN mkdir -p /var/lib/kafka/data

COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

EXPOSE 9092

ENTRYPOINT ["/entrypoint.sh"]
