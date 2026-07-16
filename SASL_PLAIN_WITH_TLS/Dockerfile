FROM ubuntu:24.04

ARG KAFKA_URL=https://archive.apache.org/dist/kafka/3.9.1/kafka_2.13-3.9.1.tgz
ARG KAFKA_HOME=/opt/kafka

ENV KAFKA_HOME=${KAFKA_HOME}
ENV PATH="${KAFKA_HOME}/bin:${PATH}"
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        curl \
        wget \
        bash \
        gettext-base \
        netcat-openbsd && \
    rm -rf /var/lib/apt/lists/* && \
    ln -sf /usr/lib/jvm/java-17-openjdk-$(dpkg --print-architecture) /usr/lib/jvm/java-17-openjdk

RUN curl -fsSL "${KAFKA_URL}" -o /tmp/kafka.tgz && \
    tar -xzf /tmp/kafka.tgz -C /opt && \
    mv /opt/kafka_2.13-3.9.1 ${KAFKA_HOME} && \
    rm /tmp/kafka.tgz

RUN mkdir -p /var/kafka/data /var/kafka/logs

COPY config/ /etc/kafka-config/
COPY scripts/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
