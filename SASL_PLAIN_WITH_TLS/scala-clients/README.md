# Scala SASL_SSL Kafka Clients

A Scala producer, consumer, and Kafka Streams app used to verify that a JVM/Scala
client can talk to the `SASL_PLAIN_WITH_TLS` cluster using the CA-signed truststore
and a client keystore. Self-contained: its own Gradle build, its own generated
client certificate, independent of the main project's `config/`/`scripts/`.

Uses:
- `org.apache.kafka:kafka-clients:3.4.0` (producer/consumer)
- `org.apache.kafka:kafka-streams:3.4.0` + `org.apache.kafka:kafka-streams-scala_2.13:3.4.0` (streams)

Client version 3.4.0 against a 3.9.1 broker is a normal, supported combination
(Kafka clients are backward/forward compatible on the wire protocol).

## Layout

```
scala-clients/
├── build.gradle / settings.gradle / gradlew        # Gradle 8.10 wrapper
├── generate-client-cert.sh                         # signs a client cert off the project's CA
├── ssl/                                             # generated, git-ignored
│   ├── kafka.truststore.p12                        # copy of ../ssl/kafka.truststore.p12
│   └── kafka-client.keystore.p12                    # new cert, CN=kafka-client, signed by ../ssl/ca.*
└── src/main/scala/kafkassl/
    ├── ClientConfig.scala   # shared SASL_SSL properties builder
    ├── ProducerApp.scala
    ├── ConsumerApp.scala
    └── StreamsApp.scala     # uppercases INPUT_TOPIC -> OUTPUT_TOPIC
```

## Prerequisites

1. The main cluster must be up and already migrated to step-2 (SASL_PLAIN+TLS):
   from the project root, `docker compose up -d` with `KAFKA_STEP=2` (or `3`) in `.env`.
2. `../ssl/ca.crt`, `../ssl/ca.key`, `../ssl/kafka.truststore.p12` must already exist
   (created by `../scripts/generate-certs.sh` — see the main README).

## 1. Generate the client certificate

```bash
./generate-client-cert.sh
```

Signs a new `kafka-client` cert with the project's existing CA and writes:
- `ssl/kafka.truststore.p12` (copied — trusts the CA, verifies broker certs)
- `ssl/kafka-client.keystore.p12` (new — this client's identity cert)

Note: the cluster's `ssl.client.auth=required` setting is currently a no-op for
the `SASL_SSL` listener (Kafka only applies unprefixed `ssl.client.auth` to plain
`SSL` listeners — confirmed via broker logs, which emit a WARN about this). So
the keystore isn't strictly required today, but `ClientConfig` presents it
whenever it's found at `ssl/kafka-client.keystore.p12`, so this also validates
the client as a proper mutual-TLS peer for if/when that gets tightened
(`listener.name.sasl_ssl.ssl.client.auth=required`).

## 2. Build

```bash
./gradlew build
```

Produces `build/libs/kafka-sasl-ssl-clients-all.jar` — a single fat jar with all
three apps plus dependencies. Run any of them with:

```bash
java -cp build/libs/kafka-sasl-ssl-clients-all.jar kafkassl.<ProducerApp|ConsumerApp|StreamsApp>
```

## Automated end-to-end verify

```bash
./verify-scala-clients.sh
```

Checks the cluster is up, generates the client cert if missing, runs
`./gradlew build`, then runs the producer, consumer, and streams apps in
containers on the cluster's docker network (auto-detected via `docker inspect`)
against uniquely-named test topics, asserting message counts and — for
streams — an exact uppercase match. Cleans up its topics and containers via a
trap on exit, so it's safe to re-run. Matches the pass/fail style of
`../verify.sh` and `../verify-step2.sh`.

Note: Kafka Streams throws `MissingSourceTopicException` and shuts down if its
source topic doesn't exist yet at rebalance time (it does not wait for
auto-creation the way a plain consumer does), so the script pre-creates the
streams input/output topics before starting that app.

## 3. Run against the cluster

**Networking note:** the brokers' `advertised.listeners` use internal Docker
hostnames (`broker1:9093`, ... `broker5:9093`). A client outside the
`sasl_plain_with_tls_kafka-net` Docker network can't reach those hostnames/ports
(only the host-mapped ports like `19093` are published, and Kafka's metadata
response always points clients back at the internal `brokerN:9093` addresses).
So these apps must run as a container attached to that network — exactly how
`verify-step2.sh` tests the cluster via `docker exec`.

```bash
NETWORK=sasl_plain_with_tls_kafka-net
JAR=build/libs/kafka-sasl-ssl-clients-all.jar

# Producer — sends 5 test messages to TOPIC (auto-created)
docker run --rm --network "$NETWORK" -v "$(pwd):/app" -w /app \
  -e TOPIC=scala-ssl-verify \
  eclipse-temurin:17-jre java -cp "$JAR" kafkassl.ProducerApp

# Consumer — reads them back
docker run --rm --network "$NETWORK" -v "$(pwd):/app" -w /app \
  -e TOPIC=scala-ssl-verify \
  eclipse-temurin:17-jre java -cp "$JAR" kafkassl.ConsumerApp

# Streams — uppercases INPUT_TOPIC into OUTPUT_TOPIC, runs until stopped
docker run --rm --network "$NETWORK" -v "$(pwd):/app" -w /app \
  -e INPUT_TOPIC=scala-ssl-verify -e OUTPUT_TOPIC=scala-ssl-verify-upper \
  eclipse-temurin:17-jre java -cp "$JAR" kafkassl.StreamsApp
```

All three were run this way against the live cluster and confirmed working:
producer sent 5 messages, consumer read all 5 back, and the streams app
uppercased each message into `scala-ssl-verify-upper`.

## Configuration (environment variables)

| Variable | Default | Notes |
|---|---|---|
| `BOOTSTRAP_SERVERS` | `broker1:9093,...,broker5:9093` | Only reachable from inside the cluster's Docker network |
| `KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD` | `admin` / `admin-secret` | Defaults to the super-user so ACLs don't need to be granted for a basic connectivity check. Use `client` / `client-secret` to exercise ACL enforcement — see `../steps.txt` Step 7 for how to grant it Read/Write |
| `SSL_TRUSTSTORE_LOCATION` / `SSL_TRUSTSTORE_PASSWORD` | `ssl/kafka.truststore.p12` / `kafka123` | |
| `SSL_KEYSTORE_LOCATION` / `SSL_KEYSTORE_PASSWORD` / `SSL_KEY_PASSWORD` | `ssl/kafka-client.keystore.p12` / `kafka123` / `kafka123` | Client cert is optional — only sent if the file exists at this path |
| `TOPIC` (producer/consumer) | `scala-ssl-verify` | |
| `GROUP_ID` (consumer) | `scala-ssl-verify-group` | |
| `MESSAGE_COUNT` (producer) | `5` | |
| `MAX_MESSAGES` / `TIMEOUT_MS` (consumer) | `5` / `30000` | |
| `INPUT_TOPIC` / `OUTPUT_TOPIC` / `APPLICATION_ID` (streams) | `scala-ssl-verify` / `scala-ssl-verify-upper` / `scala-ssl-verify-streams` | |

## Local dev convenience (no Docker)

`./gradlew runProducer|runConsumer|runStreams` runs directly on the host — only
useful if `BOOTSTRAP_SERVERS` is overridden to something host-reachable (e.g.
you've changed `advertised.listeners` for external access, or you're testing
against a different, externally-reachable broker). Against this project's
default setup, use the Docker-network method above instead.
