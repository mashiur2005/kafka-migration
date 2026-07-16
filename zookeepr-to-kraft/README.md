# Kafka ZooKeeper to KRaft Migration

A local Docker-based environment for practising the migration of a Kafka cluster from ZooKeeper mode to KRaft mode.

## Versions

| Component | Version | Download |
|-----------|---------|----------|
| Apache ZooKeeper | 3.8.6 | https://www.apache.org/dyn/closer.lua/zookeeper/zookeeper-3.8.6/apache-zookeeper-3.8.6-bin.tar.gz |
| Apache Kafka | 3.9.1 (Scala 2.13) | https://archive.apache.org/dist/kafka/3.9.1/kafka_2.13-3.9.1.tgz |
| Java (ZooKeeper) | Eclipse Temurin 11 | |
| Java (Kafka) | Eclipse Temurin 17 | |

---

## Directory Structure

```
zookeepr-to-kraft/
├── README.md
├── plan/
│   └── ReadMe.md                  # ZooKeeper → KRaft migration plan
├── zk-386/                        # ZooKeeper cluster (3 nodes)
│   ├── Dockerfile
│   ├── entrypoint.sh              # writes myid, starts zkServer.sh
│   ├── docker-compose.yml         # creates kafka-net
│   ├── start.sh
│   ├── stop.sh
│   ├── zk1/
│   │   ├── config/zookeeper.properties
│   │   └── data/                  # persisted on host (myid written here at start)
│   ├── zk2/
│   │   ├── config/zookeeper.properties
│   │   └── data/
│   └── zk3/
│       ├── config/zookeeper.properties
│       └── data/
│
└── kafka-broker-391/              # Kafka broker cluster (5 brokers)
    ├── Dockerfile                 # ENTRYPOINT = kafka-server-start.sh, CMD = config path
    ├── docker-compose.yml         # joins kafka-net as external; STEP selects config dir
    ├── start.sh
    ├── stop.sh
    ├── broker1/
    │   ├── config/
    │   │   ├── step1/
    │   │   │   └── broker.properties        # ZooKeeper mode config
    │   │   ├── step2/
    │   │   │   ├── broker.properties        # migration step 2 config
    │   │   │   └── controller.properties
    │   │   └── step3/
    │   │       ├── broker.properties        # KRaft mode config
    │   │       └── controller.properties
    │   └── data/                            # persisted on host (log.dirs)
    ├── broker2/ … broker5/                  # same structure as broker1
```

---

## Network

Both clusters share a single Docker bridge network named **`kafka-net`**.

- `kafka-net` is **created** by `zk-386/docker-compose.yml`.
- `kafka-broker-391/docker-compose.yml` joins it as an **external** network.
- ZooKeeper must be started before the brokers.

---

## Port Reference

### ZooKeeper

| Container | Client Port (host) | Purpose |
|-----------|--------------------|---------|
| zk1 | `localhost:2181` | Kafka / client connections |
| zk2 | `localhost:2182` | Kafka / client connections |
| zk3 | `localhost:2183` | Kafka / client connections |

Peer port `2888` and leader-election port `3888` are internal to `kafka-net`.

### Kafka Brokers

| Container | Internal (docker) | External (host) |
|-----------|-------------------|-----------------|
| broker1 | `broker1:9092` | `localhost:19092` |
| broker2 | `broker2:9092` | `localhost:29092` |
| broker3 | `broker3:9092` | `localhost:39092` |
| broker4 | `broker4:9092` | `localhost:49092` |
| broker5 | `broker5:9092` | `localhost:59092` |

Each broker exposes two listeners:

- **`PLAINTEXT`** — used for inter-broker and ZooKeeper traffic inside `kafka-net`.
- **`PLAINTEXT_HOST`** — mapped to the host machine for local CLI tools.

---

## Prerequisites

- Docker Desktop (or Docker Engine + Compose plugin)
- `nc` (netcat) — used by the health-check scripts (pre-installed on macOS/Linux)

---

## Usage

### 1. Start ZooKeeper

```bash
cd zk-386
./start.sh
```

Starts nodes one by one in order: `zk1 → zk2 → zk3`. Each node is confirmed healthy (responds `imok` to `ruok`) before the next one starts. Builds the image on the first run.

### 2. Start Kafka Brokers

```bash
cd kafka-broker-391
./start.sh
```

Defaults to `STEP=step1`. First confirms at least one ZooKeeper node is reachable, then starts brokers one by one: `broker1 → broker2 → broker3 → broker4 → broker5`. Each broker's port is polled before the next one starts.

To start with a different migration step:

```bash
STEP=step2 ./start.sh
STEP=step3 ./start.sh
```

The `STEP` value selects the config directory mounted inside each broker container (`/config/<STEP>/broker.properties`).

### 3. Stop Kafka Brokers

```bash
cd kafka-broker-391
./stop.sh
```

Stops and removes brokers one by one in reverse order: `broker5 → broker4 → broker3 → broker2 → broker1`.

### 4. Stop ZooKeeper

```bash
cd zk-386
./stop.sh
```

Stops and removes nodes one by one in reverse order: `zk3 → zk2 → zk1`.

> Always stop brokers before ZooKeeper.

---

## Connecting from the Host

```bash
# Bootstrap servers for host-side Kafka CLI tools
--bootstrap-server localhost:19092,localhost:29092,localhost:39092,localhost:49092,localhost:59092

# ZooKeeper connection string
--zookeeper localhost:2181,localhost:2182,localhost:2183
```

Example — list topics:

From the host machine (requires Kafka installed locally):
```bash
kafka-topics.sh \
  --bootstrap-server localhost:19092 \
  --list
```

From inside a broker container:
```bash
docker exec broker1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server broker1:9092 \
  --list
```

Example — create a topic:

From the host machine:
```bash
kafka-topics.sh \
  --bootstrap-server localhost:19092 \
  --create --topic test --partitions 3 --replication-factor 3
```

From inside a broker container:
```bash
docker exec broker1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server broker1:9092 \
  --create --topic test --partitions 3 --replication-factor 3
```

Example — describe the cluster via ZooKeeper:

From the host machine:
```bash
zookeeper-shell.sh localhost:2181 ls /brokers/ids
```

From inside a ZooKeeper container:
```bash
docker exec zk1 /opt/zookeeper/bin/zkCli.sh -server zk1:2181 ls /brokers/ids
```

---

## Configuration

All configuration is supplied from the host — no config is baked into the Docker image.

| File | Mounted inside container at |
|------|-----------------------------|
| `zkN/config/zookeeper.properties` | `/config/zookeeper.properties` |
| `brokerN/config/step1/broker.properties` | `/config/step1/broker.properties` |
| `brokerN/config/step2/broker.properties` | `/config/step2/broker.properties` |
| `brokerN/config/step2/controller.properties` | `/config/step2/controller.properties` |
| `brokerN/config/step3/broker.properties` | `/config/step3/broker.properties` |
| `brokerN/config/step3/controller.properties` | `/config/step3/controller.properties` |
| `zkN/data/` | `/data` |
| `brokerN/data/` | `/data` |

The active config is selected at runtime via the `STEP` environment variable (default: `step1`). To change any setting, edit the relevant file on the host and restart the container:

```bash
docker restart zk1
docker restart broker1
```

---

## Data Persistence

ZooKeeper snapshots and Kafka log segments are written to the host directories (`zkN/data/`, `brokerN/data/`). Stopping the clusters with `stop.sh` removes containers but **does not delete data**. To do a clean wipe:

```bash
rm -rf zk-386/zk{1,2,3}/data/*
rm -rf kafka-broker-391/broker{1,2,3,4,5}/data/*
```

---

## Migration Plan

See [`plan/ReadMe.md`](plan/ReadMe.md) for the ZooKeeper → KRaft migration steps.
