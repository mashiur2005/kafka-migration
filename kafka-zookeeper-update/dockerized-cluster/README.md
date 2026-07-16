# Kafka & ZooKeeper Rolling Upgrade Simulation

Simulates a production-style rolling upgrade of a Kafka + ZooKeeper cluster inside Docker:

| Component  | Initial version | Target version |
|------------|-----------------|----------------|
| ZooKeeper  | 3.5.8           | 3.8.4          |
| Kafka      | 2.5.0           | 3.9.1          |

**Cluster topology:** 3 ZooKeeper nodes + 5 Kafka brokers  
**Base image:** Ubuntu 18.04 LTS  
**Java:** OpenJDK 17 JRE (all images)

---

## Prerequisites

- Docker Desktop (or Docker Engine + Compose plugin)
- ~6 GB free disk space (4 images × ~600 MB each + volumes)
- Internet access during `build-images.sh` (downloads tarballs from archive.apache.org)

---

## Directory structure

```
dockerized-cluster/
├── images/
│   ├── zookeeper-3.5.8/        # Ubuntu 18.04 + Java 17 + ZK 3.5.8
│   │   ├── Dockerfile
│   │   └── entrypoint.sh
│   ├── zookeeper-3.8.4/        # Ubuntu 18.04 + Java 17 + ZK 3.8.4
│   │   ├── Dockerfile
│   │   └── entrypoint.sh
│   ├── kafka-2.5.0/            # Ubuntu 18.04 + Java 17 + Kafka 2.5.0
│   │   ├── Dockerfile
│   │   └── entrypoint.sh
│   └── kafka-3.9.1/            # Ubuntu 18.04 + Java 17 + Kafka 3.9.1
│       ├── Dockerfile
│       └── entrypoint.sh
├── data/                       # Created at runtime
│   └── seed-messages.txt       # Ground-truth messages (created by seed-data.sh)
├── .env                        # Tracks current image version per node (edited by upgrade scripts)
├── docker-compose.yml          # Full cluster definition
├── build-images.sh             # Step 1 — build all 4 Docker images
├── seed-data.sh                # Step 2 — create topic + produce messages before upgrade
├── upgrade-zookeeper.sh        # Step 3 — rolling ZK upgrade (3.5.8 → 3.8.4)
├── upgrade-kafka.sh            # Step 4 — rolling Kafka upgrade (2.5.0 → 3.9.1)
└── verify-data.sh              # Step 5 — confirm no data loss after upgrade
```

---

## Simulation steps

### Step 1 — Build all images

Downloads ZooKeeper and Kafka tarballs and bakes them into Ubuntu 18.04 images.

```bash
./build-images.sh
```

This builds four images:

| Image                        | Tarball source                                                                          |
|------------------------------|-----------------------------------------------------------------------------------------|
| `kafka-sim/zookeeper:3.5.8`  | http://archive.apache.org/dist/zookeeper/zookeeper-3.5.8/apache-zookeeper-3.5.8-bin.tar.gz |
| `kafka-sim/zookeeper:3.8.4`  | https://archive.apache.org/dist/zookeeper/zookeeper-3.8.4/apache-zookeeper-3.8.4-bin.tar.gz |
| `kafka-sim/kafka:2.5.0`      | https://archive.apache.org/dist/kafka/2.5.0/kafka_2.13-2.5.0.tgz                       |
| `kafka-sim/kafka:3.9.1`      | https://archive.apache.org/dist/kafka/3.9.1/kafka_2.13-3.9.1.tgz                       |

---

### Step 2 — Start the initial cluster

```bash
docker compose up -d
```

Starts all 8 containers with their initial versions. Kafka brokers wait for all three ZooKeeper nodes to pass their health check before starting.

Verify everything is healthy:

```bash
docker compose ps
```

Expected output:

```
NAME         IMAGE                       STATUS
kafka1       kafka-sim/kafka:2.5.0       Up X minutes (healthy)
kafka2       kafka-sim/kafka:2.5.0       Up X minutes (healthy)
kafka3       kafka-sim/kafka:2.5.0       Up X minutes (healthy)
kafka4       kafka-sim/kafka:2.5.0       Up X minutes (healthy)
kafka5       kafka-sim/kafka:2.5.0       Up X minutes (healthy)
zookeeper1   kafka-sim/zookeeper:3.5.8   Up X minutes (healthy)
zookeeper2   kafka-sim/zookeeper:3.5.8   Up X minutes (healthy)
zookeeper3   kafka-sim/zookeeper:3.5.8   Up X minutes (healthy)
```

**Port mapping:**

| Service    | Host port → Container port |
|------------|---------------------------|
| zookeeper1 | 2181 → 2181               |
| zookeeper2 | 2182 → 2181               |
| zookeeper3 | 2183 → 2181               |
| kafka1     | 9092 → 9092               |
| kafka2     | 9093 → 9092               |
| kafka3     | 9094 → 9092               |
| kafka4     | 9095 → 9092               |
| kafka5     | 9096 → 9092               |

---

### Step 3 — Seed demo data (before upgrade)

Creates a replicated topic and produces 50 random messages. The messages are saved locally as the ground truth for the post-upgrade check.

```bash
./seed-data.sh
```

What it does:

1. Creates topic `demo-migration-topic` with 3 partitions, replication factor 3, and `min.insync.replicas=2`
2. Generates 50 random messages and writes them to `data/seed-messages.txt`
3. Produces all 50 messages to the topic via `kafka-console-producer`

---

### Step 4 — Rolling ZooKeeper upgrade (3.5.8 → 3.8.4)

```bash
./upgrade-zookeeper.sh
```

Upgrades one ZooKeeper node at a time. The 3-node ensemble maintains a 2-of-3 quorum throughout, so the cluster stays available. The script:

1. Updates `ZKn_IMAGE` in `.env` to `kafka-sim/zookeeper:3.8.4`
2. Runs `docker compose up -d --no-deps --force-recreate zookeeperN`
3. Polls the `ruok` health check until the node reports `imok`
4. Waits 5 seconds for leader re-election to settle before touching the next node

---

### Step 5 — Rolling Kafka upgrade (2.5.0 → 3.9.1)

```bash
./upgrade-kafka.sh
```

Runs in **two phases** to safely cross the major version boundary:

#### Phase 1 — Image swap (broker by broker)

Each broker is replaced with the 3.9.1 image but starts with:

```
inter.broker.protocol.version=2.5
```

This lets the new broker communicate with any remaining 2.5.0 brokers still in the cluster during the mixed-version window. Partitions re-elect leaders automatically as each broker restarts.

#### Phase 2 — Protocol version bump (broker by broker)

Once all 5 brokers are running 3.9.1, a second rolling restart clears the `inter.broker.protocol.version` pin. Kafka 3.9.1 then defaults to protocol version `3.9`, unlocking new protocol features.

> **Note:** `log.message.format.version` (present in Kafka 2.5.0) was removed in Kafka 3.0. The 3.9.1 entrypoint intentionally omits it.

---

### Step 6 — Verify data integrity (after upgrade)

```bash
./verify-data.sh
```

Consumes all messages from `demo-migration-topic` on the upgraded cluster and compares them against the seed reference:

1. Reads `data/seed-messages.txt` to get the expected message count and content
2. Runs `kafka-console-consumer --from-beginning --max-messages N` on Kafka 3.9.1
3. Sorts both sets (messages may arrive in a different partition interleaving order) and diffs them
4. Prints `PASS` if all messages match, `FAIL` with a diff if anything is missing or changed

Expected output:

```
======================================================================
 Verifying data integrity — Kafka 3.9.1 / ZooKeeper 3.8.4
======================================================================

  Topic         : demo-migration-topic
  Expected msgs : 50

Consuming 50 messages from the beginning...
Received 50 messages.

======================================================================
 PASS: All 50 messages verified — no data loss!
======================================================================
```

---

## Resetting the simulation

To tear everything down and start from scratch:

```bash
docker compose down -v   # removes containers AND volumes (all broker/ZK data)
```

Then reset `.env` to the initial versions:

```
ZK1_IMAGE=kafka-sim/zookeeper:3.5.8
ZK2_IMAGE=kafka-sim/zookeeper:3.5.8
ZK3_IMAGE=kafka-sim/zookeeper:3.5.8
KAFKA1_IMAGE=kafka-sim/kafka:2.5.0
...
KAFKA1_PROTOCOL_VERSION=2.5
...
```

The built images are reusable — you do not need to re-run `build-images.sh`.

---

## Technical notes

### Java 17 on Ubuntu 18.04

Ubuntu 18.04's default APT repositories do not include OpenJDK 17. The Dockerfiles add the `ppa:openjdk-r/ppa` repository to install `openjdk-17-jre-headless`.

### Java 17 compatibility flags

Kafka 2.5.0 and ZooKeeper 3.5.8 were released before Java 17's strict module encapsulation. Their entrypoints export `--add-opens` flags to restore the reflective access they require:

**ZooKeeper 3.5.8** (Netty 3.x accesses internal NIO classes):
```bash
export JVMFLAGS="\
  --add-opens=java.base/java.lang=ALL-UNNAMED \
  --add-opens=java.base/java.io=ALL-UNNAMED \
  --add-opens=java.base/java.nio=ALL-UNNAMED \
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
```

**Kafka 2.5.0** (various internal JDK API accesses):
```bash
export KAFKA_OPTS="\
  --add-opens=java.base/java.lang=ALL-UNNAMED \
  --add-opens=java.base/java.nio=ALL-UNNAMED \
  ..."
```

ZooKeeper 3.8.4 and Kafka 3.9.1 are fully compatible with Java 17 and require no flags.

### How `.env` drives the rolling upgrade

`docker-compose.yml` reads per-node image variables from `.env`:

```yaml
zookeeper1:
  image: ${ZK1_IMAGE:-kafka-sim/zookeeper:3.5.8}

kafka1:
  image: ${KAFKA1_IMAGE:-kafka-sim/kafka:2.5.0}
```

The upgrade scripts update one variable at a time and run `docker compose up -d --no-deps --force-recreate <service>`, which recreates only that container while leaving all others untouched.
