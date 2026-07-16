# ZooKeeper + Kafka Cluster on Docker

A fully containerised Apache Kafka cluster backed by a ZooKeeper ensemble, built on Ubuntu 24.04 LTS with OpenJDK 17. All broker and ZooKeeper data is persisted on the local machine under a configurable path (default: `/Users/mashiur/backup1/`).

---

## Versions

| Component  | Version   |
|------------|-----------|
| Ubuntu     | 24.04 LTS |
| OpenJDK    | 17        |
| ZooKeeper  | 3.8.4     |
| Kafka      | 3.9.1 (Scala 2.13) |

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│  Docker network: brkzk-net                                      │
│                                                                 │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐            │
│  │ zookeeper-1 │  │ zookeeper-2 │  │ zookeeper-3 │            │
│  │  myid = 1   │  │  myid = 2   │  │  myid = 3   │            │
│  │  port 2181  │  │  port 2181  │  │  port 2181  │            │
│  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘            │
│         └────────────────┴────────────────┘                    │
│                        ZK quorum                               │
│                                                                 │
│  ┌────────┐ ┌────────┐ ┌────────┐ ┌────────┐ ┌────────┐       │
│  │kafka-1 │ │kafka-2 │ │kafka-3 │ │kafka-4 │ │kafka-5 │       │
│  │ id=1   │ │ id=2   │ │ id=3   │ │ id=4   │ │ id=5   │       │
│  │ :9092  │ │ :9092  │ │ :9092  │ │ :9092  │ │ :9092  │       │
│  └────────┘ └────────┘ └────────┘ └────────┘ └────────┘       │
└─────────────────────────────────────────────────────────────────┘
```

- **3 ZooKeeper nodes** form a quorum (requires 2/3 for leader election)
- **5 Kafka brokers** connect to all 3 ZooKeeper nodes
- Default replication factor: **3**, minimum in-sync replicas: **2**
- Default partitions per topic: **3**

---

## Configuration

All runtime settings live in a single `.env` file in the project root. Edit this file before running `docker compose up` or `./verify.sh`.

```dotenv
# .env
BACKUP_DIR=/Users/mashiur/backup1
```

| Variable | Default | Description |
|----------|---------|-------------|
| `BACKUP_DIR` | `/Users/mashiur/backup1` | Absolute path on the host where all ZooKeeper and Kafka data is stored |

**How it is applied:**

- `docker-compose.yml` reads `${BACKUP_DIR}` via Docker Compose's automatic `.env` loading
- `verify.sh` sources `.env` at startup, then allows a shell-level override if you export `BACKUP_DIR` before running the script

**Override without editing `.env`:**

```bash
# one-off override for a single run
BACKUP_DIR=/tmp/kafka-test ./verify.sh

# or export it for the current shell session
export BACKUP_DIR=/mnt/data/kafka
docker compose up --build -d
```

**Create the required subdirectories for a new path:**

```bash
BACKUP_DIR=/your/new/path
for node in zookeeper-1 zookeeper-2 zookeeper-3; do
  mkdir -p "${BACKUP_DIR}/${node}/data" "${BACKUP_DIR}/${node}/logs"
done
for node in kafka-1 kafka-2 kafka-3 kafka-4 kafka-5; do
  mkdir -p "${BACKUP_DIR}/${node}/data" "${BACKUP_DIR}/${node}/logs"
done
```

---

## Project Structure

```
backup-restore-zk-kafka-docker/
├── .env                          # ← single place to set BACKUP_DIR (and future settings)
├── Dockerfile.zookeeper          # Ubuntu 24.04 + JDK 17 + ZooKeeper 3.8.4
├── Dockerfile.kafka              # Ubuntu 24.04 + JDK 17 + Kafka 3.9.1
├── docker-compose.yml            # 3 ZK nodes + 5 Kafka brokers (reads .env automatically)
├── verify.sh                     # Build, verify, and teardown script (sources .env)
├── zookeeper-3.8.4/
│   └── entrypoint.sh             # Writes zoo.cfg + myid, starts ZK
└── kafka-3.9.1/
    └── entrypoint.sh             # Writes server.properties, starts broker
```

---

## Local Storage Layout

All data is persisted on the host machine at `$BACKUP_DIR` (default `/Users/mashiur/backup1/`):

```
$BACKUP_DIR/
├── zookeeper-1/
│   ├── data/          # ZK snapshots, myid file
│   └── logs/          # ZK transaction logs
├── zookeeper-2/
│   ├── data/
│   └── logs/
├── zookeeper-3/
│   ├── data/
│   └── logs/
├── kafka-1/
│   ├── data/          # Kafka log segments
│   └── logs/          # Kafka application logs
├── kafka-2/  ...
├── kafka-3/  ...
├── kafka-4/  ...
└── kafka-5/  ...
```

---

## Port Mappings

All services expose ports on the host machine as follows:

### ZooKeeper

| Container    | Internal port | Host port |
|--------------|---------------|-----------|
| zookeeper-1  | 2181          | **32181** |
| zookeeper-2  | 2181          | **32182** |
| zookeeper-3  | 2181          | **32183** |

Peer ports `2888` (data sync) and `3888` (leader election) are internal only.

### Kafka Brokers

Each broker listens on two endpoints:

| Container | Internal (inter-broker) | Host (external clients) |
|-----------|-------------------------|-------------------------|
| kafka-1   | `kafka-1:9092`          | `localhost:32092`       |
| kafka-2   | `kafka-2:9092`          | `localhost:32093`       |
| kafka-3   | `kafka-3:9092`          | `localhost:32094`       |
| kafka-4   | `kafka-4:9092`          | `localhost:32095`       |
| kafka-5   | `kafka-5:9092`          | `localhost:32096`       |

- **`PLAINTEXT`** listener — used for inter-broker communication on port `9092` (Docker internal)
- **`PLAINTEXT_HOST`** listener — used for clients connecting from the host machine on ports `32092-32096`

---

## Prerequisites

- Docker Engine 24+ with Compose v2
- `nc` (netcat) installed on the host for the verify script
- Approx. 2 GB free disk space for images
- `BACKUP_DIR` set in `.env` (defaults to `/Users/mashiur/backup1`) and its subdirectories created (see **Configuration** above)

---

## Quick Start

### 1. Build and start everything

```bash
docker compose up --build -d
```

ZooKeeper nodes start first and wait for quorum. Kafka brokers start only after all three ZooKeeper nodes pass their healthcheck.

### 2. Verify the cluster

```bash
./verify.sh
```

The script handles the full lifecycle automatically:
1. Builds images and starts all containers
2. Waits 60 seconds for ZooKeeper quorum and Kafka broker registration
3. Runs all verification checks including a full producer/consumer smoke test
4. Tears down the cluster when done

### 3. Stop and remove containers (manual)

```bash
docker compose down
```

Data in `$BACKUP_DIR` is preserved across restarts.

---

## verify.sh — Check Sections

The script runs **63 checks** across 10 sections, then tears the cluster down. Total runtime is approximately 3–4 minutes (dominated by the 60 s initialisation wait and the consumer timeout).

| # | Section | Checks | What is verified |
|---|---------|--------|-----------------|
| 0 | Build & Start | 2 | Docker daemon alive; `docker compose up --build -d` succeeds |
| 1 | Local Storage Directories | 16 | All 16 `data`/`logs` dirs exist under `$BACKUP_DIR` |
| 2 | Container State | 3 | All 8 containers are `running`; ZK nodes must be `healthy` (PASS), Kafka nodes emit a non-fatal WARN if still in healthcheck `start_period` |
| 3 | ZooKeeper Health | 7 | `ruok → imok` per node (×3); `stat` confirms mode per node (×3); quorum has exactly 1 leader (×1) |
| 4 | Broker Registrations | 6 | `/brokers/ids` in ZooKeeper lists all 5 broker IDs `[1 2 3 4 5]` |
| 5 | Kafka Broker API | 5 | Each broker responds to `kafka-broker-api-versions.sh` on its internal port |
| 6 | Kafka Cluster Metadata | 1 | All 5 brokers visible across the internal Docker network |
| 7 | Host Port Accessibility | 8 | All 8 host ports reachable via `nc` from the host machine |
| 8 | Data Directory Activity | 8 | ZK `myid` files written; Kafka data dirs contain log segment files |
| 9 | Producer / Consumer Smoke Test | 7 | End-to-end message flow — see detail below |
| — | Teardown | — | `docker compose down` removes all containers and the `brkzk-net` network |

Exit code `0` = all checks passed. Exit code `1` = one or more checks failed. Safe to use in CI.

### Section 9 — Producer / Consumer Smoke Test

This section creates a short-lived test topic, sends messages through a real producer, reads them back through a real consumer, verifies content, then cleans up.

| Sub-step | Action | Pass condition |
|----------|--------|----------------|
| 9a | Create topic `verify-smoke-test` (3 partitions, RF=3) | Topic reports `created` or `already exists` |
| 9b | Describe topic | All 3 partitions have at least one in-sync replica |
| 9c | Produce 10 messages (`smoke-test-message-1` … `smoke-test-message-10`) via `kafka-console-producer.sh` | Producer exits cleanly |
| 9d | Consume from beginning (`--max-messages 10 --timeout-ms 30000`) | All 10 messages received (`consumed == 10`) |
| 9e | Spot-check first message from the same captured output | `smoke-test-message-1` present |
| 9f | Spot-check last message from the same captured output | `smoke-test-message-10` present |
| 9g | Delete topic `verify-smoke-test` | Topic deleted; cluster left clean |

> **Note:** A 3-second pause is inserted between produce (9c) and consume (9d) to ensure all messages are fully committed before the consumer starts. The consumer runs once and its output is stored in a variable; both the count check and the spot-check read from that same capture to avoid race conditions between two separate consumer calls.

---

## Kafka Configuration Defaults

| Parameter | Value |
|-----------|-------|
| `num.partitions` | 3 |
| `default.replication.factor` | 3 |
| `min.insync.replicas` | 2 |
| `offsets.topic.replication.factor` | 3 |
| `transaction.state.log.replication.factor` | 3 |
| `transaction.state.log.min.isr` | 2 |
| `log.retention.hours` | 168 (7 days) |
| `log.segment.bytes` | 1 GB |
| `zookeeper.connection.timeout.ms` | 18000 |

All parameters can be overridden via environment variables in `docker-compose.yml`.

---

## ZooKeeper Configuration Defaults

| Parameter | Value |
|-----------|-------|
| `tickTime` | 2000 ms |
| `initLimit` | 10 ticks |
| `syncLimit` | 5 ticks |
| `maxClientCnxns` | 60 |
| `autopurge.snapRetainCount` | 3 |
| `autopurge.purgeInterval` | 1 hour |
| `quorumListenOnAllIPs` | true |
| `4lw.commands.whitelist` | `mntr,conf,ruok,stat` |

`quorumListenOnAllIPs=true` is required so ZooKeeper binds its election port (`3888`) on `0.0.0.0` rather than its own hostname, which is necessary inside Docker.

---

## Connecting from the Host

### ZooKeeper CLI

```bash
# Connect to any ZK node
docker exec -it zookeeper-1 /opt/zookeeper-3.8.4/bin/zkCli.sh -server localhost:2181

# List registered Kafka brokers
docker exec zookeeper-1 /opt/zookeeper-3.8.4/bin/zkCli.sh \
  -server localhost:2181 ls /brokers/ids
```

### Kafka CLI

```bash
# List topics (via host port)
docker exec kafka-1 /opt/kafka-3.9.1/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list

# Create a test topic
docker exec kafka-1 /opt/kafka-3.9.1/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:9092,kafka-2:9092,kafka-3:9092 \
  --create --topic test --partitions 3 --replication-factor 3

# Describe the topic
docker exec kafka-1 /opt/kafka-3.9.1/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:9092 --describe --topic test

# Produce messages
docker exec -it kafka-1 /opt/kafka-3.9.1/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-1:9092 --topic test

# Consume messages
docker exec -it kafka-1 /opt/kafka-3.9.1/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-1:9092 --topic test --from-beginning
```

### Producer / Consumer — manual end-to-end test

Run the following commands in separate terminals to test message flow manually while the cluster is up.

**Step 1 — Create a topic:**
```bash
docker exec kafka-1 /opt/kafka-3.9.1/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:9092,kafka-2:9092,kafka-3:9092 \
  --create --topic my-topic --partitions 3 --replication-factor 3
```

**Step 2 — Start a producer (interactive, type messages and press Enter):**
```bash
docker exec -it kafka-1 /opt/kafka-3.9.1/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-1:9092,kafka-2:9092,kafka-3:9092 \
  --topic my-topic
```

**Step 3 — Start a consumer in a second terminal:**
```bash
docker exec -it kafka-1 /opt/kafka-3.9.1/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-1:9092,kafka-2:9092,kafka-3:9092 \
  --topic my-topic \
  --from-beginning
```

**Step 4 — Pipe messages non-interactively (scripted produce):**
```bash
printf 'hello-world\nfoo\nbar\n' | \
  docker exec -i kafka-1 /opt/kafka-3.9.1/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-1:9092 --topic my-topic
```

**Step 5 — Consume a fixed number of messages and exit:**
```bash
docker exec kafka-1 /opt/kafka-3.9.1/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-1:9092 \
  --topic my-topic \
  --from-beginning \
  --max-messages 3 \
  --timeout-ms 10000
```

**Step 6 — Check consumer group lag:**
```bash
docker exec kafka-1 /opt/kafka-3.9.1/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-1:9092 \
  --describe --all-groups
```

### From the host machine (external clients)

Use the `PLAINTEXT_HOST` bootstrap servers:

```
bootstrap.servers=localhost:32092,localhost:32093,localhost:32094,localhost:32095,localhost:32096
```

---

## Troubleshooting

### ZooKeeper fails to bind election port
**Symptom:** `java.net.SocketException: Unresolved address` on port 3888.  
**Cause:** ZK tries to bind on its own hostname, which isn't resolved on a misconfigured network.  
**Fix:** `quorumListenOnAllIPs=true` is already set in the entrypoint.

### Network name conflict
**Symptom:** `a network with name kafka-net exists but was not created for project`.  
**Cause:** Another Docker project uses a network with the same name.  
**Fix:** This project uses the unique name `brkzk-net`.

### Kafka fails to start (`No such file or directory` for `java`)
**Symptom:** `kafka-run-class.sh: No such file or directory` referencing `/usr/lib/jvm/java-17-openjdk-amd64`.  
**Cause:** On ARM64 hosts (Apple Silicon) the JDK installs to `java-17-openjdk-arm64`.  
**Fix:** Both Dockerfiles create an arch-agnostic symlink at `/usr/lib/jvm/java-17-openjdk` pointing to the real installation, and `JAVA_HOME` is set to that symlink.

### Port conflicts
**Symptom:** `Bind for 0.0.0.0:<port> failed: port is already allocated`.  
**Cause:** Another container or service is using the same host port.  
**Fix:** This project uses the `32xxx` port range (32181–32183 for ZK, 32092–32096 for Kafka) to avoid conflicts with common defaults.

### Brokers show as `restarting` during verify
**Symptom:** Kafka containers restart immediately after starting.  
**Cause:** Containers may still be initialising. The verify script waits 60 seconds after `docker compose up`.  
**Fix:** If the issue persists, check logs: `docker logs kafka-1`.

---

## Download URLs

| Component | URL |
|-----------|-----|
| ZooKeeper 3.8.4 | https://archive.apache.org/dist/zookeeper/zookeeper-3.8.4/apache-zookeeper-3.8.4-bin.tar.gz |
| Kafka 3.9.1 | https://archive.apache.org/dist/kafka/3.9.1/kafka_2.13-3.9.1.tgz |
