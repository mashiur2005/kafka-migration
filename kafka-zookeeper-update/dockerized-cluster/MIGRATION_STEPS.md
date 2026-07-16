# Rolling Upgrade Steps: Kafka 2.5.0 / ZooKeeper 3.5.8 → Kafka 3.9.1 / ZooKeeper 3.8.4

```bash
cd dockerized-cluster
```

---

## Step 1 — Build all Docker images

```bash
./build-images.sh
```

One-time step. Downloads ZK 3.5.8, ZK 3.8.4, Kafka 2.5.0, Kafka 3.9.1 tarballs and bakes them into Ubuntu 18.04 images.

---

## Step 2 — Start the initial cluster

```bash
docker compose up -d
```

Starts 3× ZooKeeper 3.5.8 + 5× Kafka 2.5.0. Wait until all containers show `(healthy)`:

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

---

## Step 3 — Seed demo data (before any upgrade)

```bash
./seed-data.sh
```

Creates topic `demo-migration-topic` (3 partitions, replication factor 3) and produces 50 random messages on the initial cluster. Saves them to `data/seed-messages.txt` as the ground truth for the post-upgrade integrity check.

---

## Step 4 — Rolling ZooKeeper upgrade: 3.5.8 → 3.8.4

```bash
./upgrade-zookeeper.sh
```

Replaces zookeeper1 → zookeeper2 → zookeeper3 one at a time. The ensemble stays available (2-of-3 quorum) throughout. Each node must pass its `ruok` health check before the next one is touched.

---

## Step 5 — Rolling Kafka upgrade: 2.5.0 → 3.9.1

```bash
./upgrade-kafka.sh
```

Runs in two phases:

**Phase 1 — Image swap (broker by broker)**

Replaces kafka1 → kafka5 one at a time with the 3.9.1 image. Each new broker starts with:

```
inter.broker.protocol.version=2.5
```

This keeps mixed-version brokers (3.9.1 and 2.5.0) able to communicate during the transition window.

**Phase 2 — Protocol version bump (broker by broker)**

Once all 5 brokers are on 3.9.1, a second rolling restart clears the protocol version pin. Kafka 3.9.1 then defaults to protocol `3.9`, unlocking all new features.

---

## Step 6 — Verify data integrity

```bash
./verify-data.sh
```

Consumes all messages from `demo-migration-topic` on the upgraded cluster and compares them against `data/seed-messages.txt`. Prints `PASS` if all 50 messages are intact, `FAIL` with a diff if anything is missing.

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

## Summary

| Step | Command                    | What it does                                  | Duration (approx) |
|------|----------------------------|-----------------------------------------------|-------------------|
| 1    | `./build-images.sh`        | Build all 4 Docker images                     | 5–10 min          |
| 2    | `docker compose up -d`     | Start initial cluster (ZK 3.5.8 + Kafka 2.5.0) | 1–2 min           |
| 3    | `./seed-data.sh`           | Create topic + produce 50 messages            | ~30 sec           |
| 4    | `./upgrade-zookeeper.sh`   | Roll ZooKeeper 3.5.8 → 3.8.4 node by node    | ~1 min            |
| 5    | `./upgrade-kafka.sh`       | Roll Kafka 2.5.0 → 3.9.1 in two phases       | 5–8 min           |
| 6    | `./verify-data.sh`         | Confirm all 50 messages survived the upgrade  | ~30 sec           |

---

## Reset and re-run

To tear everything down and start from scratch:

```bash
docker compose down -v
```

This removes all containers and volumes (all broker and ZooKeeper data is wiped). The built images are reusable — `build-images.sh` does not need to be re-run.

Restore `.env` to the initial versions before running `docker compose up -d` again:

```env
ZK1_IMAGE=kafka-sim/zookeeper:3.5.8
ZK2_IMAGE=kafka-sim/zookeeper:3.5.8
ZK3_IMAGE=kafka-sim/zookeeper:3.5.8

KAFKA1_IMAGE=kafka-sim/kafka:2.5.0
KAFKA2_IMAGE=kafka-sim/kafka:2.5.0
KAFKA3_IMAGE=kafka-sim/kafka:2.5.0
KAFKA4_IMAGE=kafka-sim/kafka:2.5.0
KAFKA5_IMAGE=kafka-sim/kafka:2.5.0

KAFKA1_PROTOCOL_VERSION=2.5
KAFKA2_PROTOCOL_VERSION=2.5
KAFKA3_PROTOCOL_VERSION=2.5
KAFKA4_PROTOCOL_VERSION=2.5
KAFKA5_PROTOCOL_VERSION=2.5
```
