# Kafka ZooKeeper-to-KRaft Migration Plan

## Overview

This document describes the live, rolling migration of a 5-broker Kafka 3.9.1 cluster
from ZooKeeper mode to KRaft (Kafka Raft Metadata) mode using the Kafka bridging/migration
feature introduced in KIP-833.

Migration proceeds in two phases:

| Phase | Label  | What changes |
|-------|--------|--------------|
| 1     | step2  | KRaft controllers deployed, brokers operate in dual ZK+KRaft mode |
| 2     | step3  | ZooKeeper fully dropped, cluster is pure KRaft |

---

## Current State (step1)

- **ZooKeeper**: 3-node cluster (`zk1:2181`, `zk2:2181`, `zk3:2181`) running ZooKeeper 3.8.6.
- **Kafka brokers**: 5 brokers (IDs 1–5), Kafka 3.9.1, all configured in classic ZooKeeper mode.
- Broker ports on host: `19092` (broker1) … `59092` (broker5).
- Network: Docker bridge `kafka-net`.

---

## Prerequisites

### 1. Confirm the cluster is healthy

```bash
# All 5 brokers should respond
docker exec broker1 /opt/kafka/bin/kafka-broker-api-versions.sh \
  --bootstrap-server localhost:9092 2>/dev/null | grep "id:"
```

### 2. Retrieve the Cluster ID from ZooKeeper

The Cluster ID was generated when the ZooKeeper-based cluster was first formatted.
You **must** use the same ID when formatting the KRaft controller storage — otherwise
the brokers will refuse to join the controller quorum.

```bash
# Option A — query ZooKeeper directly (requires jq or manual parsing)
docker exec zk1 /opt/zookeeper/bin/zkCli.sh -server localhost:2181 get /cluster/id 2>/dev/null \
  | grep '"version"'
# The "id" field in the JSON output is your CLUSTER_ID.

# Option B — via a running broker
docker exec broker1 /opt/kafka/bin/kafka-storage.sh info \
  -c /config/step1/broker.properties 2>/dev/null \
  | grep -i "cluster.id"
```

Export the value for the scripts below:

```bash
export CLUSTER_ID="<paste-cluster-id-here>"
```

---

## Step 2: Deploy KRaft Controllers and Enable Migration Mode

In this step three dedicated KRaft controllers are brought up alongside the existing
ZooKeeper cluster. The brokers are restarted with migration-mode configuration that
keeps ZooKeeper connections open while also registering with the KRaft quorum.

### 2.1 Start the KRaft controllers

The `start.sh` script formats controller storage on first run (using `kafka-storage.sh
format`) and then starts each controller sequentially, waiting for its port to open
before proceeding to the next.

```bash
cd kraft-controllers
CLUSTER_ID="${CLUSTER_ID}" STEP=step2 ./start.sh
```

**What to verify after this step:**

```bash
# All three controller ports should be open on the host
nc -z localhost 19093 && echo "controller1 OK"
nc -z localhost 29093 && echo "controller2 OK"
nc -z localhost 39093 && echo "controller3 OK"

# Check that a KRaft quorum leader has been elected (look for "Leader: 6" or 7 or 8)
docker exec controller1 /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-controller localhost:9093 describe --status
  
docker exec controller1 /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-controller localhost:9093 describe --replication
```

Expected: `LeaderId` is 6, 7, or 8. `MigrationState` is **not present yet** at this point —
it only appears after the brokers re-register in step2.

> **Important:** Do NOT proceed to step 2.2 until you have confirmed the ZK brokers are
> still healthy and registered in ZooKeeper:
> ```bash
> docker exec zk1 /opt/zookeeper/bin/zkCli.sh -server localhost:2181 ls /brokers/ids
> # Must show all 5 broker IDs: [1, 2, 3, 4, 5]
> ```
> If `/brokers/ids` is empty, the step2 brokers will fail with `BROKER_ID_NOT_REGISTERED`.
> Roll the brokers back to step1 first and wait for them to re-register in ZK before continuing.

### 2.2 Restart brokers in migration mode (step2)

> **Important:** The step2 broker configs (`brokerN/config/step2/broker.properties`) must
> **not** contain a `process.roles=broker` line. That setting makes the broker start as a
> pure KRaft `BrokerServer`, which does not connect to ZooKeeper and does not set the
> `isMigratingZkBroker` flag in its registration request. The controller will return
> `BROKER_ID_NOT_REGISTERED` and the migration driver will stay stuck in `WAIT_FOR_BROKERS`
> indefinitely. The step2 broker must run as a ZK-mode `KafkaServer` — it keeps the
> ZooKeeper settings and gains the KRaft controller settings, but has no `process.roles`.

Roll through the brokers one at a time. Each restart takes only a few seconds; the
remaining brokers continue serving traffic during the rolling restart.

```bash
cd kafka-broker-391
STEP=step2 docker compose up --build -d broker1
# Wait for broker1 to rejoin, then continue
STEP=step2 docker compose up --build -d broker2
STEP=step2 docker compose up --build -d broker3
STEP=step2 docker compose up --build -d broker4
STEP=step2 docker compose up --build -d broker5
```

Or restart all brokers at once if your application tolerates a brief leader election:

```bash
cd kafka-broker-391
STEP=step2 docker compose up --build -d
```

**What to verify after this step:**

```bash
# Brokers should still respond on their original ports
docker exec broker1 /opt/kafka/bin/kafka-broker-api-versions.sh \
  --bootstrap-server localhost:9092

# Confirm each broker started in ZK migration mode (must show isZkBroker=true and RUNNING)
docker logs broker1 2>/dev/null | grep "isZkBroker" | tail -3

# Check migration progress from the controller log — the driver should reach DUAL_WRITE.
# kafka-metadata-quorum.sh describe --status does not expose MigrationState in Kafka 3.9.1.
docker logs controller1 2>/dev/null | grep "KRaftMigrationDriver" | grep "transitioning" | tail -10
# Expected final transitions:
#   ... WAIT_FOR_BROKERS to BECOME_CONTROLLER
#   ... BECOME_CONTROLLER to ZK_MIGRATION
#   ... ZK_MIGRATION to SYNC_KRAFT_TO_ZK
#   ... SYNC_KRAFT_TO_ZK to KRAFT_CONTROLLER_TO_BROKER_COMM
#   ... KRAFT_CONTROLLER_TO_BROKER_COMM to DUAL_WRITE

# Produce and consume a test message to confirm the cluster is serving data
docker exec broker1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic migration-smoke-test
# type a message, then Ctrl+C

docker exec broker1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic migration-smoke-test \
  --from-beginning --max-messages 1
```

---

## Step 3: Complete Migration — Pure KRaft

Once the controller log shows the migration driver reaching `DUAL_WRITE` state (see the
step 2.2 verification commands above), ZooKeeper can be dropped.

### 3.1 Restart KRaft controllers in step3 (no ZooKeeper config)

```bash
cd kraft-controllers
./stop.sh
CLUSTER_ID=<CLUSTER_ID> STEP=step3 ./start.sh
```

**What to verify:**

```bash
docker exec controller1 /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-controller localhost:9093 describe --status
# Quorum should be healthy (LeaderId 6/7/8, MaxFollowerLag 0)
# MigrationState does not appear in this output for Kafka 3.9.1 regardless of migration
# state — its absence here does not indicate success or failure.
#
# CurrentObservers will still list all 5 step2 brokers at this point — that is expected.
# They maintain their KRaft Raft connection while waiting for their own step3 restart.

# Confirm no migration driver initialised in the step3 controllers
docker logs controller1 2>/dev/null | grep "KRaftMigrationDriver" | grep "transitioning" | tail -5 # this did not work (Mashiur)
# Should show only the DUAL_WRITE transition recorded during step2.
# No new migration log lines appear after the step3 restart — that silence confirms
# the migration driver did not start because there is no ZooKeeper config.
```

### 3.2 Restart brokers in step3 (no ZooKeeper config)

```bash
cd kafka-broker-391

# Rolling restart (safer for production — do one at a time):
STEP=step3 docker compose up --build -d broker1
STEP=step3 docker compose up --build -d broker2
STEP=step3 docker compose up --build -d broker3
STEP=step3 docker compose up --build -d broker4
STEP=step3 docker compose up --build -d broker5

# Or all at once:
STEP=step3 docker compose up --build -d
```

**What to verify after each broker restart:**

```bash
# The broker must start as BrokerServer (pure KRaft), NOT KafkaServer (ZK mode).
# Replace brokerN with the broker you just restarted.
docker logs brokerN 2>/dev/null | grep -E "BrokerServer.*STARTED|BrokerLifecycleManager.*RUNNING" | tail -3
# Expected:
#   [BrokerLifecycleManager id=N] The broker has been unfenced. Transitioning from RECOVERY to RUNNING.
#   [BrokerServer id=N] Transition from STARTING to STARTED
#
# If you see KafkaServer or isZkBroker=true the broker is still running the step2 config.
```

### 3.3 Verify the cluster is fully on KRaft

```bash
# Brokers respond on their original ports
docker exec broker1 /opt/kafka/bin/kafka-broker-api-versions.sh \
  --bootstrap-server localhost:9092

# Check quorum — all 5 brokers should appear in CurrentObservers, MaxFollowerLag should be 0
docker exec controller1 /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-controller localhost:9093 describe --status

# List topics to confirm metadata is intact
docker exec broker1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list

# Produce and consume to confirm end-to-end
docker exec broker1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic migration-smoke-test
docker exec broker1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic migration-smoke-test \
  --from-beginning --max-messages 2
```

### 3.4 Stop ZooKeeper

Once you have confirmed the cluster is healthy in pure KRaft mode, the ZooKeeper
cluster can be shut down permanently.

```bash
cd zk-386
./stop.sh
```

The ZooKeeper data directories can be archived or deleted after a suitable retention
window (recommended: keep for at least 24 hours post-migration as a safety net).

**What to verify after stopping ZooKeeper:**

```bash
# Confirm no ZK containers are running
docker ps --format "{{.Names}}" | grep zk
# Should return nothing

# Confirm the cluster still serves traffic without ZooKeeper
docker exec broker1 /opt/kafka/bin/kafka-broker-api-versions.sh \
  --bootstrap-server localhost:9092 2>/dev/null | grep "id:"
# All 5 broker IDs should respond

docker exec broker1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list 2>/dev/null
# All topics should be present
```

---

## Rollback Notes

### Rolling back from step2 to step1

The step2 brokers still hold all ZooKeeper connections. To roll back:

1. Stop the brokers:
   ```bash
   cd kafka-broker-391 && ./stop.sh
   ```
2. Stop the KRaft controllers:
   ```bash
   cd kraft-controllers && ./stop.sh
   ```
3. **Delete the KRaft controller data directories** (they contain a partially-migrated
   metadata snapshot that is incompatible with step1 brokers):
   ```bash
   rm -rf kraft-controllers/controller1/data/*
   rm -rf kraft-controllers/controller2/data/*
   rm -rf kraft-controllers/controller3/data/*
   ```
4. Restart brokers in step1:
   ```bash
   cd kafka-broker-391 && STEP=step1 ./start.sh
   ```

### Rolling back from step3 to step2

Once brokers and controllers have been restarted in step3 without ZooKeeper settings,
**rollback is not supported** by Kafka. The KRaft metadata log no longer contains
ZooKeeper compatibility markers. Your only recovery path at this point is to restore
from a snapshot/backup taken before the step3 restart.

**Recommended:** Take a full snapshot of all broker and ZooKeeper data directories
before starting step3, and confirm the cluster is healthy in step3 before discarding
those snapshots.

---

## Quick Reference

| Action | Command |
|--------|---------|
| Start controllers (step2) | `CLUSTER_ID=<id> STEP=step2 ./kraft-controllers/start.sh` |
| Stop controllers | `./kraft-controllers/stop.sh` |
| Start brokers (step2) | `cd kafka-broker-391 && STEP=step2 ./start.sh` |
| Start brokers (step3) | `cd kafka-broker-391 && STEP=step3 ./start.sh` |
| Check quorum status | `docker exec controller1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-controller localhost:9093 describe --status` |
| Stop ZooKeeper | `cd zk-386 && ./stop.sh` |
