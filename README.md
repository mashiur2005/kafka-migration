# Kafka Migration

A collection of local, Docker-based playgrounds and plans for practising Apache Kafka
operational and migration tasks: rolling version upgrades, ZooKeeper → KRaft migration,
backup/restore, SASL/TLS security hardening, and cloud (GCP) deployment.

Each top-level directory is a self-contained project with its own `README.md` / plan —
follow the links below for setup and usage instructions.

---

## Projects

### [`zookeepr-to-kraft/`](zookeepr-to-kraft/README.md)
Docker environment for practising a live, rolling migration of a 5-broker Kafka 3.9.1
cluster from ZooKeeper mode to KRaft mode using the bridging/migration feature
(KIP-833). Includes a 3-node ZooKeeper cluster, 3 KRaft controllers, 5 brokers, and a
step-by-step [migration plan](zookeepr-to-kraft/plan/ReadMe.md) with rollback notes.

### [`kafka-zookeeper-update/dockerized-cluster/`](kafka-zookeeper-update/dockerized-cluster/README.md)
Simulates a production-style **rolling upgrade** of a Kafka + ZooKeeper cluster:
ZooKeeper 3.5.8 → 3.8.4 and Kafka 2.5.0 → 3.9.1, on Ubuntu 18.04 images. Includes
scripts to build images, seed demo data, perform the rolling upgrades, and verify no
data loss afterward. See also [MIGRATION_STEPS.md](kafka-zookeeper-update/dockerized-cluster/MIGRATION_STEPS.md).

### [`SASL_PLAIN_WITH_TLS/`](SASL_PLAIN_WITH_TLS/README.md)
Dockerised Kafka 3.9.1 cluster in **KRaft mode** (no ZooKeeper) with two selectable
security modes: PLAINTEXT (step 1) and SASL_PLAIN + TLS with ACLs via
`StandardAuthorizer` (step 2). Includes cert generation scripts, verify scripts, and
Scala producer/consumer/streams clients under `scala-clients/`.

### [`backup-restore-zk-kafka-docker/`](backup-restore-zk-kafka-docker/README.md)
Fully containerised Kafka + ZooKeeper cluster (3 ZK nodes, 5 brokers) on Ubuntu 24.04 /
OpenJDK 17, used to exercise backup/restore of broker and ZooKeeper data persisted to
a configurable local path. Includes a `verify.sh` with 63 automated checks covering
cluster health, storage, and an end-to-end producer/consumer smoke test.

### [`backup-and-restore-test/`](backup-and-restore-test/plan/ReadMe.md)
Lightweight manual plan (plus captured commands) for backing up and restoring
ZooKeeper and broker data directories on a local machine using `tar`.

### [`replicate-in-gcloud/`](replicate-in-gcloud/plan/ReadMe.md)
Notes and `gcloud` commands for replicating a Kafka/ZooKeeper cluster setup on Google
Cloud (VPC, subnet, firewall rules, IAP SSH access, VM provisioning).

---

## Other files

- `necessary_info.txt` — scratch notes and Kafka CLI commands used for ad-hoc topic
  inspection/migration against real (Varner Cloud) topics — not part of any project
  above, kept for reference.

---

## Prerequisites (general)

Most projects require:
- Docker Desktop or Docker Engine + Compose v2
- `nc` (netcat) for health-check scripts
- Sufficient free disk space for Kafka/ZooKeeper Docker images (varies per project)

See each project's own README for exact requirements, port mappings, and quick-start
commands.
