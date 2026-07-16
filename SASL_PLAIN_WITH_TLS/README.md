# Kafka KRaft Cluster — SASL_PLAIN + TLS Migration

Dockerised Apache Kafka 3.9.1 cluster running in **KRaft mode** (no ZooKeeper).  
Three dedicated controllers + five brokers. Two security modes selectable via a single env var:

| Mode | `KAFKA_STEP` | Security |
|---|---|---|
| Step 1 | `1` | PLAINTEXT — no auth, no encryption |
| Step 2 | `2` | SASL_PLAIN + TLS (PLAIN mechanism over SSL) |

> `KAFKA_STEP=3` is used **internally by `verify-step2.sh`** during the two-phase controller restart
> (see [Two-Phase Startup](#two-phase-startup) below). It is not a standalone operating mode.

---

## Requirements

| Dependency | Version |
|---|---|
| Docker | 20.10+ |
| Docker Compose | v2 (plugin) |
| openssl | any (cert generation, step-2 only) |

---

## Directory Structure

```
.
├── Dockerfile                        # Ubuntu 24.04, OpenJDK 17, Kafka 3.9.1
├── docker-compose.yml                # 3 controllers + 5 brokers
├── .env                              # Cluster ID, KAFKA_STEP, SASL/SSL credentials
│
├── config/
│   ├── step-1/
│   │   ├── controller.properties     # PLAINTEXT controller template
│   │   └── broker.properties         # PLAINTEXT broker template
│   ├── step-2/
│   │   ├── controller.properties     # PLAINTEXT controller template (no authorizer)
│   │   └── broker.properties         # SASL_SSL broker template + StandardAuthorizer
│   └── step-3/
│       ├── controller.properties     # Controller template with StandardAuthorizer enabled
│       │                             # (used only during Phase 2 of verify-step2.sh)
│       └── broker.properties         # Unused — byte-identical to step-2/broker.properties.
│                                     # Brokers are never restarted in Phase 2, so the
│                                     # entrypoint never loads this file (see below).
│
├── scripts/
│   ├── entrypoint.sh                 # Renders template → server.properties, starts Kafka
│   └── generate-certs.sh             # CA + per-node PKCS12 keystores + truststore
│
├── ssl/                              # Generated at runtime by generate-certs.sh (git-ignored)
│   ├── ca.crt / ca.key
│   ├── kafka.truststore.p12
│   └── <node>.server.keystore.p12   # One per broker (5 total; controllers use PLAINTEXT, no certs needed)
│
├── scala-clients/                    # Scala producer/consumer/streams apps (own Gradle project)
│   ├── build.gradle / settings.gradle / gradlew
│   ├── generate-client-cert.sh       # signs a client cert off this project's CA
│   ├── verify-scala-clients.sh       # end-to-end verify: build + producer/consumer/streams
│   ├── src/main/scala/kafkassl/      # ProducerApp, ConsumerApp, StreamsApp, ClientConfig
│   └── ssl/                          # generated, git-ignored — own copy of truststore + client keystore
│
├── verify.sh                         # Step-1 verify: patches .env, restarts cluster, 14 checks
└── verify-step2.sh                   # Step-2 verify: two-phase startup, 20 checks
```

---

## Cluster Topology

| Container | Role | Node ID | Internal Port(s) | Host Port(s) |
|---|---|---|---|---|
| controller1 | controller | 1 | 9095 | — |
| controller2 | controller | 2 | 9095 | — |
| controller3 | controller | 3 | 9095 | — |
| broker1 | broker | 4 | 9092, 9093 | 19092, 19093 |
| broker2 | broker | 5 | 9092, 9093 | 29092, 29093 |
| broker3 | broker | 6 | 9092, 9093 | 39092, 39093 |
| broker4 | broker | 7 | 9092, 9093 | 49092, 49093 |
| broker5 | broker | 8 | 9092, 9093 | 59092, 59093 |

Controller quorum voters: `1@controller1:9095,2@controller2:9095,3@controller3:9095`

### Listener Architecture (step-2/3)

| Port | Listener | Protocol | Purpose |
|---|---|---|---|
| `9092` | `PLAINTEXT` | Plaintext, unauthenticated | Inter-broker traffic (replication, leader/ISR changes). Broker-to-broker only. |
| `9093` | `SASL_SSL` | SASL_PLAIN over mutual TLS | Client-facing listener — all producer/consumer/admin traffic. |
| `9095` | `CONTROLLER` | Plaintext, unauthenticated | KRaft controller quorum traffic (VOTE/FETCH between controllers). Never published to the host. |

> **Inter-broker traffic authenticates as `ANONYMOUS`** on the `PLAINTEXT` listener, so `super.users` includes `User:ANONYMOUS` alongside the SASL admin user (see [Access Control Lists](#access-control-lists-acl)). Ports `19092`/`29092`/... are still published to the host so the same `docker-compose.yml` also serves step-1 (single PLAINTEXT listener). In step-2/3 that means the unauthenticated inter-broker port is technically reachable from the host too — acceptable for local dev/test, but do not publish it in a real deployment.

---

## Quick Start

### Step 1 — PLAINTEXT

```bash
# Build image and run verify (patches .env, restarts cluster, checks all 14 assertions)
bash verify.sh
```

### Step 2 — SASL_PLAIN + TLS

```bash
# 1. Generate SSL certificates (one-time, skips existing files)
bash scripts/generate-certs.sh ./ssl

# 2. Build image and run verify (patches .env, two-phase startup, checks all 20 assertions)
bash verify-step2.sh
```

---

## Two-Phase Startup

Enabling `StandardAuthorizer` on a **fresh** KRaft cluster creates a chicken-and-egg deadlock:

1. Controllers need to form a Raft quorum by exchanging VOTE and FETCH requests.
2. `StandardAuthorizer.authorize()` is called for every request — including VOTE/FETCH.
3. On a fresh cluster, `loadingComplete` is `false` until the first metadata snapshot is committed.
4. Before that snapshot exists, `authorize()` throws `AuthorizerNotReadyException`, which blocks VOTE, which prevents the snapshot from ever being committed.

`verify-step2.sh` breaks the deadlock with a two-phase startup:

**Phase 1 — `KAFKA_STEP=2` (no authorizer on controllers)**

All 8 nodes start. Controllers use `config/step-2/controller.properties` which has no `authorizer.class.name`. The Raft quorum forms freely, metadata is committed to disk, and `loadingComplete` becomes `true` on all controllers.

**Phase 2 — `KAFKA_STEP=3` (StandardAuthorizer on controllers)**

Only the 3 controllers are restarted with `config/step-3/controller.properties`. Because their Raft log already exists on disk, each controller loads its local metadata immediately — `loadingComplete` becomes `true` before processing any incoming VOTE request. The quorum reforms within seconds. Brokers are **never restarted**; they detect the new active controller automatically.

### Post-restart readiness probes

After Phase 2, `verify-step2.sh` runs two readiness probes before executing any test step:

1. **Broker stability** — polls `kafka-broker-api-versions.sh` against all 5 brokers via SASL_SSL, requiring **3 consecutive passes** (2 s apart). When a broker detects the new active controller, its `MetadataLoader` briefly sets `StandardAuthorizer.loadingComplete = false` for ~1–2 s while replaying the snapshot. The consecutive-pass requirement spans this window.

2. **Consumer group coordinator** — runs `kafka-consumer-groups.sh --list` via SASL_SSL. `ApiVersions` (used by probe 1) bypasses the authorizer and succeeds slightly before `FindCoordinator`/`JoinGroup` do. This second probe confirms the full authorizer path is ready before any consumer-group operation is attempted.

---

## Configuration Templates

Templates live in `config/step-{1,2,3}/`. The entrypoint selects the right file at container startup based on `KAFKA_STEP` and `KAFKA_PROCESS_ROLES`, then runs `envsubst` to substitute runtime values.

### Step 1 — `config/step-1/broker.properties`

```properties
node.id=${KAFKA_NODE_ID}
process.roles=broker
listeners=PLAINTEXT://0.0.0.0:9092
advertised.listeners=PLAINTEXT://${HOSTNAME}:9092
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
controller.quorum.voters=${KAFKA_CONTROLLER_QUORUM_VOTERS}
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
log.dirs=/var/kafka/data
num.partitions=3
default.replication.factor=2
min.insync.replicas=2
offsets.topic.replication.factor=2
transaction.state.log.replication.factor=2
transaction.state.log.min.isr=2
log.retention.hours=168
log.segment.bytes=1073741824
log.retention.check.interval.ms=300000
```

### Step 2 — `config/step-2/broker.properties`

```properties
node.id=${KAFKA_NODE_ID}
process.roles=broker
listeners=PLAINTEXT://0.0.0.0:9092,SASL_SSL://0.0.0.0:9093
advertised.listeners=PLAINTEXT://${HOSTNAME}:9092,SASL_SSL://${HOSTNAME}:9093
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,SASL_SSL:SASL_SSL,CONTROLLER:PLAINTEXT
controller.quorum.voters=${KAFKA_CONTROLLER_QUORUM_VOTERS}
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
sasl.enabled.mechanisms=PLAIN
ssl.keystore.type=PKCS12
ssl.keystore.location=/etc/kafka/ssl/${HOSTNAME}.server.keystore.p12
ssl.keystore.password=${KAFKA_SSL_KEYSTORE_PASSWORD}
ssl.key.password=${KAFKA_SSL_KEY_PASSWORD}
ssl.truststore.type=PKCS12
ssl.truststore.location=/etc/kafka/ssl/kafka.truststore.p12
ssl.truststore.password=${KAFKA_SSL_TRUSTSTORE_PASSWORD}
ssl.client.auth=required
ssl.endpoint.identification.algorithm=
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
allow.everyone.if.no.acl.found=false
super.users=User:${KAFKA_SASL_INTER_BROKER_USER};User:ANONYMOUS
log.dirs=/var/kafka/data
num.partitions=3
default.replication.factor=2
min.insync.replicas=2
offsets.topic.replication.factor=2
transaction.state.log.replication.factor=2
transaction.state.log.min.isr=2
log.retention.hours=168
log.segment.bytes=1073741824
log.retention.check.interval.ms=300000
```

> `ssl.endpoint.identification.algorithm=` (blank) disables TLS hostname verification on the
> broker's SSL context entirely. `generate-certs.sh` already signs each broker's certificate
> with `subjectAltName = DNS:<node>,DNS:localhost,IP:127.0.0.1` (see [SSL Certificate
> Generation](#ssl-certificate-generation-scriptsgenerate-certssh)), which matches both the
> Docker Compose service hostname and `localhost` — so hostname verification (`https`, the
> Kafka default) would work as-is. Left blank here as a defensive/legacy setting; safe to
> remove if you want full hostname checking enforced.

### Step 2 — `config/step-2/controller.properties` (Phase 1)

No authorizer — allows the fresh Raft quorum to form without deadlock.

```properties
node.id=${KAFKA_NODE_ID}
process.roles=controller
listeners=CONTROLLER://0.0.0.0:9095
listener.security.protocol.map=CONTROLLER:PLAINTEXT
controller.quorum.voters=${KAFKA_CONTROLLER_QUORUM_VOTERS}
controller.listener.names=CONTROLLER
log.dirs=/var/kafka/data
```

### Step 3 — `config/step-3/controller.properties` (Phase 2)

Used only when controllers are restarted in Phase 2 of `verify-step2.sh`.

```properties
node.id=${KAFKA_NODE_ID}
process.roles=controller
listeners=CONTROLLER://0.0.0.0:9095
listener.security.protocol.map=CONTROLLER:PLAINTEXT
controller.quorum.voters=${KAFKA_CONTROLLER_QUORUM_VOTERS}
controller.listener.names=CONTROLLER
early.start.listeners=CONTROLLER
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
allow.everyone.if.no.acl.found=true
super.users=User:ANONYMOUS
log.dirs=/var/kafka/data
```

> `allow.everyone.if.no.acl.found=true` and `super.users=User:ANONYMOUS` on controllers:
> the CONTROLLER listener is PLAINTEXT so all principals are `ANONYMOUS`. Controllers should
> not enforce client ACLs — that is the broker's responsibility. Forwarded admin requests
> (e.g. `CreateTopics`) carry the original client principal and are authorised by the broker
> before being forwarded.

> `config/step-3/broker.properties` also exists on disk but is **never loaded**. Phase 2 of
> `verify-step2.sh` restarts only `controller1-3` (see [Two-Phase
> Startup](#two-phase-startup)) — no broker process ever starts with `KAFKA_STEP=3`, so the
> entrypoint's `step-${KAFKA_STEP}/${KAFKA_PROCESS_ROLES}.properties` lookup never resolves to
> it. It's byte-identical to `step-2/broker.properties`, kept as a placeholder in case a future
> phase reconfigures brokers too.

---

## Environment Variables

All variables live in `.env` and are passed to every container via `docker-compose.yml`.

| Variable | Default | Description |
|---|---|---|
| `KAFKA_CLUSTER_ID` | *(set once)* | Base64-encoded UUID for the KRaft cluster. Generate with `python3 -c "import base64,uuid; print(base64.urlsafe_b64encode(uuid.uuid4().bytes).rstrip(b'=').decode())"`. Must not change after first boot. |
| `KAFKA_STEP` | `1` | `1` = PLAINTEXT, `2` = SASL_PLAIN+TLS. Set to `3` internally by `verify-step2.sh` during Phase 2. |
| `KAFKA_SASL_INTER_BROKER_USER` | `admin` | Admin username granted `super.users` on the SASL_SSL client listener. Named for its original inter-broker-auth role; inter-broker traffic is now `PLAINTEXT` (see [Listener Architecture](#listener-architecture-step-23)) so this is now just the admin SASL user. |
| `KAFKA_SASL_INTER_BROKER_PASSWORD` | `admin-secret` | Password for `KAFKA_SASL_INTER_BROKER_USER` |
| `KAFKA_SASL_ACL_TEST_USER` | `client` | Username used in ACL enforcement tests (verify-step2.sh) |
| `KAFKA_SASL_ACL_TEST_PASSWORD` | `client-secret` | Password for the ACL test user |
| `KAFKA_SSL_KEYSTORE_PASSWORD` | `kafka123` | Password for each node's PKCS12 keystore |
| `KAFKA_SSL_KEY_PASSWORD` | `kafka123` | Password for the private key inside the keystore |
| `KAFKA_SSL_TRUSTSTORE_PASSWORD` | `kafka123` | Password for the shared PKCS12 truststore |

---

## How It Works

### Entrypoint (`scripts/entrypoint.sh`)

At container startup the entrypoint does three things:

1. **Select template** — Resolves `/etc/kafka-config/step-${KAFKA_STEP}/${KAFKA_PROCESS_ROLES}.properties`
2. **Render config** — Runs `envsubst` to substitute `${KAFKA_NODE_ID}`, `${HOSTNAME}`, `${KAFKA_CONTROLLER_QUORUM_VOTERS}`, SSL credential vars, and (on step-2/step-3 broker templates) the SASL credential vars into `server.properties` — including `listener.name.sasl_ssl.plain.sasl.jaas.config`, which is built inline in the template from `${KAFKA_SASL_INTER_BROKER_USER}`, `${KAFKA_SASL_INTER_BROKER_PASSWORD}`, `${KAFKA_SASL_ACL_TEST_USER}`, and `${KAFKA_SASL_ACL_TEST_PASSWORD}`. No separate JAAS file or `KAFKA_OPTS` is needed — the entrypoint script has no SASL-specific logic at all.
3. **Format + start** — Runs `kafka-storage.sh format` on first boot, then `exec kafka-server-start.sh`

### Dockerfile

- Base: `ubuntu:24.04`
- Java: `openjdk-17-jre-headless` with an arch-agnostic symlink (`java-17-openjdk-$(dpkg --print-architecture) → java-17-openjdk`) so the image works on both AMD64 and ARM64 hosts
- Kafka: downloaded directly from `https://archive.apache.org/dist/kafka/3.9.1/kafka_2.13-3.9.1.tgz`
- `gettext-base` provides `envsubst` for template rendering
- Config templates are baked into the image at `/etc/kafka-config/`

---

## SSL Certificate Generation (`scripts/generate-certs.sh`)

Generates a CA and one PKCS12 keystore per broker, plus a shared truststore. Requires `openssl` and `keytool` (JDK) on the host machine — see note below. Controllers use a `PLAINTEXT` listener and don't need certificates, so no keystores are generated for them.

```bash
bash scripts/generate-certs.sh ./ssl
```

**Output in `./ssl/`:**

```
ca.crt / ca.key                       # Self-signed CA (3650-day validity)
kafka.truststore.p12                  # Truststore containing only the CA cert
broker1.server.keystore.p12           # Per-broker keystore (CA-signed, includes SAN)
broker2.server.keystore.p12
...
broker5.server.keystore.p12
```

Existing files are skipped — safe to re-run.

> **Why keytool for the truststore?**  
> OpenSSL's `pkcs12 -export -nokeys` does not embed Java's `trustedCertEntry` marker.
> Java's SSL engine rejects the truststore with  
> `InvalidAlgorithmParameterException: the trustAnchors parameter must be non-empty`.  
> The script uses the host's `keytool` (JDK) to create a properly-marked PKCS12 truststore.

---

## Verify Scripts

Both scripts are fully self-contained — they patch `.env`, restart the cluster, wait for readiness, and run all assertions. After the run, `.env` is restored to its canonical state (`KAFKA_STEP=1` for `verify.sh`, `KAFKA_STEP=2` for `verify-step2.sh`).

### `verify.sh` — Step 1 (14 checks)

```bash
bash verify.sh
```

| Step | Check | What is verified |
|---|---|---|
| 1 | Container health × 8 | All 8 containers running |
| 2 | Quorum leader elected | KRaft leader present |
| 2 | 3 controller voters | All controller nodes in quorum |
| 2 | MaxFollowerLag ≤ 5 | No excessive replication lag |
| 3 | 5 brokers registered | All brokers visible via API versions |
| 4 | Full ISR (RF=2) | 5-partition topic, all partitions at ISR=2 |
| 5 | Produce → consume | End-to-end message round-trip |

### `verify-step2.sh` — Step 2 (20 checks)

```bash
bash verify-step2.sh
```

| Step | Check | What is verified |
|---|---|---|
| 1 | Container health × 8 | All 8 containers running |
| 2 | SASL_SSL protocol map | `listener.security.protocol.map=SASL_SSL:SASL_SSL` in broker config |
| 2 | SASL mechanism=PLAIN | `sasl.enabled.mechanisms=PLAIN` in broker config |
| 2 | JAAS property set | `listener.name.sasl_ssl.plain.sasl.jaas.config` set in broker config |
| 3 | Quorum leader elected | KRaft leader present |
| 3 | 3 controller voters | All controller nodes in quorum |
| 3 | MaxFollowerLag ≤ 5 | No excessive replication lag |
| 4 | 5 brokers via SASL_SSL | API versions call authenticated and encrypted |
| 5 | Full ISR (RF=2) | 5-partition topic, all partitions at ISR=2 |
| 6 | Produce → consume (SASL_SSL) | End-to-end with `--producer.config` / `--consumer.config` |
| 7 | StandardAuthorizer enabled | `authorizer.class.name` in broker server.properties |
| 7 | Deny without ACL | `client` user produce rejected before any ACL is granted |
| 7 | Allow after ACL grant | `client` user produce/consume succeeds after Write+Read ACLs |

> The verify scripts write a temporary client properties file inside `broker1` configuring
> `security.protocol=SASL_SSL` and pointing at the mounted truststore, then pass it via
> `--command-config` / `--producer.config` / `--consumer.config`.

### `scala-clients/verify-scala-clients.sh` — Scala client verify (16 checks)

```bash
cd scala-clients
./verify-scala-clients.sh
```

| Step | Check | What is verified |
|---|---|---|
| 1 | Container health × 8 | All 8 containers running |
| 2 | TLS material present | Project CA/truststore + generated client keystore |
| 3 | Gradle build | `./gradlew build` succeeds, fat jar produced |
| 4 | Producer (×5) | 5 messages sent over SASL_SSL, client cert presented |
| 5 | Consumer (×5) | Same 5 messages read back |
| 6 | Streams reaches RUNNING | Kafka Streams app joins the cluster |
| 6 | Streams uppercase transform | A produced message reappears uppercased on the output topic |

> Unlike the two scripts above, this one exercises a real JVM/Scala client
> (`org.apache.kafka:kafka-clients`, `kafka-streams`, and `kafka-streams-scala_2.13`, all `3.4.0`)
> instead of the bundled Kafka CLI tools — it confirms an external application, not just `broker1`'s
> own tooling, can authenticate and encrypt traffic using the generated truststore/keystore. It assumes
> the cluster is already up (it doesn't patch `.env` or restart anything) and runs the apps in a
> container attached to the cluster's docker network, auto-detected via `docker inspect`, since the
> brokers' `advertised.listeners` use internal hostnames unreachable from the host. Test topics and
> containers are removed via an exit trap, so it's safe to re-run. See `scala-clients/README.md` for
> full details, including manual (non-verify-script) run instructions for each app.

---

## Access Control Lists (ACL)

Step-2 enables Kafka's `StandardAuthorizer`. ACLs are evaluated for every client request; the inter-broker user (`admin`) is declared a super-user and bypasses all checks.

### Broker config (step-2)

| Property | Value |
|---|---|
| `authorizer.class.name` | `org.apache.kafka.metadata.authorizer.StandardAuthorizer` |
| `allow.everyone.if.no.acl.found` | `false` — deny by default when no ACL matches |
| `super.users` | `User:${KAFKA_SASL_INTER_BROKER_USER};User:ANONYMOUS` (resolves to `User:admin;User:ANONYMOUS` — `ANONYMOUS` covers inter-broker traffic on the `PLAINTEXT` listener) |

### Managing ACLs

Use `kafka-acls.sh` with admin credentials from inside the cluster:

```bash
# Grant client user produce access to a topic
docker exec broker1 /opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server broker1:9093 \
  --command-config /tmp/client-sasl-ssl.properties \
  --add --allow-principal "User:client" \
  --operation Write --topic my-topic

# Grant client user consume access (topic + consumer group)
docker exec broker1 /opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server broker1:9093 \
  --command-config /tmp/client-sasl-ssl.properties \
  --add --allow-principal "User:client" \
  --operation Read --topic my-topic

docker exec broker1 /opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server broker1:9093 \
  --command-config /tmp/client-sasl-ssl.properties \
  --add --allow-principal "User:client" \
  --operation Read --group "*"

# List all ACLs
docker exec broker1 /opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server broker1:9093 \
  --command-config /tmp/client-sasl-ssl.properties \
  --list
```

---

## Cluster Settings

| Setting | Value | Notes |
|---|---|---|
| `default.replication.factor` | 2 | Minimum replicas for user topics |
| `min.insync.replicas` | 2 | Both replicas must acknowledge writes |
| `offsets.topic.replication.factor` | 2 | `__consumer_offsets` |
| `transaction.state.log.replication.factor` | 2 | `__transaction_state` |
| `num.partitions` | 3 | Default partition count for new topics |
| `log.retention.hours` | 168 | 7 days |
| `log.segment.bytes` | 1 073 741 824 | 1 GiB |

---

## Known Issues & Gotchas

- **StandardAuthorizer deadlock on fresh cluster** — Enabling `StandardAuthorizer` on controllers before the Raft log exists causes a deadlock: `authorize()` throws `AuthorizerNotReadyException` on VOTE requests, so the quorum never forms, so `loadingComplete` never becomes `true`. Solved by the two-phase startup (boot without authorizer, restart controllers once the log exists). See [Two-Phase Startup](#two-phase-startup).

- **`StandardAuthorizer` loading cycle after controller restart** — When brokers detect the new active controller after Phase 2, they replay their metadata snapshot. During the replay (~1–2 s), `loadingComplete = false` on each broker. Any SASL connection during this window throws `AuthorizerNotReadyException`. `verify-step2.sh` guards against this with a 3-consecutive-pass probe. `ApiVersions` requests bypass the authorizer and recover slightly sooner than `FindCoordinator`/`JoinGroup`; a second probe using `kafka-consumer-groups.sh --list` confirms the full authorizer path is ready before consumer operations begin.

- **Topic metadata propagation delay** — `kafka-topics.sh --describe` run immediately after `--create` may return `Topic does not exist as expected` because the metadata record has been written to the Raft log but not yet applied to the broker's local store. `verify-step2.sh` retries the describe up to 10 times (1 s apart) until partition lines appear — both for the main test topic (Step 5) and the ACL test topic (Step 7). Without the Step 7 retry, the deny-without-ACL check can race the topic's metadata propagation: the console producer sees "topic not found" instead of an authorization error, and the check fails even though ACL enforcement is working correctly.

- **`NOT_ENOUGH_REPLICAS` on produce right after topic create** — A newly-created topic's replica broker can occasionally still be finishing SASL_SSL listener setup when the first produce reaches it, transiently shrinking the ISR below `min.insync.replicas=2` and failing with `NotEnoughReplicasException`. `verify-step2.sh` used to retry only the *consume*, assuming the produce always succeeded — if the produce failed, the message was silently lost forever and every consume retry correctly came back empty. Fixed by retrying the whole produce+consume pair (Step 6, up to 5 attempts; Step 7's post-ACL-grant check, up to 6 attempts; 2 s apart) instead of just the read-back half.

- **`set -euo pipefail` + command substitution** — In bash, `VAR=$(command)` exits with the status of `command`. If the command exits non-zero, `set -e` terminates the script silently — before any error message is printed. Always append `|| true` to kafka CLI assignments: `RESULT=$(kafka-topics.sh ...) || true`. Similarly, `CONSUMED=$(... | head -1)` exits 141 (SIGPIPE from `head -1`) which also kills the script; `|| true` prevents this.

- **JAVA_HOME arch mismatch** — `openjdk-17-jre-headless` installs to an architecture-suffixed path (`java-17-openjdk-arm64` on Apple Silicon). Hardcoding `-amd64` causes Kafka to fail with `No such file or directory`. Fixed by creating an arch-agnostic symlink at image build time.

- **OpenSSL PKCS12 truststore** — Java refuses truststores built with `openssl pkcs12 -nokeys` because the certificate entry lacks the `trustedCertEntry` attribute. Always use `keytool` to create the truststore (the script does this automatically, using the host's `keytool`).

- **`docker compose down --volumes` required between step switches** — KRaft formats storage with the cluster ID on first boot. Switching `KAFKA_STEP` without wiping volumes leaves brokers with a mismatched listener configuration baked into `meta.properties`.

- **`depends_on` is start-order only** — Docker Compose waits for controller containers to *start*, not for the KRaft quorum to be *elected*. Brokers retry connections automatically; on slow machines they may log `UNKNOWN_SERVER_ERROR` for a few seconds before the quorum stabilises.

- **Unauthenticated `PLAINTEXT` inter-broker port is published to the host** — `docker-compose.yml` is shared between step-1 (single `PLAINTEXT` listener) and step-2/3 (`PLAINTEXT` + `SASL_SSL`), so port `9092` stays published on the host (`19092`, `29092`, ...) in every step. In step-2/3 that port carries unauthenticated inter-broker traffic whose principal (`ANONYMOUS`) is a super-user — anyone who can reach it bypasses every ACL. Fine for local dev; do not publish it in a real deployment.
