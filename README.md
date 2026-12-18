# Real-time CDC Pipeline: Postgres → Debezium → Kafka → Warehouse (with SCD Type 2)

![CI](https://github.com/MAsimKhan29503/olist-cdc-pipeline/actions/workflows/ci.yml/badge.svg)

Every insert, update, and delete in a source Postgres database reaches an analytics warehouse in about
a fifth of a second (p50) and keeps **full history** (SCD Type 2) and an **append-only audit log**.
Built from scratch on a laptop with Docker Compose.

![Dashboard](docs/dashboard.png)

## Why this exists

Copying whole tables on a schedule is slow, misses deleted rows, and loses intermediate changes. This
pipeline reads Postgres's write-ahead log instead (log-based CDC), so it captures every change, including
deletes, without querying the application's tables.

## Architecture

```mermaid
flowchart LR
  SIM[Python simulator] --> SRC[(Source Postgres<br/>wal_level=logical)]
  SRC -->|replication slot| DBZ[Debezium<br/>Kafka Connect]
  DBZ --> K[(Kafka topics<br/>one per table)]
  K --> CON[Python consumer<br/>batched, idempotent]
  CON --> LOG[(cdc.change_log<br/>append-only)]
  CON --> CUR[(Current-state tables)]
  LOG --> HIST[(dim_customers_history<br/>SCD Type 2)]
  CUR --> MB[Metabase dashboard]
  HIST --> MB
  MON[Lag monitor] -.-> K
  MON -.-> DBZ
```

| Piece | Tool |
|---|---|
| Source and warehouse | PostgreSQL 16 (two instances) |
| Change capture | Debezium 2.7 (pgoutput) on Kafka Connect |
| Broker | Apache Kafka 3.8 in KRaft mode (no Zookeeper), single broker |
| Consumer | Python (`confluent-kafka`, `psycopg2`) |
| Dashboard | Metabase |
| Tests / CI | pytest, ruff, SQL tests, GitHub Actions |

Dataset shape: the [Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) e-commerce
tables (`customers`, `orders`, `order_items`). My development runs used the real Olist data (about
99k orders). The repo ships a small synthetic seed so it starts without a download.

## What it demonstrates

- **Log-based CDC** with Debezium: replication slot, `REPLICA IDENTITY FULL`, snapshot then streaming.
- **Idempotent consumer**: `change_log` has a unique key on (topic, partition, offset); current-state
  upserts are guarded by the source LSN, so replays and duplicates change nothing.
- **At-least-once delivery done safely**: log + current state + history are written in **one database
  transaction**, and the Kafka offset is committed only afterwards.
- **SCD Type 2** history derived from the change log, ordered by LSN, so duplicate and late events cannot corrupt it.
- **Schema evolution**: a column added to the source mid-stream, with no downtime.
- **Operations**: consumer-lag and connector-health monitor, tuned end-to-end latency, failure tests.

## Results

Measured on one laptop at about 5 changes per second (about 675 events per run), from source commit to
the row landing in the warehouse:

| Setup | p50 | p95 |
|---|---|---|
| Defaults (consumer wait 1.0 s, Debezium `poll.interval.ms` 500) | 1.02 s | 1.67 s |
| Tuned (consumer wait 0.2 s, `poll.interval.ms` 100) | **0.20 s** | **0.34 s** |

Initial load: about 311,000 events written to the change log in under 2 minutes (about 3,000 events/s).

Reconciliation: after live changes, counts and an MD5 fingerprint over every column of every order are
identical in the source and the warehouse (`scripts/verify.ps1`).

## Failure scenarios I tested

| What I broke | What happened | How the design handled it |
|---|---|---|
| Replayed the whole topic from offset 0 (311,674 events) | 0 new log rows; row count unchanged | Unique key on (topic, partition, offset) + `ON CONFLICT DO NOTHING` |
| Killed the consumer after the DB commit but before the Kafka commit | Restart re-read the same 110 messages with 0 new log rows | Idempotent writes; offset committed only after the DB commit |
| Delivered every event of a customer twice | History unchanged | One event per (customer, LSN) |
| Delivered a late event out of order | It slotted into the right place with no gaps or overlaps | History is built by sorting on LSN, not arrival order |
| Added a column to the source while running | No errors, no downtime; the field was captured in the log, then added to the warehouse with a backfill | JSON event storage; the consumer ignores unknown fields until told otherwise |
| Stopped Debezium (Kafka Connect) while changes continued | Changes were caught up after restart and source and warehouse matched | Replication slot keeps the WAL until Debezium confirms it |
| Kafka topics expired after 7 days | Consumer saw an empty topic | Re-snapshot procedure; topic retention set to infinite for the CDC topics |

## Run it

Requirements: Docker Desktop (give it 6-8 GB RAM), Python 3.10+, PowerShell (Windows).

```powershell
git clone https://github.com/MAsimKhan29503/olist-cdc-pipeline.git
cd olist-cdc-pipeline
.\scripts\bootstrap.ps1                       # starts everything, creates schemas, registers Debezium
.\.venv\Scripts\python.exe consumer\cdc_consumer.py            # window 1
.\.venv\Scripts\python.exe simulator\simulator.py --max-events 200   # window 2
.\scripts\verify.ps1                          # source and warehouse must match
```

| What | Where |
|---|---|
| Kafka UI | http://localhost:8085 |
| Metabase | http://localhost:3001 (connect it to host `warehouse-db`, port 5432, db `olist_warehouse`; queries in `docs/dashboard_queries.sql`) |
| Lag monitor | `.\.venv\Scripts\python.exe monitor\lag_monitor.py` |
| Tests | `pytest`, `ruff check .`, and `tests/sql/test_scd2.sql` |

![Kafka UI](docs/kafka-ui-events.png)
![Lag monitor](docs/lag-monitor.png)

## Key concepts (the interview questions this project answers)

- **Log-based vs query-based CDC:** the log captures deletes and every intermediate update, and puts no query load on the tables.
- **WAL, replication slots, `wal_level=logical`:** a slot is a bookmark in the log. An unconsumed slot makes Postgres keep WAL until the disk fills.
- **Debezium envelope:** `before`, `after`, `op` (`c`/`u`/`d`/`r`), `ts_ms`, and the source LSN.
- **Delivery semantics:** Kafka gives at-least-once, so the sink must be idempotent.
- **Ordering:** Kafka orders only within a partition. Messages are keyed by primary key; across tables there is no ordering, so the warehouse has no foreign keys.
- **Tombstones and deletes:** a delete event is followed by a null-value tombstone; hard deletes are applied, tombstones are skipped.
- **Schema evolution:** additive changes are handled; drops, renames, and type changes need a coordinated migration.

## Design decisions

| Decision | Why |
|---|---|
| SCD2 derived from the change log by a SQL function | History is a pure function of an immutable log: replayable, and immune to duplicate and late events |
| Log, current state, and history in one transaction | They can never disagree after a crash |
| Python consumer instead of Spark or a sink connector | Simpler to reason about and test at this scale |
| No Schema Registry (plain JSON) | Saves laptop RAM; a registry with Avro is the first upgrade for production |
| KRaft Kafka, single broker | Fewer containers; no replication |

## If this had to handle 100x the volume

- Partition the topics (messages are already keyed by primary key) and run several consumers in one group.
- Replace row-batch upserts with `COPY` into staging tables plus `MERGE`, or move the sink to a lakehouse table format (Iceberg or Delta).
- Multi-broker Kafka with replication factor 3 and a persistent volume; Schema Registry with Avro.
- Debezium heartbeats and an alert on retained WAL per replication slot; Prometheus/Grafana instead of a print-based monitor.

## Honest limitations

- Single Kafka broker and one partition per topic. No exactly-once guarantee (at-least-once plus idempotent writes).
- The Kafka container has **no persistent volume**. If it is recreated, topics are lost and the warehouse `change_log` must be reset too, because offsets restart from zero.
- A customer's first SCD2 version starts at the **snapshot time** (Debezium cannot know the real creation time).
- Latency numbers come from one laptop at about 5 changes/s; they say nothing about high throughput.
- Passwords in the connector config are local development defaults.
- Schema evolution is tested only for an added nullable column.

## Project layout

```
consumer/    Kafka -> warehouse (change log, current state, SCD2 refresh)
simulator/   generates realistic order, status, address, and delete activity
monitor/     consumer lag + connector health
sql/         schemas, SCD2 function, migrations, and checks
tests/       unit tests and SQL tests
scripts/     bootstrap.ps1, verify.ps1
docker/      Debezium connector configuration
docs/        screenshots and dashboard queries
```