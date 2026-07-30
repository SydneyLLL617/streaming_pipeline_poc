# Architecture

This document explains what each component does and how data flows between them. See [README.md](README.md) for setup/run instructions.

## Overview

A producer fakes cashout requests. Flink reads them and flags suspicious ones. ClickHouse stores everything for querying. Meanwhile Postgres holds the "real" account/merchant data, and Debezium streams live changes to it into Kafka so Flink can react to things like an account getting frozen *while the pipeline is running*, not just its state at startup.

## Components

**Postgres** (`postgres/init/001_accounts_and_merchants.sql`)
Source of truth for `accounts` and `merchants`, seeded with 500 accounts / 100 merchants on first boot (a few % pre-marked `frozen` or `high` risk so there's something to catch immediately). The pipeline never writes here; it simulates an external account-management system. Runs with `wal_level=logical` because Debezium needs it.

**Kafka**
Single-node broker (KRaft mode, no separate Zookeeper). `kafka-topic-init` is a one-shot container that waits for the broker then creates the `cashout-requests` and `fraud-alerts` topics, and exits (`Exited (0)` is expected, not a failure).

**Kafka Connect + Debezium** (`kafka-connect`, `debezium-connector-init`)
Debezium's Postgres connector tails Postgres's write-ahead log via a publication (`debezium_publication`, created explicitly in the init SQL) and streams every change to `accounts`/`merchants` into the `cdc.public.accounts` topic as CDC events. `debezium-connector-init` just POSTs the connector config to Kafka Connect's REST API once, then exits.

**Producer** (`producer/produce_cashout_events.py`)
Generates fake cashout events at a target rate (`TARGET_EPS`), pulling real `account_id`/`merchant_id` values from Postgres so events reference accounts Flink can actually match against. Publishes to `cashout-requests`.

**Flink** (`flink-job/fraud_detection_job.py`)
The core logic. `jobmanager`/`taskmanager` are the cluster; `flink-job-submitter` is a one-shot container that submits the job once the cluster is up. The job:

1. Reads `cashout-requests`, deduplicates by `event_id` (keyed state with TTL, so a redelivered copy from any partition lands on the same subtask).
2. Runs three independent fraud checks on the deduped stream, unioned together onto `fraud-alerts`:
    - **Amount check** — flags anything over `FRAUD_AMOUNT_THRESHOLD` (placeholder logic, marked as a TODO in the code).
    - **Velocity check** — keyed by `user_id`, flags two cashouts within `VELOCITY_WINDOW_SECONDS` using *event time*, not processing time.
    - **Account status check** — keyed by `account_id`, joined against a **broadcast stream** of `cdc.public.accounts`. Every parallel subtask keeps the full current account table in broadcast state, so it can flag a cashout the instant its account is frozen/high-risk — even if that freeze happened seconds ago via the CDC path.

**ClickHouse** (`clickhouse/init/001_enriched_events.sql`, `002_fraud_flags.sql`)
Reads directly from Kafka, independent of Flink. Two parallel pipelines using ClickHouse's Kafka table engine + materialized views:

- `raw_events_queue` → `enriched_events`: consumes `cashout-requests` directly, storing every event.
- `fraud_flags_queue` → `fraud_flags`: consumes `fraud-alerts` (Flink's output), storing just the flag.
- `enriched_events_with_fraud` is a view that joins the two at query time by `event_id`, since either side can arrive first.

**alert-watcher** (`alert-watcher/watch_fraud_alerts.py`)
A simple CLI consumer that tails `fraud-alerts` and pretty-prints each flagged event to the terminal in red. Purely for human observability, not part of the data path.

**kafka-ui**
Web UI (`localhost:8080`) for browsing topics/messages.

## Data flow

```
Postgres (accounts, merchants)
   |
   | (WAL, via Debezium)
   v
cdc.public.accounts (Kafka topic)
   |
   | (broadcast state, joined on account_id)
   v
producer --> cashout-requests --> [ Flink job ] --> fraud-alerts --> alert-watcher
                     |                                    |
                     | (ClickHouse)                       | (ClickHouse)
                     v                                    v
              enriched_events                        fraud_flags
```

`enriched_events` and `fraud_flags` are joined at query time (not shown above) via the `enriched_events_with_fraud` view.

Two things worth noting about the design:

- ClickHouse and Flink each consume `cashout-requests` **independently** — ClickHouse isn't downstream of Flink, it's a separate consumer group reading the same topic.
- The CDC path is what enables "live" fraud detection: freezing an account mid-run (see the demo command in the README) flows Postgres → Debezium → Kafka → Flink's broadcast state → the next cashout on that account gets flagged, with no restart needed.
