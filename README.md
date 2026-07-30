# streaming_pipeline_poc

A Kafka + Flink streaming pipeline PoC: a producer generates synthetic
cashout events (against a pool of accounts/merchants seeded in Postgres), a
PyFlink job enriches them and flags potential fraud, and the results land on
two output Kafka topics. Debezium streams live changes to the Postgres
`accounts` table (frozen, re-scored as high risk, etc.) into Kafka so the
Flink job can flag cashouts against *current* account state, not just a
point-in-time snapshot.

## Architecture

```
postgres (accounts, merchants) --[Debezium CDC]--> cdc.public.accounts --\
                                                                           v
producer -> cashout-requests -----------------------------------> [Flink job] -> fraud-alerts (flagged only)
```

- **kafka** — single-node Kafka broker (KRaft mode)
- **kafka-topic-init** — one-shot job that creates the Kafka-native topics, then exits (Exited (0) is expected)
- **kafka-ui** — web UI for browsing topics/messages
- **postgres** — source-of-truth `accounts`/`merchants` tables; seeded with sample data on first start
- **kafka-connect** / **debezium-connector-init** — Kafka Connect running the Debezium Postgres connector; `debezium-connector-init` registers the connector via REST, then exits (Exited (0) is expected)
- **producer** — generates cashout events onto `cashout-requests`, sampling `account_id`/`merchant_id` from the Postgres tables above
- **jobmanager** / **taskmanager** — Flink cluster
- **flink-job-submitter** — one-shot job that waits for the jobmanager, then submits `fraud_detection_job.py`, then exits (Exited (0) is expected)

To see the CDC path flag something live, freeze an account while the pipeline is running:

```bash
docker exec -it postgres psql -U debezium -d fraud_platform -c "UPDATE accounts SET status = 'frozen' WHERE account_id = (SELECT account_id FROM accounts WHERE status = 'active' LIMIT 1) RETURNING account_id;"
```

then watch `fraud-alerts` (see Monitoring below) for that account's next cashout event.

## Prerequisites

- Docker running (this project is run from WSL with Docker's daemon inside WSL)

## Bringing everything up

Which command you need depends on whether images already exist locally.

### First time, or after changing a Dockerfile / requirements file

This builds the `producer` and Flink images before starting anything:

```bash
docker compose up -d --build
```

### Images already built, containers stopped/removed, nothing changed

No rebuild needed — Docker reuses the cached images:

```bash
docker compose up -d
```

(`docker compose up -d` builds automatically the *first* time an image is
missing, so plain `up -d` also works for the very first run. `--build` is
only needed when you've changed something and want to force a rebuild.)

### Containers were merely stopped (not removed) — e.g. via `docker compose stop`, PC shutdown, or WSL restart

Nothing to build or recreate — just resume the existing containers:

```bash
docker compose start
```

This starts Kafka, creates the topics (or confirms they exist), starts the
producer, starts the Flink cluster, and submits the fraud detection job — in
that order, via `depends_on`. No manual job submission step is needed.

Check that everything came up correctly:

```bash
docker compose ps -a
```

All services should show `Up` except `kafka-topic-init` and
`flink-job-submitter`, which are one-shot jobs and should show
`Exited (0)`.

## Submitting the job manually

The job is normally submitted automatically by `flink-job-submitter`. If you
need to resubmit it by hand (e.g. after restarting just the Flink cluster):

```bash
docker exec jobmanager flink run -m jobmanager:8081 -py /opt/flink/usrlib/fraud_detection_job.py
```

## Monitoring

- **Flink UI** — http://localhost:8081 (confirm the job is `RUNNING`, check
  throughput/backpressure)
- **Kafka UI** — http://localhost:8080 (browse topics, view live messages)
- **Producer throughput** —
  ```bash
  docker compose logs -f producer
  ```
- **Flink job submission logs** —
  ```bash
  docker compose logs -f flink-job-submitter
  ```
- **Tail a topic from the CLI** (swap the topic name as needed):
  ```bash
  docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic fraud-alerts
  ```
  Other topics: `cashout-requests` (raw input), `enriched-events` (all
  events, enriched).

## Stopping everything

Two different commands, with very different consequences — pick based on
whether you want to keep container state (topics, ClickHouse data) around.

### Pause, keep data (recommended for "I'll pick this back up later")

```bash
docker compose stop
```

Containers stop but are **not removed** — their filesystems (including
Kafka topic data and ClickHouse's data directory, neither of which use a
named volume) are preserved. Resume tomorrow with:

```bash
docker compose start
```

No build required.

### Tear down completely (loses data)

```bash
docker compose down
```

This removes the containers. Since no volumes are defined, this **loses
all Kafka topic data and ClickHouse data**. Bringing it back up afterwards
still doesn't require a rebuild (images stay cached) — use
`docker compose up -d` — but the pipeline starts from a clean slate.

### If WSL itself restarts (or the host sleeps) without you running `down`

All containers exit together (commonly with code 255) but are **not
removed** — same situation as `docker compose stop` above. Just run
`docker compose start` (or `docker compose up -d`, which also works) and
existing data/topics are preserved. No build needed either way.

### Quick reference

| Situation | Command | Rebuild needed? | Data preserved? |
|---|---|---|---|
| First run, or Dockerfile/requirements changed | `docker compose up -d --build` | Yes | n/a |
| Images exist, containers removed (`down`), nothing changed | `docker compose up -d` | No | No (fresh state) |
| Containers merely stopped (`stop`, PC shutdown, WSL restart) | `docker compose start` | No | Yes |
