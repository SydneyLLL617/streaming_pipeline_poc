# streaming_pipeline_poc

A Kafka + Flink streaming pipeline PoC: a producer generates synthetic
cashout events, a PyFlink job enriches them and flags potential fraud, and
the results land on two output Kafka topics.

## Architecture

```
producer -> cashout-requests -> [Flink job] -> enriched-events
                                             -> fraud-alerts (flagged only)
```

- **kafka** — single-node Kafka broker (KRaft mode)
- **kafka-topic-init** — one-shot job that creates the three topics, then exits (Exited (0) is expected)
- **kafka-ui** — web UI for browsing topics/messages
- **producer** — generates cashout events onto `cashout-requests`
- **jobmanager** / **taskmanager** — Flink cluster
- **flink-job-submitter** — one-shot job that waits for the jobmanager, then submits `fraud_detection_job.py`, then exits (Exited (0) is expected)

## Prerequisites

- Docker running (this project is run from WSL with Docker's daemon inside WSL)

## Bringing everything up

From the repo root:

```bash
docker compose up -d
```

This starts Kafka, creates the topics, starts the producer, starts the Flink
cluster, and submits the fraud detection job — in that order, via
`depends_on`. No manual job submission step is needed.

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

```bash
docker compose down
```

Note: no volumes are defined, so stopping+removing containers (`down`) loses
all Kafka data. Use `docker compose stop` instead if you want to pause
without losing topic data (see "if WSL stops unexpectedly" note below).

If WSL itself restarts (or the host sleeps), all containers exit together
with code 255 but are **not removed** — just bring them back with
`docker compose up -d` and existing data/topics are preserved.
