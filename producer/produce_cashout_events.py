import json
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone

import psycopg2
from confluent_kafka import Producer
from faker import Faker

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
TOPIC = os.environ.get("TOPIC", "cashout-requests")
TARGET_EPS = int(os.environ.get("TARGET_EPS", "15000"))
REPORT_INTERVAL_SEC = float(os.environ.get("REPORT_INTERVAL_SEC", "1"))

POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.environ.get("POSTGRES_PORT", "5432")
POSTGRES_USER = os.environ.get("POSTGRES_USER", "debezium")
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "debezium")
POSTGRES_DB = os.environ.get("POSTGRES_DB", "fraud_platform")

CASHOUT_METHODS = ["bank_transfer", "paypal", "crypto_wallet", "gift_card", "debit_card"]
CURRENCIES = ["USD", "EUR", "GBP", "SGD", "JPY"]


def fetch_ids(query, retries=30, delay_sec=2):
    """Pulls account/merchant ids from Postgres, retrying while its
    docker-entrypoint-initdb.d scripts are still seeding the tables.

    account_id and merchant_id must come from the same rows Debezium is
    watching -- otherwise cashout events would reference accounts that
    don't exist in the accounts table, and the Flink job's account-status
    enrichment would never have anything to match against.
    """
    last_error = None
    for _ in range(retries):
        try:
            conn = psycopg2.connect(
                host=POSTGRES_HOST,
                port=POSTGRES_PORT,
                user=POSTGRES_USER,
                password=POSTGRES_PASSWORD,
                dbname=POSTGRES_DB,
            )
            try:
                with conn.cursor() as cur:
                    cur.execute(query)
                    return [str(row[0]) for row in cur.fetchall()]
            finally:
                conn.close()
        except psycopg2.OperationalError as e:
            last_error = e
            print(f"waiting for postgres... ({e})", file=sys.stderr)
            time.sleep(delay_sec)
    raise RuntimeError(f"could not reach postgres after {retries} retries") from last_error


# Pre-generate pools of fake values up front. Calling Faker per-field per-event
# is a real bottleneck at 15k events/sec; sampling from fixed pools keeps
# per-event CPU cost low so the producer -- not Kafka -- doesn't become the
# throughput ceiling.
_fake = Faker()
POOL_SIZE = 5000
USER_IDS = [str(uuid.uuid4()) for _ in range(POOL_SIZE)]
ACCOUNT_IDS = fetch_ids("SELECT account_id FROM accounts")
DEVICE_IDS = [str(uuid.uuid4()) for _ in range(POOL_SIZE)]
IPS = [_fake.ipv4() for _ in range(POOL_SIZE)]
MERCHANT_IDS = fetch_ids("SELECT merchant_id FROM merchants")

# A small subset of users reused far more often than the general pool, so
# repeat cashouts within the velocity job's window actually happen for
# *someone* instead of being drowned out by 5000 near-never-repeating ids.
HOT_USER_IDS = USER_IDS[:50]
HOT_USER_ID_RATE = 0.15

# Amount is bucketed instead of drawn uniformly over the full range so that
# only a minority of events land above FRAUD_AMOUNT_THRESHOLD -- a flat
# uniform(5, 12000) put ~92% of events over the (default) 1000 threshold,
# making the high-amount rule fire on almost every event.
AMOUNT_BUCKETS = ["normal", "elevated", "high"]
AMOUNT_BUCKET_WEIGHTS = [50, 20, 30]
AMOUNT_RANGES = {
    "normal": (5, 500),
    "elevated": (500, 1000),
    "high": (1000, 12000),
}


def _random_amount():
    bucket = random.choices(AMOUNT_BUCKETS, weights=AMOUNT_BUCKET_WEIGHTS)[0]
    low, high = AMOUNT_RANGES[bucket]
    return round(random.uniform(low, high), 2)


def _random_user_id():
    if random.random() < HOT_USER_ID_RATE:
        return random.choice(HOT_USER_IDS)
    return random.choice(USER_IDS)


def make_event():
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": _random_user_id(),
        "account_id": random.choice(ACCOUNT_IDS),
        "merchant_id": random.choice(MERCHANT_IDS),
        "amount": _random_amount(),
        "currency": random.choice(CURRENCIES),
        "cashout_method": random.choice(CASHOUT_METHODS),
        "device_id": random.choice(DEVICE_IDS),
        "ip_address": random.choice(IPS),
        "request_timestamp": datetime.now(timezone.utc).isoformat(),
    }


def delivery_error_cb(err, msg):
    if err is not None:
        print(f"delivery failed: {err}", file=sys.stderr)


def main():
    producer_conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "linger.ms": 5,
        "batch.num.messages": 10000,
        "batch.size": 262144,
        "queue.buffering.max.messages": 1000000,
        "queue.buffering.max.kbytes": 1048576,
        "compression.type": "lz4",
        "acks": "1",
    }
    producer = Producer(producer_conf)

    running = {"flag": True}

    def handle_shutdown(signum, frame):
        running["flag"] = False

    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    print(f"producing to {KAFKA_BOOTSTRAP_SERVERS} topic={TOPIC} target_eps={TARGET_EPS}")

    interval_start = time.monotonic()
    sent_since_report = 0
    total_sent = 0

    # Pace in small batches rather than sleeping per-message: sleeping after
    # every message caps throughput at a few thousand/sec due to timer
    # resolution and syscall overhead.
    batch_size = max(1, TARGET_EPS // 100)  # ~10ms worth of events per batch
    target_batch_interval = batch_size / TARGET_EPS if TARGET_EPS > 0 else 0

    while running["flag"]:
        batch_start = time.monotonic()

        for _ in range(batch_size):
            event = make_event()
            try:
                producer.produce(
                    TOPIC,
                    value=json.dumps(event).encode("utf-8"),
                    callback=delivery_error_cb,
                )
            except BufferError:
                producer.poll(0.1)
                continue
            sent_since_report += 1
            total_sent += 1

        producer.poll(0)

        now = time.monotonic()
        elapsed = now - interval_start
        if elapsed >= REPORT_INTERVAL_SEC:
            actual_eps = sent_since_report / elapsed
            print(f"actual_eps={actual_eps:.0f} target_eps={TARGET_EPS} total_sent={total_sent}")
            sent_since_report = 0
            interval_start = now

        batch_elapsed = time.monotonic() - batch_start
        sleep_for = target_batch_interval - batch_elapsed
        if sleep_for > 0:
            time.sleep(sleep_for)

    print("shutting down, flushing outstanding messages...")
    producer.flush(30)
    print(f"done. total_sent={total_sent}")


if __name__ == "__main__":
    main()
