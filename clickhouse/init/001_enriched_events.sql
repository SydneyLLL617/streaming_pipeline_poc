-- Kafka Engine table: a consumer, not storage. Polls cashout-requests
-- directly -- independent of Flink -- buffering up to kafka_max_block_size
-- rows (or stream_flush_interval_ms, whichever comes first) before each
-- flush. Never query this table directly.
CREATE TABLE raw_events_queue
(
    event_id          String,
    user_id           String,
    account_id        String,
    merchant_id       String,
    amount             Float64,
    currency          String,
    cashout_method    String,
    device_id         String,
    ip_address        String,
    request_timestamp String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'cashout-requests',
    kafka_group_name = 'clickhouse-raw-events-consumer',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_max_block_size = 65536;

-- Durable target table. ReplacingMergeTree(_inserted_at) keeps the row
-- with the highest _inserted_at per event_id once background merges run;
-- duplicates aren't removed instantly, so always query with FINAL (or
-- GROUP BY event_id / argMax(...)) until they are.
CREATE TABLE enriched_events
(
    event_id          String,
    user_id           String,
    account_id        String,
    merchant_id       String,
    amount             Float64,
    currency          String,
    cashout_method    String,
    device_id         String,
    ip_address        String,
    request_timestamp DateTime64(3),
    ingestion_time     DateTime64(3),
    _inserted_at        DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(_inserted_at)
ORDER BY event_id;

-- Glue: fires per block flushed from raw_events_queue. ingestion_time is
-- stamped here by ClickHouse itself at insert time -- Flink is not in
-- this path at all.
CREATE MATERIALIZED VIEW mv_enriched_events TO enriched_events AS
SELECT
    event_id,
    user_id,
    account_id,
    merchant_id,
    amount,
    currency,
    cashout_method,
    device_id,
    ip_address,
    parseDateTime64BestEffort(request_timestamp) AS request_timestamp,
    now64(3) AS ingestion_time,
    now() AS _inserted_at
FROM raw_events_queue;
