-- Kafka Engine table: consumes fraud-alerts, which Flink publishes from
-- its own independent read of cashout-requests (dedup + fraud detection).
-- The topic carries the full event plus flag fields; only what's needed
-- here is declared, and input_format_skip_unknown_fields lets the rest be
-- ignored rather than erroring. Never query this table directly.
CREATE TABLE fraud_flags_queue
(
    event_id    String,
    flag_reason String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'fraud-alerts',
    kafka_group_name = 'clickhouse-fraud-flags-consumer',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_max_block_size = 65536,
    input_format_skip_unknown_fields = 1;

-- One row per flagged event_id. Kept as its own append-only table rather
-- than updating enriched_events in place -- ClickHouse mutations
-- (ALTER TABLE ... UPDATE) are async and heavyweight, a poor fit for a
-- per-event streaming update, and a flag can arrive after its event is
-- already sitting in enriched_events since fraud detection runs on a
-- separate, independent consumer of cashout-requests.
CREATE TABLE fraud_flags
(
    event_id    String,
    flag_reason String,
    flagged_at  DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(flagged_at)
ORDER BY event_id;

CREATE MATERIALIZED VIEW mv_fraud_flags TO fraud_flags AS
SELECT
    event_id,
    flag_reason,
    now64(3) AS flagged_at
FROM fraud_flags_queue;

-- Query-time join: an event is "flagged" once (and if) its event_id shows
-- up in fraud_flags. Use this view instead of enriched_events when you
-- need flag status -- it stays correct regardless of which side (the raw
-- event or its flag) lands in ClickHouse first.
CREATE VIEW enriched_events_with_fraud AS
SELECT
    e.*,
    f.event_id != '' AS is_flagged,
    f.flag_reason AS flag_reason
FROM enriched_events FINAL AS e
LEFT JOIN (SELECT * FROM fraud_flags FINAL) AS f ON e.event_id = f.event_id;
