-- Flink SQL: Kafka -> per-window dedup by event_id -> 1-minute merchant windows -> JSON files.
-- Same logic as lakehouse/stream.py. Duplicates share event_ms, so they land in the same window and are removed
-- by the inner window aggregate (one row per event_id); the outer cascading window sums those rows.
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '5s';
SET 'table.dml-sync' = 'true';
SET 'parallelism.default' = '2';

CREATE TABLE events (
  event_id STRING, merchant STRING, amount_cents BIGINT, event_ms BIGINT,
  event_time AS TO_TIMESTAMP_LTZ(event_ms, 3),
  WATERMARK FOR event_time AS event_time - INTERVAL '2' MINUTE
) WITH (
  'connector' = 'kafka', 'topic' = '${TOPIC}', 'properties.bootstrap.servers' = 'kafka:29092',
  'properties.group.id' = 'flink-${TOPIC}', 'scan.startup.mode' = 'earliest-offset',
  'scan.bounded.mode' = 'latest-offset', 'format' = 'json'
);

CREATE TABLE out_windows (
  window_start BIGINT, merchant STRING, revenue_cents BIGINT, n BIGINT
) WITH ('connector' = 'filesystem', 'path' = 'file:///out/${TOPIC}', 'format' = 'json');

CREATE TEMPORARY VIEW deduped AS
SELECT window_time AS rt, merchant, event_id, amount_cents
FROM TABLE(TUMBLE(TABLE events, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end, window_time, merchant, event_id, amount_cents;

INSERT INTO out_windows
SELECT UNIX_TIMESTAMP(CAST(window_start AS STRING)) AS window_start, merchant, SUM(amount_cents), COUNT(*)
FROM TABLE(TUMBLE(TABLE deduped, DESCRIPTOR(rt), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end, merchant;
