# event-lakehouse

A small streaming + warehouse toolkit, run locally against a single-broker Kafka (KRaft) in Docker.

- **Streaming job (`lakehouse/stream.py`)** — Spark Structured Streaming reads a Kafka topic, drops redelivered events by `event_id` inside a 2-minute watermark, aggregates 1-minute per-merchant revenue windows, and appends them to Parquet with a checkpoint. The test publishes 600 synthetic events with ~5% duplicates and ~5% 90-second-late events, and checks that every output window equals a plain-Python oracle exactly.
- **Point-in-time features (`lakehouse/features.py`)** — DuckDB `ASOF` join so a training label only sees feature values at or before its timestamp; includes a leakage check.
- **Migration parity (`lakehouse/parity.py`)** — compares a legacy table to its migrated replacement: row counts, keys missing/extra, per-column mismatches with a numeric tolerance.

```
docker compose up -d
python -m venv .venv && .venv/bin/pip install pyspark==3.5.3 kafka-python-ng duckdb pytest pyarrow
.venv/bin/pytest
```

## Scope and limits
Single local broker and Spark `local[2]`; the test uses `availableNow` (batch-style trigger), not a long-running stream. Producer uses `acks=all` with retries (the Python client here has no idempotent mode), so end-to-end exactly-once is not claimed: dedup is done in Spark. No throughput numbers, no cluster, no deployment, synthetic data only. Flink and Iceberg are not used.
