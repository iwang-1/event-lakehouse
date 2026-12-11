# event-lakehouse

[![CI](https://github.com/iwang-1/event-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/iwang-1/event-lakehouse/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

A small streaming + warehouse toolkit. The Spark, DuckDB and parity code runs in-process and is tested in CI; the Kafka, MySQL, SNS and Flink pieces run locally in Docker: single-broker Kafka (KRaft), MySQL 8.4, LocalStack (SNS/SQS) and a Flink 1.20 session cluster.

## What's inside

- **Streaming job (`lakehouse/stream.py`)** - Spark Structured Streaming reads a Kafka topic, drops redelivered events by `event_id` inside a 2-minute watermark, aggregates 1-minute per-merchant revenue windows, and appends them to Parquet with a checkpoint. The test publishes 600 synthetic events with ~5% duplicates and ~5% 90-second-late events, and checks that every output window equals a plain-Python oracle exactly.
- **Point-in-time features (`lakehouse/features.py`)** - DuckDB `ASOF` join so a training label only sees feature values at or before its timestamp; includes a leakage check.
- **Migration parity (`lakehouse/parity.py`)** - compares a legacy table to its migrated replacement: row counts, keys missing/extra, per-column mismatches with a numeric tolerance.

- **MySQL transactional outbox (`lakehouse/outbox.py`)** - an `orders` row and its `outbox` row commit in one transaction; a poller publishes unpublished rows to the Kafka topic, waits for the broker ack, then marks them published. A crash between the ack and the mark re-sends the batch with the same `event_id`, and the Spark dedup absorbs it.
- **SNS fan-out (`lakehouse/notify.py`)** - window-finalized and late-event notifications go to an SNS topic on LocalStack with two SQS subscriber queues; each queue redrives to a dead-letter queue after 2 failed receives.
- **Flink SQL job (`flink/windowed_revenue.sql`)** - the same event-time dedup and 1-minute merchant windows as the Spark job, reading the same topic and writing JSON files.

## Run the tests

**In CI (GitHub Actions, no Docker)**: 5 tests, run with `python -m pytest`. Needs Python 3.12 and Java 17 (Spark local mode).

```sh
python -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python -m pytest -s
```

| Test | What it checks | Result |
|---|---|---|
| `test_stream_local.py` | Spark `local[2]` reads JSON files instead of Kafka and runs the same dedup + window code (`windowed_revenue`) | 635 events in, 35 duplicates, 34 windows; all 34 equal the plain-Python oracle |
| `test_features.py` | DuckDB ASOF join; leakage check on the join and on a deliberately naive join | 0 leaking rows from the ASOF join; the naive join gives 2 of 3 |
| `test_parity.py` | identical tables pass; drifted table is flagged | 1 missing key, 1 extra key, 2 mismatched columns found |
| `test_late_events.py` | late-event detector (pure function) | 1 of 4 events flagged |

**Not in CI (needs the Docker stack, run locally)**: `tests/integration/` covers Kafka, the outbox on MySQL, the SNS/SQS fan-out on LocalStack, and the Flink job. Numbers below were measured by hand on a Mac and are not re-checked by CI.

```sh
docker compose up -d      # kafka, mysql, localstack, flink-jm/tm
sh flink/get_jar.sh       # downloads the Flink Kafka connector jar (not committed)
.venv/bin/pip install pymysql cryptography
.venv/bin/python -m pytest tests/integration
```

| Check (local Docker) | Result |
|---|---|
| Spark from Kafka vs oracle (600 events, ~5% dups, ~5% late) | 34 of 34 windows match |
| Flink SQL windows vs oracle and vs Spark, same topic | 34 of 34 match the oracle; 34 of 34 match Spark |
| Outbox crash between Kafka ack and mark (203 orders) | 203 rows in, 303 Kafka messages, 203 distinct ids, 100 duplicates, 0 lost; Spark windows from that topic match the oracle (10 of 10) |
| Outbox atomicity | a failed order insert leaves no outbox row (203 orders, 203 outbox rows) |
| SNS fan-out (12 windows + 1 late-correction + 1 poison message) | each of 2 queues receives 13 good messages; poison message ends up in the DLQ once per queue (2 total); queues empty afterwards |

## Scope and limits
- CI covers only the in-process parts above. The Kafka source, outbox, SNS/SQS and Flink code have no CI; the integration tests were last run by hand.
- Local Docker and LocalStack only: single Kafka broker, one MySQL container, Spark `local[2]`, a one-JobManager/one-TaskManager Flink cluster. No cloud AWS, no production deployment, no throughput or scale numbers; synthetic data only.
- The Spark test uses `availableNow`, and the Flink job reads a bounded range (`scan.bounded.mode = latest-offset`), so neither runs as a long-lived stream here.
- No end-to-end exactly-once claim. The outbox is at-least-once (the crash test shows 100 duplicate messages) and downstream dedup by `event_id` makes the results correct; the producer uses `acks=all` with retries and no idempotent mode.
- The Flink job dedups within each 1-minute window, which is equivalent to the Spark job's watermarked dedup only because duplicates here share an event time. The Flink watermark is 2 minutes of out-of-orderness; no event was dropped as late in these runs. Flink output is plain JSON files, not Parquet.
- SNS/SQS behaviour is LocalStack's emulation; the late-event detector is a small pure function and is not wired to Spark's dropped rows. Notification publishing is not tied to a running job.
- No Iceberg, no Flink checkpoint-recovery test, no MySQL replication or CDC.
