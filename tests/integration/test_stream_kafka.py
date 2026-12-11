import time, pytest
from kafka.admin import KafkaAdminClient, NewTopic
from lakehouse import producer, stream
from tests.oracle import oracle

BOOT = "localhost:59092"


@pytest.fixture(scope="module")
def spark():
    s = stream.spark_session()
    yield s
    s.stop()


def test_stream_dedups_and_windows_end_to_end(spark, tmp_path):
    topic = f"pay-{int(time.time())}"
    KafkaAdminClient(bootstrap_servers=BOOT).create_topics([NewTopic(topic, 2, 1)])
    start = 1_700_000_000_000
    events = producer.make_events(600, start)
    # trailing events far in the future advance the watermark so every real window closes
    events += [{"event_id": f"tail{i}", "merchant": "m0", "amount_cents": 1, "event_ms": start + 3_600_000} for i in range(3)]
    producer.publish(BOOT, topic, events)
    q = stream.run(BOOT, topic, str(tmp_path / "out"), str(tmp_path / "ck"), spark)
    q.awaitTermination(240)
    out = spark.read.parquet(str(tmp_path / "out"))
    got = {(int(r["window_start"].timestamp()), r["merchant"]): (r["revenue_cents"], r["n"]) for r in out.collect()}
    got = {k: v for k, v in got.items() if k[0] < (start + 3_000_000) // 1000}
    assert got == oracle(events[:-3])
