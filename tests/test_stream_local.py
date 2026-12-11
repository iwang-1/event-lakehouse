import json, pytest
from lakehouse import producer, stream
from tests.oracle import oracle


@pytest.fixture(scope="module")
def spark():
    s = stream.spark_session(kafka=False)
    yield s
    s.stop()


def test_dedup_and_windows_match_oracle_in_spark_local_mode(spark, tmp_path):
    start = 1_700_000_000_000
    events = producer.make_events(600, start)
    n_dups = len(events) - len({e["event_id"] for e in events})
    # trailing events far in the future advance the watermark so every real window closes
    tail = [{"event_id": f"tail{i}", "merchant": "m0", "amount_cents": 1, "event_ms": start + 3_600_000} for i in range(3)]
    src = tmp_path / "in"; src.mkdir()
    for i in range(0, len(events + tail), 100):
        (src / f"{i}.json").write_text("\n".join(json.dumps(e) for e in (events + tail)[i:i + 100]))
    ev = stream.with_event_time(spark.readStream.schema(stream.SCHEMA).json(str(src)))
    stream.write_windows(stream.windowed_revenue(ev), str(tmp_path / "out"), str(tmp_path / "ck")).awaitTermination(120)
    out = spark.read.parquet(str(tmp_path / "out"))
    got = {(int(r["window_start"].timestamp()), r["merchant"]): (r["revenue_cents"], r["n"]) for r in out.collect()}
    got = {k: v for k, v in got.items() if k[0] < (start + 3_000_000) // 1000}
    expect = oracle(events)
    print(f"RESULT events={len(events)} duplicates={n_dups} windows={len(got)}")
    assert n_dups > 0 and got == expect
