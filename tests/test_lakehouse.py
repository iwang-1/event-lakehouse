import glob, time, duckdb, pytest
from kafka import KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic
from lakehouse import producer, stream, features, parity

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
    got = {(r["window_start"], r["merchant"]): (r["revenue_cents"], r["n"]) for r in out.collect()}
    # oracle: dedup by event_id in plain python, bucket by minute
    seen, expect = set(), {}
    for e in events[:-3]:
        if e["event_id"] in seen:
            continue
        seen.add(e["event_id"])
        k = ((e["event_ms"] // 60000) * 60, e["merchant"])
        r, n = expect.get(k, (0, 0)); expect[k] = (r + e["amount_cents"], n + 1)
    got_py = {(int(w.timestamp()), m): v for (w, m), v in got.items() if int(w.timestamp()) < (start + 3_000_000) // 1000}
    # every real window matches the python oracle exactly (duplicates dropped, 90s-late events counted)
    assert got_py == expect


def test_point_in_time_join_has_no_leakage():
    con = duckdb.connect()
    con.execute("CREATE TABLE feats(user_id INT, ts INT, avg_spend DOUBLE, feat_ts INT)")
    con.execute("INSERT INTO feats VALUES (1,10,5.0,10),(1,20,9.0,20),(2,15,1.0,15)")
    con.execute("CREATE TABLE labels(user_id INT, ts INT, churned INT)")
    con.execute("INSERT INTO labels VALUES (1,12,0),(1,25,1),(2,14,0)")
    rows = features.point_in_time_join(con, "labels", "feats", "user_id").fetchall()
    d = {(r[0], r[1]): r[3] for r in rows}
    assert d[(1, 12)] == 5.0 and d[(1, 25)] == 9.0 and d[(2, 14)] is None  # user 2's only feature is after the label


def test_parity_catches_drift():
    con = duckdb.connect()
    con.execute("CREATE TABLE old AS SELECT * FROM (VALUES (1,'a',1.5),(2,'b',2.5),(3,'c',NULL)) t(id,name,amt)")
    con.execute("CREATE TABLE good AS SELECT * FROM old")
    con.execute("CREATE TABLE bad AS SELECT * FROM (VALUES (1,'a',1.5),(2,'B',2.5000001),(4,'d',0.0)) t(id,name,amt)")
    assert parity.compare(con, "old", "good", "id")["ok"]
    r = parity.compare(con, "old", "bad", "id", tol=1e-9)
    assert not r["ok"] and r["missing_in_new"] == 1 and r["extra_in_new"] == 1
    assert r["mismatched"] == {"name": 1, "amt": 1}
