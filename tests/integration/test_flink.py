import glob, json, subprocess, time
from kafka.admin import KafkaAdminClient, NewTopic
from lakehouse import producer, stream

BOOT = "localhost:59092"


def test_flink_sql_windows_match_oracle_and_spark(tmp_path):
    topic = f"flink-{int(time.time())}"
    KafkaAdminClient(bootstrap_servers=BOOT).create_topics([NewTopic(topic, 2, 1)])
    start = 1_700_000_000_000
    events = producer.make_events(600, start)
    events += [{"event_id": f"tail{i}", "merchant": "m0", "amount_cents": 1, "event_ms": start + 3_600_000} for i in range(3)]
    producer.publish(BOOT, topic, events)

    sql = open("flink/windowed_revenue.sql").read().replace("${TOPIC}", topic)
    (tmp_path / "job.sql").write_text(sql)
    subprocess.run(["docker", "compose", "cp", str(tmp_path / "job.sql"), "flink-jm:/tmp/job.sql"], check=True)
    r = subprocess.run(["docker", "compose", "exec", "-T", "flink-jm", "./bin/sql-client.sh", "-f", "/tmp/job.sql"],
                       capture_output=True, text=True, timeout=300)
    assert r.returncode == 0 and "[ERROR]" not in r.stdout, r.stdout[-2000:] + r.stderr[-2000:]

    rows = [json.loads(l) for f in glob.glob(f"flink-out/{topic}/*") for l in open(f) if l.strip()]
    cut = (start + 3_000_000) // 1000  # drop the far-future tail windows, same as the Spark test
    flink = {(r["window_start"], r["merchant"]): (r["revenue_cents"], r["n"]) for r in rows if r["window_start"] < cut}
    assert len(flink) == len([r for r in rows if r["window_start"] < cut])  # no window emitted twice

    seen, expect = set(), {}
    for e in events[:-3]:
        if e["event_id"] in seen:
            continue
        seen.add(e["event_id"])
        k = ((e["event_ms"] // 60000) * 60, e["merchant"])
        a, n = expect.get(k, (0, 0)); expect[k] = (a + e["amount_cents"], n + 1)

    s = stream.spark_session()
    stream.run(BOOT, topic, str(tmp_path / "out"), str(tmp_path / "ck"), s).awaitTermination(240)
    spark = {(int(x["window_start"].timestamp()), x["merchant"]): (x["revenue_cents"], x["n"])
             for x in s.read.parquet(str(tmp_path / "out")).collect() if int(x["window_start"].timestamp()) < cut}
    s.stop()
    print(f"windows: oracle={len(expect)} flink={len(flink)} spark={len(spark)}; "
          f"flink==oracle {sum(flink.get(k) == v for k, v in expect.items())}/{len(expect)}; "
          f"flink==spark {sum(spark.get(k) == v for k, v in flink.items())}/{len(flink)}")
    assert flink == expect == spark
