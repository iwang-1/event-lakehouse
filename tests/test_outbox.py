import time, pytest
from kafka import KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic
from lakehouse import outbox, producer, stream

BOOT = "localhost:59092"


def drain(topic):
    c = KafkaConsumer(topic, bootstrap_servers=BOOT, auto_offset_reset="earliest", consumer_timeout_ms=5000,
                      value_deserializer=lambda b: __import__("json").loads(b))
    return [m.value for m in c]


def test_outbox_crash_between_publish_and_mark_loses_nothing_and_dedup_absorbs_duplicates(tmp_path):
    topic = f"orders-{int(time.time())}"
    KafkaAdminClient(bootstrap_servers=BOOT).create_topics([NewTopic(topic, 2, 1)])
    start = 1_700_000_000_000
    events = [{"event_id": f"o{i}", "merchant": f"m{i % 5}", "amount_cents": 100 + i, "event_ms": start + i * 500} for i in range(200)]
    events += [{"event_id": f"tail{i}", "merchant": "m0", "amount_cents": 1, "event_ms": start + 3_600_000} for i in range(3)]
    con = outbox.connect(); outbox.init(con)
    for e in events:
        outbox.place_order(con, e)
    # atomicity: a failing order (duplicate PK) rolls back its outbox row too
    with pytest.raises(Exception):
        outbox.place_order(con, events[0])
    with con.cursor() as c:
        c.execute("SELECT COUNT(*) FROM orders"); n_orders = c.fetchone()[0]
        c.execute("SELECT COUNT(*) FROM outbox"); n_outbox = c.fetchone()[0]
    assert n_orders == n_outbox == len(events)

    p = outbox.make_producer(BOOT)
    # first run publishes a batch of 100, acked, then "crashes" before marking it published
    with pytest.raises(SystemExit):
        outbox.poll_once(con, p, topic, batch=100, crash_before_mark=True)
    con.rollback()
    # restart: poller sees the same 100 rows unpublished and re-sends them, then drains the rest
    sent = 0
    while (k := outbox.poll_once(con, p, topic, batch=100)):
        sent += k
    assert outbox.poll_once(con, p, topic) == 0          # idempotent: nothing left to publish
    with con.cursor() as c:
        c.execute("SELECT COUNT(*) FROM outbox WHERE published_at IS NULL"); assert c.fetchone()[0] == 0

    msgs = drain(topic)
    ids = [m["event_id"] for m in msgs]
    dup = len(ids) - len(set(ids))
    print(f"outbox rows={len(events)} kafka messages={len(ids)} distinct={len(set(ids))} duplicates={dup}")
    assert set(ids) == {e["event_id"] for e in events}   # no loss
    assert len(ids) == len(events) + 100 and dup == 100  # the crashed batch was published twice

    # downstream Spark dedup absorbs the duplicates: windows equal the oracle computed from the unique orders
    s = stream.spark_session()
    q = stream.run(BOOT, topic, str(tmp_path / "out"), str(tmp_path / "ck"), s)
    q.awaitTermination(240)
    got = {(int(r["window_start"].timestamp()), r["merchant"]): (r["revenue_cents"], r["n"])
           for r in s.read.parquet(str(tmp_path / "out")).collect()}
    got = {k: v for k, v in got.items() if k[0] < (start + 3_000_000) // 1000}
    expect = {}
    for e in events[:-3]:
        k = ((e["event_ms"] // 60000) * 60, e["merchant"])
        r, n = expect.get(k, (0, 0)); expect[k] = (r + e["amount_cents"], n + 1)
    print(f"windows={len(expect)} matching={sum(got.get(k) == v for k, v in expect.items())}")
    assert got == expect
    s.stop()
