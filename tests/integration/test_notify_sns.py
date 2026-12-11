import json, time
from lakehouse import notify


def test_fanout_to_two_queues_and_poison_message_lands_in_dlq():
    topic, qs, dlq = notify.setup(f"t{int(time.time())}")
    wins = [{"window_start": 1_700_000_000 + 60 * i, "merchant": f"m{i % 5}", "revenue_cents": 1000 + i, "n": i + 1} for i in range(12)]
    late = notify.late_events([{"event_ms": 1_000_000}, {"event_ms": 2_000_000}, {"event_ms": 1_500_000}, {"event_ms": 1_950_000}])
    assert [e["event_ms"] for e in late] == [1_000_000 + 500_000]  # only the one >120s behind the high-water mark
    notify.publish_windows(topic, wins)
    notify.publish_windows(topic, late, kind="late_correction")
    notify.client("sns").publish(TopicArn=topic, Message="not-json{{")  # poison
    got = {}
    def handler_for(name):
        def h(msg):
            got.setdefault(name, []).append(msg)
        return h
    res = {q: notify.consume(url, handler_for(q)) for q, url in qs.items()}
    # each queue received all 12 windows + 1 late correction = 13 good messages; the poison one failed to parse every time
    for q in qs:
        assert len(got[q]) == 13 and sum(m["kind"] == "late_correction" for m in got[q]) == 1
        assert {m["window_start"] for m in got[q] if m["kind"] == "window_finalized"} == {w["window_start"] for w in wins}
    time.sleep(2)
    in_dlq = notify.count(dlq)
    print(f"per-queue good={ {q: len(v) for q, v in got.items()} } (ok,failed receives)={res} dlq={in_dlq}")
    # poison message was received maxReceiveCount=2 times per queue, then moved: 1 copy per queue in the shared DLQ
    assert in_dlq == 2
    assert all(notify.count(url) == 0 for url in qs.values())
