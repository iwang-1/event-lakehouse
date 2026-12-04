"""Synthetic payment events -> Kafka. Deliberately injects duplicates (at-least-once redelivery) and late events."""
import json, random, time
from kafka import KafkaProducer


def make_events(n, start_ms, dup_rate=0.05, late_rate=0.05, seed=7):
    rnd = random.Random(seed)
    out = []
    for i in range(n):
        ts = start_ms + i * 500                      # 2 events/s of event time
        if rnd.random() < late_rate:
            ts -= 90_000                             # arrives 90s late
        e = {"event_id": f"e{i}", "merchant": f"m{rnd.randrange(5)}", "amount_cents": rnd.randrange(100, 20000), "event_ms": ts}
        out.append(e)
        if rnd.random() < dup_rate:
            out.append(dict(e))                      # redelivery with the same event_id
    return out


def publish(bootstrap, topic, events):
    p = KafkaProducer(bootstrap_servers=bootstrap, value_serializer=lambda v: json.dumps(v).encode(),
                      key_serializer=lambda k: k.encode(), acks="all", retries=5)
    for e in events:
        p.send(topic, key=e["merchant"], value=e)   # key=merchant keeps a merchant's events ordered within a partition
    p.flush()
