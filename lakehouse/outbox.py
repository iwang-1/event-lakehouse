"""MySQL transactional outbox -> Kafka. Orders and their outbox row commit in one transaction; the poller
publishes unpublished rows (at-least-once) and marks them after the Kafka ack. Replays reuse the same event_id."""
import json
import pymysql
from kafka import KafkaProducer

DDL = ["""CREATE TABLE IF NOT EXISTS orders(order_id VARCHAR(40) PRIMARY KEY, merchant VARCHAR(20) NOT NULL,
          amount_cents BIGINT NOT NULL, created_ms BIGINT NOT NULL)""",
       """CREATE TABLE IF NOT EXISTS outbox(id BIGINT AUTO_INCREMENT PRIMARY KEY, event_id VARCHAR(40) NOT NULL UNIQUE,
          payload JSON NOT NULL, published_at TIMESTAMP NULL, KEY(published_at))"""]


def connect(port=53306, db="shop"):
    return pymysql.connect(host="127.0.0.1", port=port, user="root", password="lake", database=db, autocommit=False)


def init(con):
    with con.cursor() as c:
        for d in DDL:
            c.execute(d)
        c.execute("DELETE FROM outbox"); c.execute("DELETE FROM orders")
    con.commit()


def place_order(con, e):
    """One transaction: order row + outbox row. Both commit or neither does."""
    try:
        with con.cursor() as c:
            c.execute("INSERT INTO orders VALUES(%s,%s,%s,%s)", (e["event_id"], e["merchant"], e["amount_cents"], e["event_ms"]))
            c.execute("INSERT INTO outbox(event_id,payload) VALUES(%s,%s)", (e["event_id"], json.dumps(e)))
        con.commit()
    except Exception:
        con.rollback(); raise


def poll_once(con, producer, topic, batch=100, crash_before_mark=False):
    """Publish unpublished rows in id order, wait for the broker ack, then mark. If the process dies between the ack
    and the mark (crash_before_mark simulates that), the rows are re-sent on restart with the same event_id."""
    with con.cursor(pymysql.cursors.DictCursor) as c:
        c.execute("SELECT id,event_id,payload FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT %s", (batch,))
        rows = c.fetchall()
    if not rows:
        return 0
    futs = [producer.send(topic, key=json.loads(r["payload"])["merchant"], value=json.loads(r["payload"])) for r in rows]
    for f in futs:
        f.get(timeout=30)  # broker ack
    if crash_before_mark:
        raise SystemExit("simulated crash after Kafka ack, before mark")
    with con.cursor() as c:
        c.executemany("UPDATE outbox SET published_at=NOW() WHERE id=%s", [(r["id"],) for r in rows])
    con.commit()
    return len(rows)


def make_producer(bootstrap):
    return KafkaProducer(bootstrap_servers=bootstrap, value_serializer=lambda v: json.dumps(v).encode(),
                         key_serializer=lambda k: k.encode(), acks="all", retries=5)
