def oracle(events):
    """Plain-Python expectation: dedup by event_id, bucket by event-time minute -> {(window_start_s, merchant): (revenue, n)}."""
    seen, expect = set(), {}
    for e in events:
        if e["event_id"] in seen:
            continue
        seen.add(e["event_id"])
        k = ((e["event_ms"] // 60000) * 60, e["merchant"])
        r, n = expect.get(k, (0, 0))
        expect[k] = (r + e["amount_cents"], n + 1)
    return expect
