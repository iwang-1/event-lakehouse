from lakehouse import notify


def test_late_events_flags_only_events_behind_the_watermark():
    late = notify.late_events([{"event_ms": 1_000_000}, {"event_ms": 2_000_000}, {"event_ms": 1_500_000}, {"event_ms": 1_950_000}])
    assert [e["event_ms"] for e in late] == [1_500_000]  # only the one >120s behind the high-water mark
