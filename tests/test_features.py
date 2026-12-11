import duckdb
from lakehouse import features


def _tables():
    con = duckdb.connect()
    con.execute("CREATE TABLE feats(user_id INT, ts INT, avg_spend DOUBLE, feat_ts INT)")
    con.execute("INSERT INTO feats VALUES (1,10,5.0,10),(1,20,9.0,20),(2,15,1.0,15)")
    con.execute("CREATE TABLE labels(user_id INT, ts INT, churned INT)")
    con.execute("INSERT INTO labels VALUES (1,12,0),(1,25,1),(2,14,0)")
    return con


def test_point_in_time_join_has_no_leakage():
    con = _tables()
    rows = features.point_in_time_join(con, "labels", "feats", "user_id").fetchall()
    d = {(r[0], r[1]): r[3] for r in rows}
    assert d[(1, 12)] == 5.0 and d[(1, 25)] == 9.0 and d[(2, 14)] is None  # user 2's only feature is after the label
    con.execute("CREATE TABLE joined AS SELECT l.user_id, l.ts, f.feat_ts FROM labels l ASOF LEFT JOIN feats f ON l.user_id = f.user_id AND l.ts >= f.ts")
    assert features.leakage_check(con, "joined") == 0


def test_leakage_check_catches_a_naive_join():
    con = _tables()
    # naive join: take each user's latest feature regardless of label time
    con.execute("""CREATE TABLE naive AS SELECT l.user_id, l.ts, f.feat_ts FROM labels l
                   JOIN (SELECT user_id, max(ts) feat_ts FROM feats GROUP BY user_id) f USING (user_id)""")
    assert features.leakage_check(con, "naive") == 2  # the labels at ts 12 and 14 see a later feature; ts 25 does not
