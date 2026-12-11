import duckdb
from lakehouse import parity


def test_parity_catches_drift():
    con = duckdb.connect()
    con.execute("CREATE TABLE old AS SELECT * FROM (VALUES (1,'a',1.5),(2,'b',2.5),(3,'c',NULL)) t(id,name,amt)")
    con.execute("CREATE TABLE good AS SELECT * FROM old")
    con.execute("CREATE TABLE bad AS SELECT * FROM (VALUES (1,'a',1.5),(2,'B',2.5000001),(4,'d',0.0)) t(id,name,amt)")
    assert parity.compare(con, "old", "good", "id")["ok"]
    r = parity.compare(con, "old", "bad", "id", tol=1e-9)
    assert not r["ok"] and r["missing_in_new"] == 1 and r["extra_in_new"] == 1
    assert r["mismatched"] == {"name": 1, "amt": 1}
