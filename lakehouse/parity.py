"""Warehouse-migration parity check: compare a legacy table to its migrated replacement before cutting consumers over."""
import duckdb


def compare(con: duckdb.DuckDBPyConnection, old: str, new: str, key: str, tol=1e-9):
    cols = [r[0] for r in con.execute(f"DESCRIBE {old}").fetchall() if r[0] != key]
    rep = {"rows_old": con.execute(f"SELECT count(*) FROM {old}").fetchone()[0],
           "rows_new": con.execute(f"SELECT count(*) FROM {new}").fetchone()[0],
           "missing_in_new": con.execute(f"SELECT count(*) FROM {old} o ANTI JOIN {new} n USING ({key})").fetchone()[0],
           "extra_in_new": con.execute(f"SELECT count(*) FROM {new} n ANTI JOIN {old} o USING ({key})").fetchone()[0],
           "mismatched": {}}
    for c in cols:
        bad = con.execute(f"""SELECT count(*) FROM {old} o JOIN {new} n USING ({key})
                              WHERE NOT (o.{c} IS NOT DISTINCT FROM n.{c})
                                AND NOT (try_cast(o.{c} AS DOUBLE) IS NOT NULL AND abs(try_cast(o.{c} AS DOUBLE) - try_cast(n.{c} AS DOUBLE)) <= {tol})""").fetchone()[0]
        if bad:
            rep["mismatched"][c] = bad
    rep["ok"] = not (rep["missing_in_new"] or rep["extra_in_new"] or rep["mismatched"] or rep["rows_old"] != rep["rows_new"])
    return rep
