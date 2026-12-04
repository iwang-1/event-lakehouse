"""Point-in-time-correct feature joins: each label row sees only feature values known at or before its timestamp."""
import duckdb


def point_in_time_join(con: duckdb.DuckDBPyConnection, labels: str, features: str, key: str, label_ts="ts", feat_ts="ts"):
    """ASOF join: latest feature row with feat_ts <= label_ts per key. Rows with no earlier feature get NULLs (no leakage)."""
    return con.execute(f"""
        SELECT l.*, f.* EXCLUDE ({key}, {feat_ts})
        FROM {labels} l ASOF LEFT JOIN {features} f
          ON l.{key} = f.{key} AND l.{label_ts} >= f.{feat_ts}""")


def leakage_check(con, joined: str, label_ts="ts", feat_ts_col="feat_ts"):
    """Returns count of rows where the joined feature timestamp is after the label (must be 0)."""
    return con.execute(f"SELECT count(*) FROM {joined} WHERE {feat_ts_col} > {label_ts}").fetchone()[0]
