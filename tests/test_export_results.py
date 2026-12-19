import duckdb

from transform.export_results import export


def test_only_small_result_tables_are_copied(tmp_path):
    db = tmp_path / "full.duckdb"
    con = duckdb.connect(str(db))
    con.execute("CREATE TABLE cities AS SELECT 'a' AS city, 'UTC' AS timezone")
    con.execute("CREATE TABLE mart_route_punctuality_daily AS SELECT 'a' AS city, 0.5 AS on_time_share")
    con.execute("CREATE TABLE stop_delays AS SELECT 'a' AS city, 60 AS delay_seconds")
    con.execute("CREATE TABLE int_stop_events AS SELECT 'a' AS city")
    con.execute("CREATE VIEW stg_cities AS SELECT * FROM cities")
    con.close()

    out = tmp_path / "results.duckdb"
    out.write_text("old")  # an earlier export is replaced, not appended to
    copied = export(db, out)

    assert copied == {"cities": 1, "mart_route_punctuality_daily": 1}
    con = duckdb.connect(str(out), read_only=True)
    assert con.execute("SELECT on_time_share FROM mart_route_punctuality_daily").fetchone()[0] == 0.5
