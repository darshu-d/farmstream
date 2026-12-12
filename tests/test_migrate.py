from importlib import resources

from farmstream.migrate import statements


def test_schema_splits_into_single_statements():
    sql = resources.files("farmstream").joinpath("sql/schema.sql").read_text()
    stmts = statements(sql)
    assert len(stmts) > 10
    assert all(";" not in s.rstrip(";").split("\n")[-1] or "'" in s for s in stmts)
    assert any(s.startswith("CREATE MATERIALIZED VIEW IF NOT EXISTS readings_1m") for s in stmts)
