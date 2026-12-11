"""Offline tests for explain_check.py classification (the warehouse call is stubbed). No Databricks needed."""
import os, sys, pytest
SK = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, SK)
for k, v in {"DATABRICKS_HOST": "https://x", "DATABRICKS_TOKEN": "t", "DATABRICKS_WORKSPACE_ID": "1", "WAREHOUSE_ID": "w"}.items():
    os.environ.setdefault(k, v)
import explain_check as X

PLAN_ERR = ("Error occurred during query planning: [TABLE_OR_VIEW_NOT_FOUND] The table or view "
            "`cat`.`s`.`{t}` cannot be found. Verify the spelling")

def stub(monkeypatch, text=None, raise_msg=None):
    def sql(stmt, timeout=0):
        if raise_msg: raise RuntimeError(raise_msg)
        return ["plan"], [[text]]
    monkeypatch.setattr(X.dbsql, "sql", sql)

def test_ok(monkeypatch):
    stub(monkeypatch, "== Physical Plan ==\nProject ...")
    assert X.check_one(("f.sql", 0, "SELECT 1"), set())["status"] == "OK"

def test_missing_object_made_by_another_file_is_deferred(monkeypatch):
    stub(monkeypatch, PLAN_ERR.format(t="v_upstream"))
    r = X.check_one(("f.sql", 0, "CREATE OR REPLACE VIEW cat.s.v AS SELECT * FROM cat.s.v_upstream"), {"cat.s.v_upstream"})
    assert r["status"] == "DEFERRED" and r["missing"] == "cat.s.v_upstream"

def test_missing_object_nobody_creates_fails(monkeypatch):
    stub(monkeypatch, PLAN_ERR.format(t="legacy_extract"))
    r = X.check_one(("f.sql", 0, "SELECT * FROM cat.s.legacy_extract"), {"cat.s.other"})
    assert r["status"] == "FAIL" and r["error_class"] == "TABLE_OR_VIEW_NOT_FOUND"

def test_parse_error_raised_is_fail_with_class(monkeypatch):
    stub(monkeypatch, raise_msg='FAILED: \n[UNSUPPORTED_DATATYPE] Unsupported data type "BPCHAR". SQLSTATE: 0A000')
    r = X.check_one(("f.sql", 0, "SELECT a::bpchar FROM t"), set())
    assert r["status"] == "FAIL" and r["error_class"] == "UNSUPPORTED_DATATYPE"

def test_procedure_body_skipped(monkeypatch):
    stub(monkeypatch, raise_msg="should not be called")
    r = X.check_one(("p.sql", 0, "CREATE OR REPLACE PROCEDURE c.s.p() LANGUAGE SQL AS BEGIN SELECT 1; END"), set())
    assert r["status"] == "SKIPPED"

def test_statements_split_and_creates(tmp_path):
    f = tmp_path / "x.sql"
    f.write_text("CREATE OR REPLACE TABLE c.s.t (a INT)\n;\n--@@\nCREATE OR REPLACE VIEW `c`.`s`.`v` AS SELECT 1;\n")
    parts = list(X.statements(str(f)))
    assert len(parts) == 2 and not parts[0][1].endswith(";")
    assert {X.norm(n) for _, s in parts for n in X.CREATES.findall(s)} == {"c.s.t", "c.s.v"}
