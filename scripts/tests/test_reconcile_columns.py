"""Offline tests for reconcile_columns.py: SQL generation, metric comparison, normalisation and row diff. No databases."""
import datetime as dt, decimal, os, sys
SK = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, SK)
import reconcile_columns as R


def test_classify_types():
    assert R.classify("integer") == "number" and R.classify("numeric(38,10)") == "number"
    assert R.classify("double precision") == "float" and R.classify("real") == "float"
    assert R.classify("character varying(256)") == "string" and R.classify("character(3)") == "string"
    assert R.classify("timestamp with time zone") == "tstz" and R.classify("timestamp without time zone") == "ts"
    assert R.classify("date") == "date" and R.classify("boolean") == "bool"
    assert R.classify("super") == "unsupported" and R.classify("geometry") == "unsupported"


def test_metric_sql_numeric_and_string():
    m = dict((k, (r, d)) for k, r, d in R.metric_sql("amount", "number", "decimal(18,2)"))
    assert set(m) == {"non_null", "nulls", "distinct", "sum", "min", "max", "avg"}
    assert m["sum"] == ('SUM("amount")', "SUM(`amount`)")                          # decimals summed in their own type (exact)
    m = dict((k, (r, d)) for k, r, d in R.metric_sql("qty", "number", "int"))
    assert "DECIMAL(38,0)" in m["sum"][0] and "DECIMAL(38,0)" in m["sum"][1]
    m = dict((k, (r, d)) for k, r, d in R.metric_sql("code", "string", "string"))
    assert {"min_length", "max_length", "distinct_lengths"} <= set(m) and "LENGTH(\"code\")" in m["min_length"][0]


def test_metric_sql_timestamps_avoid_session_timezone():
    m = dict((k, (r, d)) for k, r, d in R.metric_sql("event_ts", "ts", "timestamp_ntz"))
    assert m["min"][1] == "CAST(MIN(`event_ts`) AS STRING)"                         # no date_format on NTZ (DST-gap shift)
    m = dict((k, (r, d)) for k, r, d in R.metric_sql("event_ts_utc", "tstz", "timestamp"))
    assert "unix_micros(MAX(`event_ts_utc`))" in m["max"][1] and "HH24:MI:SS.US" in m["max"][0]


def test_compare_metric():
    assert R.compare_metric("non_null", "number", "10", "10") == "PASS"
    assert R.compare_metric("non_null", "number", "10", "11") == "FAIL"
    assert R.compare_metric("sum", "number", "12.50", "12.5") == "PASS"             # decimal normalisation
    assert R.compare_metric("avg", "number", "107663.976896171", "107663.97689617083") == "PASS"   # equal at 15 digits
    assert R.compare_metric("avg", "number", "0.502144096175269", "0.502144096175267") == "WARN"   # 15th digit differs, within 1e-6
    assert R.compare_metric("avg", "number", "24824.1074045455", "24824.107492727308") == "WARN"  # within 1e-6 relative
    assert R.compare_metric("avg", "number", "1.0", "1.1") == "FAIL"
    assert R.compare_metric("sum", "number", "1.0", "1.0000001") == "FAIL"          # exact for non-float sums
    assert R.compare_metric("min", "ts", "2024-01-01 10:00:00.000000", "2024-01-01 10:00:00") == "PASS"
    assert R.compare_metric("min", "ts", None, None) == "PASS" and R.compare_metric("min", "ts", None, "x") == "FAIL"
    assert R.worst(["PASS", "WARN"]) == "WARN" and R.worst(["WARN", "FAIL"]) == "FAIL"


def test_normalisation_matches_across_engines():
    assert R.norm_rs(dt.datetime(2024, 3, 10, 2, 45, 0, 281396)) == R.norm_db("2024-03-10 02:45:00.281396", "string")
    assert R.norm_rs(dt.datetime(2024, 1, 1, 10)) == R.norm_db("2024-01-01 10:00:00", "string")
    assert R.norm_rs(31.8709677419355) == R.norm_db("31.870967741935484", "double")
    assert R.norm_rs(decimal.Decimal("12.50")) == "12.50" and R.norm_db("12.50", "decimal(18,2)") == "12.50"
    assert R.norm_rs(True) == R.norm_db("true", "boolean")


def test_diff_rows_keyed():
    cols = ["id", "amount", "code"]
    src = [("1", "10.00", "a"), ("2", "20.00", "b"), ("3", "30.00", "c")]
    tgt = [("1", "10.00", "a"), ("2", "20.01", "b"), ("4", "40.00", "d")]
    d = R.diff_rows(src, tgt, cols, ["id"], 100)
    types = {(x["type"], tuple(x["key"].values())) for x in d}
    assert types == {("VALUE_MISMATCH", ("2",)), ("MISSING_IN_TARGET", ("3",)), ("MISSING_IN_SOURCE", ("4",))}
    vm = next(x for x in d if x["type"] == "VALUE_MISMATCH")
    assert vm["columns"] == {"amount": {"source": "20.00", "target": "20.01"}}
    assert len(R.diff_rows(src, tgt, cols, ["id"], 1)) == 1                          # --max-diffs


def test_diff_rows_hash_multiset():
    cols = ["a", "b"]
    src = [("x", "1"), ("x", "1"), ("y", "2")]
    tgt = [("x", "1"), ("y", "2"), ("z", "3")]
    d = R.diff_rows(src, tgt, cols, [], 100)
    assert {(x["type"], x["count"], x["row"]["a"]) for x in d} == {("MISSING_IN_TARGET", 1, "x"), ("MISSING_IN_SOURCE", 1, "z")}
    assert R.diff_rows(src, list(src), cols, [], 100) == []


def test_pack_and_html():
    t = {"table": "s.t", "kind": "table", "status": "FAIL", "row_count": {"source": 1, "target": 1, "match": True},
         "columns": [{"name": "a", "type": "integer", "status": "FAIL", "metrics": {"sum": {"source": "1", "target": "2", "match": False, "status": "FAIL"}}}],
         "row_diffs": [{"key": {"a": 1}, "type": "VALUE_MISMATCH", "columns": {"a": {"source": 1, "target": 2}}}], "phase_b": "keyed"}
    d = R.pack([t, dict(t, table="s.u", status="PASS", row_diffs=[])])
    assert d["summary"] == {"total": 2, "pass": 1, "warn": 0, "fail": 1, "error": 0, "accepted": 0, "columns": 2, "metrics": 2}
    h = R.render_html(d)
    assert "<title>Column Reconciliation</title>" in h and 'class="bad"' in h and 'data-s="FAIL"' in h


def test_merge_applies_decisions_only_to_semantic_fails(tmp_path, monkeypatch):
    import json, subprocess
    os.makedirs(tmp_path / "clusters" / "a")
    base = {"table": "s.t", "kind": "view", "status": "FAIL", "row_count": {"source": 1, "target": 1, "match": True}, "columns": [], "row_diffs": [], "phase_b": "keyed"}
    tabs = [dict(base, data_identical=True), dict(base, table="s.u"), dict(base, table="s.v", data_identical=True)]
    json.dump(R.pack(tabs, cluster="a"), open(tmp_path / "clusters" / "a" / "recon_columns.json", "w"))
    json.dump({"s.t": "accept Databricks semantics", "s.u": "accept"}, open(tmp_path / "recon_decisions.json", "w"))
    subprocess.run([sys.executable, os.path.join(SK, "reconcile_columns.py"), "--merge", "--output", "m.json"], cwd=tmp_path, check=True, capture_output=True)
    d = json.load(open(tmp_path / "m.json")); st = {t["table"]: t["status"] for t in d["tables"]}
    assert st == {"s.t": "ACCEPTED", "s.u": "FAIL", "s.v": "FAIL"}        # s.u has real row differences: a decision cannot hide it
    assert d["summary"]["accepted"] == 1 and d["summary"]["fail"] == 2
