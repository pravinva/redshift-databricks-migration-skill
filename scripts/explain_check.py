"""EXPLAIN validation: compile every converted statement on the Databricks warehouse without running it.

Run from a server's directory after its tables are loaded (Phase 5) and before the dbt job (Phase 6):
    run_cluster.sh <c> --upto N -- python explain_check.py            # writes sql/explain_report.json
    python explain_check.py --selftest                               # proves which defect classes EXPLAIN catches

EXPLAIN parses, resolves and plans a statement (tables, columns, functions, argument counts, types the analyzer can
infer, permissions) but never executes it, so it is free of side effects and takes about a second per statement.
It does NOT prove results are correct (function semantics, NULL/sort/timezone/integer-division differences) or catch
data-dependent runtime errors (bad casts on real values) - the dbt build, Lakebridge and the exact cross-check do that.

Outcomes per statement:
  OK        compiled and planned
  FAIL      parse or analysis error -> fix the rule/conversion before building
  DEFERRED  references an object another converted file creates that is not built yet (dbt builds it in DAG order,
            and the build validates it); a missing object that NO converted file creates is a FAIL
  SKIPPED   SQL-scripting procedure bodies (validated by execution: the CALL harness / CC-5)
"""
import concurrent.futures as cf, glob, json, os, re, sys, time
import dbsql

ERR_MARK = "Error occurred during query planning"
CREATES = re.compile(r"(?i)CREATE\s+(?:OR\s+REPLACE\s+)?(?:TABLE|VIEW|MATERIALIZED\s+VIEW|FUNCTION|PROCEDURE)\s+(?:IF\s+NOT\s+EXISTS\s+)?([\w`.]+)")
NOT_FOUND = re.compile(r"\[(?:TABLE_OR_VIEW_NOT_FOUND|UNRESOLVED_ROUTINE)[^\]]*\].*?`([^`]+)`\.`([^`]+)`\.`([^`]+)`", re.S)

def norm(name): return name.replace("`", "").lower()

def statements(path):
    sql = open(path).read()
    for i, part in enumerate(p.strip().rstrip(";").strip() for p in sql.split("--@@")):
        if part: yield i, part

def explain(stmt):
    """Returns (ok, error_class, message)."""
    try:
        _, rows = dbsql.sql("EXPLAIN " + stmt, timeout=600)
    except RuntimeError as e:                       # parse errors are raised, not returned as plan text
        msg = " ".join(str(e).split())
        return False, (re.search(r"\[([A-Z_.]+)\]", msg) or [None, "PARSE_ERROR"])[1], msg[:600]
    txt = "\n".join(str(r[0]) for r in rows)
    if ERR_MARK in txt:
        msg = txt.split(ERR_MARK, 1)[1].strip()
        return False, (re.search(r"\[([A-Z_.]+)\]", msg) or [None, "ANALYSIS_ERROR"])[1], msg[:600]
    return True, None, None

def check_one(item, produced):
    path, idx, stmt = item
    if re.match(r"(?is)CREATE\s+(OR\s+REPLACE\s+)?PROCEDURE", stmt) and "LANGUAGE SQL" in stmt.upper():
        return {"file": path, "part": idx, "status": "SKIPPED", "reason": "SQL scripting body: validated by execution (CALL harness)"}
    t0 = time.time(); ok, cls, msg = explain(stmt)
    r = {"file": path, "part": idx, "seconds": round(time.time() - t0, 2)}
    if ok: r["status"] = "OK"; return r
    m = NOT_FOUND.search(msg or "")
    missing = ".".join(m.groups()).lower() if m else None
    if missing and missing in produced:
        r.update(status="DEFERRED", error_class=cls, missing=missing, reason="created by another converted file, not built yet")
    else:
        r.update(status="FAIL", error_class=cls, missing=missing, message=msg)
    return r

def run(threads=8):
    files = sorted(glob.glob("sql/ddl/**/*.sql", recursive=True) + glob.glob("sql/etl/**/*.sql", recursive=True))
    items = [(f, i, s) for f in files for i, s in statements(f)]
    produced = {norm(n) for _, _, s in items for n in CREATES.findall(s)}
    t0 = time.time()
    with cf.ThreadPoolExecutor(threads) as ex:
        res = list(ex.map(lambda it: check_one(it, produced), items))
    summ = {k: sum(1 for r in res if r["status"] == k) for k in ("OK", "FAIL", "DEFERRED", "SKIPPED")}
    by_class = {}
    for r in res:
        if r["status"] == "FAIL": by_class[r["error_class"]] = by_class.get(r["error_class"], 0) + 1
    rep = {"cluster": os.environ.get("CLUSTER"), "statements": len(res), "files": len(files), "summary": summ,
           "fail_by_class": by_class, "seconds": round(time.time() - t0, 1), "results": res}
    json.dump(rep, open("sql/explain_report.json", "w"), indent=1)
    print(f"[EXPLAIN] {os.environ.get('CLUSTER', '')} statements={len(res)} ok={summ['OK']} fail={summ['FAIL']} "
          f"deferred={summ['DEFERRED']} skipped={summ['SKIPPED']} in {rep['seconds']}s")
    for r in [r for r in res if r["status"] == "FAIL"][:15]:
        print("   FAIL", r["file"], r["error_class"], (r.get("message") or "")[:160].replace("\n", " "))
    return rep

# Known-bad conversions (the kinds of defect a rule gap produces) and whether EXPLAIN is expected to catch them.
def selftest(table):
    cases = [
        ("Redshift type left in (pre-R21 ::bpchar)", f"SELECT code::bpchar FROM {table}", True),
        ("Column dropped/renamed by a rule", f"SELECT no_such_col FROM {table}", True),
        ("Reference to an object that was never migrated", f"SELECT * FROM {table}_legacy_extract", True),
        ("Redshift-only function left in", f"SELECT json_extract_path_text(code, 'a') FROM {table}", True),
        ("Wrong argument count", f"SELECT date_trunc('MONTH') FROM {table}", True),
        ("Type mismatch the analyzer can see", f"SELECT array_contains(code, 1) FROM {table}", True),
        ("Redshift syntax left in (DISTKEY)", f"CREATE TABLE {table}_x (id INT) DISTKEY(id)", True),
        ("Correct conversion", f"SELECT upper(btrim(code)) FROM {table}", False),
        ("Wrong semantics, valid SQL (integer division)", f"SELECT CAST(qty AS INT) / 2 FROM {table}", False),
        ("Data-dependent error (cast of a non-date string)", f"SELECT CAST(code AS DATE) FROM {table}", False),
    ]
    out = []
    for name, stmt, should_fail in cases:
        ok, cls, msg = explain(stmt)
        out.append({"case": name, "sql": stmt, "explain_rejects": not ok, "error_class": cls, "expected_reject": should_fail,
                    "as_expected": (not ok) == should_fail})
        print(f"  {'REJECTED' if not ok else 'passed  '}  {name}  {cls or ''}")
    d = os.path.join(os.environ.get("MIG_DIR", "."), "explain"); os.makedirs(d, exist_ok=True)
    json.dump(out, open(os.path.join(d, "selftest.json"), "w"), indent=1)
    print(f"[EXPLAIN selftest] {sum(o['as_expected'] for o in out)}/{len(out)} as expected")
    return out

if __name__ == "__main__":
    if "--selftest" in sys.argv:
        if len(sys.argv) <= sys.argv.index("--selftest") + 1: sys.exit("usage: explain_check.py --selftest <catalog.schema.table>")
        selftest(sys.argv[sys.argv.index("--selftest") + 1])
    else:
        sys.exit(1 if run(int(os.environ.get("EXPLAIN_THREADS", "8")))["summary"]["FAIL"] else 0)
