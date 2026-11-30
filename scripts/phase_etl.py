"""Create converted objects on Databricks in dependency order (and, in simulate mode, run the source ETL on Redshift).
usage: phase_etl.py [src|tgt|both] [schema ...]
Live mode never writes to the source cluster: 'src' is refused. Optional CALL harness: etl_calls/<schema>.sql
(Redshift CALLs; run on both sides in simulate mode, converted CALLs run on Databricks in live mode)."""
import os, sys, re, collections, rs, dbsql, manifest, convert_v5 as C, concurrent.futures as cf
side = sys.argv[1]; only = sys.argv[2:]
man = manifest.load(); CAT = os.environ["CATALOG"]
if man["mode"] == "live" and side in ("src", "both"): sys.exit("live mode: the source cluster is read-only; run 'tgt'")
apps = [A for A in man["apps"].values() if not only or A["schema"] in only]
def run_src(A):
    c = rs.connect(); k = c.cursor(); n = 0
    for e in A["etl"]:
        if e["kind"] == "CTAS": k.execute(f"DROP TABLE IF EXISTS {A['schema']}.{e['object']}")
        if e["kind"] == "PROC" and e.get("output"): k.execute(f"DROP TABLE IF EXISTS {A['schema']}.{e['output']}")
    for e in sorted(A["etl"], key=lambda x: (x.get("level", 0), x["file"])):
        for st in open(f"estate/etl/{A['schema']}/{e['file']}").read().split("--@@"):
            if st.strip(): k.execute(st)
        n += 1
    c.close(); return A["schema"], n
def run_one(job):
    A, e = job; ts = C.tgt_schema(A["schema"]); path = f"sql/etl/{ts}/{e['file']}"
    if not os.path.exists(path): return f"{ts}/{e['file']}", "MISSING (in review queue?)"
    try:
        if e["kind"] == "PROC" and e.get("output"): dbsql.sql(f"DROP TABLE IF EXISTS {CAT}.{ts}.{e['output']}")
        for st in open(path).read().split("--@@"):
            st = st.strip().rstrip(";").strip()
            if st: dbsql.sql(st)
        return f"{ts}/{e['file']}", "OK"
    except Exception as x: return f"{ts}/{e['file']}", f"FAIL {str(x)[:300]}"
def run_calls():
    out = []
    for A in apps:
        f = f"etl_calls/{A['schema']}.sql"
        if not os.path.exists(f): continue
        for st in [x.strip() for x in open(f).read().split(";") if x.strip()]:
            m = re.match(r"(?is)CALL\s+\"?(\w+)\"?\.\"?(\w+)\"?\s*\((.*)\)$", st)
            try: dbsql.sql(f"CALL {CAT}.{C.tgt_schema(m.group(1))}.{m.group(2)}({m.group(3)})"); out.append((st[:80], "OK"))
            except Exception as x: out.append((st[:80], f"FAIL {str(x)[:200]}"))
    return out
if side in ("src", "both"):
    with cf.ThreadPoolExecutor(8) as ex: print("src", list(ex.map(run_src, apps))[:3], "...", flush=True)
res = []
if side in ("tgt", "both"):
    by_level = collections.defaultdict(list)
    for A in apps:
        for e in A["etl"]: by_level[e.get("level", 0)].append((A, e))
    for lv in sorted(by_level):                       # objects in one level do not depend on each other
        with cf.ThreadPoolExecutor(int(os.environ.get("THREADS", "8"))) as ex: res += list(ex.map(run_one, by_level[lv]))
    calls = run_calls() if man["mode"] == "live" else []
    bad = [r for r in res + calls if r[1] != "OK"]
    print(f"[ETL] tgt objects={len(res)} ok={sum(1 for r in res if r[1] == 'OK')} calls={len(calls)} failed={len(bad)}")
    for r in bad[:20]: print("  ", r)
