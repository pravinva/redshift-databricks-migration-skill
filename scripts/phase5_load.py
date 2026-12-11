"""Phase 5: create converted DDL, COPY INTO from Parquet with a typed SELECT (INT96 -> NTZ via epoch micros (session-TZ free))."""
import os, sys, json, re, manifest, dbsql, concurrent.futures as cf, convert_v5 as C, rs
CAT = os.environ["CATALOG"]
man = manifest.load(); only = sys.argv[1:]
cur = rs.connect().cursor(); meta = C.extract_ddl(cur)   # base tables are looked up by key below
jobs = [(A["schema"], m["table"], m["rows"]) for A in man["apps"].values() for m in A["tables"] if not only or f"{A['schema']}.{m['table']}" in only]
def src_path(s, t):
    if os.environ.get("UNLOAD_EXTERNAL") == "1": return f"s3://{os.environ['BUCKET']}/{os.environ.get('UNLOAD_PREFIX', 'unload').strip('/')}/{s}.{t}/"
    return f"/Volumes/{os.environ.get('STAGE_CATALOG', CAT)}/{os.environ['UTIL_SCHEMA']}/staging/{s}.{t}/"
def load(j):
    s, t, n = j; m = meta[(s, t)]; ts = C.tgt_schema(s)
    dbsql.sql(open(f"sql/ddl/{ts}/{t}.sql").read())
    sel = []
    for c in m["cols"]:
        ty = C.map_type(c["type"]); q = f"`{c['name']}`"
        sel.append(f"timestampadd(MICROSECOND, unix_micros({q}), TIMESTAMP_NTZ'1970-01-01 00:00:00') AS {q}" if ty == "TIMESTAMP_NTZ" else f"CAST({q} AS {ty}) AS {q}")   # INT96 instant -> UTC wall clock, no session TZ
    r = dbsql.sql(f"""COPY INTO {CAT}.{ts}.{t}
FROM (SELECT {', '.join(sel)} FROM '{src_path(s, t)}')
FILEFORMAT = PARQUET COPY_OPTIONS ('force' = 'true')""")
    ins = int(r[1][0][1]) if r[1] else 0
    cnt = int(dbsql.sql(f"SELECT COUNT(*) FROM {CAT}.{ts}.{t}")[1][0][0])
    return s, t, n, ins, cnt
bad = tot = 0
with cf.ThreadPoolExecutor(int(os.environ.get("THREADS", "12"))) as ex:
    for s, t, n, ins, cnt in ex.map(load, jobs):
        tot += cnt
        if not (n == ins == cnt): bad += 1; print("MISMATCH", s, t, n, ins, cnt, flush=True)
print(f"[PHASE 5] tables={len(jobs)} rows={tot:,} mismatches={bad}", flush=True)
