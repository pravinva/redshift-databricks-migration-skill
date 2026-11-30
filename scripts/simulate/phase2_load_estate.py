import os, json, re, rs, concurrent.futures as cf
B, ROLE = os.environ["BUCKET"], os.environ["IAM_ROLE"]
man = json.load(open("estate/manifest.json"))
c = rs.connect(); cur = c.cursor()
cur.execute("DROP SCHEMA IF EXISTS sor_ccr, sds, sds_dm, sor_spy, punt CASCADE")   # earlier 16-table slice
for app, A in man["apps"].items():
    cur.execute(f"DROP SCHEMA IF EXISTS {A['schema']} CASCADE")
    for stmt in [s for s in re.sub(r"--[^\n]*", "", open(f"estate/ddl/{A['schema']}.sql").read()).split(";") if s.strip()]:
        cur.execute(stmt)
print("DDL done")
jobs = [(A["schema"], m["table"], m["rows"]) for A in man["apps"].values() for m in A["tables"]]
def load(j):
    s, t, n = j; cc = rs.connect(); k = cc.cursor()
    k.execute(f"COPY {s}.{t} FROM 's3://{B}/estate/{s}.{t}/' IAM_ROLE '{ROLE}' CSV GZIP NULL AS '\\\\N' TIMEFORMAT 'auto'")
    k.execute(f"SELECT COUNT(*) FROM {s}.{t}"); got = k.fetchone()[0]; cc.close()
    return s, t, n, got
bad = 0; tot = 0
with cf.ThreadPoolExecutor(8) as ex:
    for s, t, n, got in ex.map(load, jobs):
        tot += got
        if got != n: bad += 1; print("MISMATCH", s, t, n, got)
print(f"loaded tables={len(jobs)} rows={tot:,} mismatches={bad}")
