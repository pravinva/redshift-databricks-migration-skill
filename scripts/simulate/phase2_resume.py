import os, json, rs, concurrent.futures as cf
B, ROLE = os.environ["BUCKET"], os.environ["IAM_ROLE"]
man = json.load(open("estate/manifest.json"))
jobs = [(A["schema"], m["table"], m["rows"]) for A in man["apps"].values() for m in A["tables"]]
def load(j):
    s, t, n = j; cc = rs.connect(); k = cc.cursor()
    k.execute(f"SELECT COUNT(*) FROM {s}.{t}"); got = k.fetchone()[0]
    if got == n: cc.close(); return s, t, n, got, "skip"
    if got: k.execute(f"TRUNCATE {s}.{t}")
    k.execute(f"COPY {s}.{t} FROM 's3://{B}/estate/{s}.{t}/' IAM_ROLE '{ROLE}' CSV GZIP NULL AS '\\\\N' TIMEFORMAT 'auto'")
    k.execute(f"SELECT COUNT(*) FROM {s}.{t}"); got = k.fetchone()[0]; cc.close()
    return s, t, n, got, "load"
bad = tot = done = 0
with cf.ThreadPoolExecutor(int(os.environ.get("THREADS", "24"))) as ex:
    for s, t, n, got, how in ex.map(load, jobs):
        tot += got; done += 1
        if got != n: bad += 1; print("MISMATCH", s, t, n, got, flush=True)
        if done % 100 == 0: print("progress", done, flush=True)
print(f"loaded tables={len(jobs)} rows={tot:,} mismatches={bad}", flush=True)
