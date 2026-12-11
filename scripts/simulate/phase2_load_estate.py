"""Phase 2 (simulate): create the generated schemas on a simulated Redshift server and COPY their data from S3.
usage: phase2_load_estate.py [--manifest M] [--estate DIR] [--resume]
  --manifest  simulate manifest for this server (default estate/manifest.json; multi-cluster: clusters/<c>/sim_manifest.json)
  --estate    gen_estate.py output dir with ddl/ (default: estate)
  --resume    skip tables whose row count already matches; TRUNCATE + reload the rest (no DDL)
Data must already be in s3://$BUCKET/estate/<schema>.<table>/ (aws s3 sync <estate>/data s3://$BUCKET/estate/).
Env from the cluster's state.env: REDSHIFT_HOST, RS_DB, RS_USER, RS_PASS, BUCKET, IAM_ROLE. THREADS (default 8, resume 24)."""
import os, re, json, argparse, rs, concurrent.futures as cf
ap = argparse.ArgumentParser(); ap.add_argument("--manifest", default="estate/manifest.json"); ap.add_argument("--estate", default="estate")
ap.add_argument("--resume", action="store_true"); a = ap.parse_args()
B, ROLE = os.environ["BUCKET"], os.environ["IAM_ROLE"]
man = json.load(open(a.manifest))
if not a.resume:
    c = rs.connect(); cur = c.cursor()
    for app, A in man["apps"].items():
        cur.execute(f"DROP SCHEMA IF EXISTS {A['schema']} CASCADE")
        for stmt in [s for s in re.sub(r"--[^\n]*", "", open(f"{a.estate}/ddl/{A['schema']}.sql").read()).split(";") if s.strip()]:
            cur.execute(stmt)
    print("DDL done", flush=True)
jobs = [(A["schema"], m["table"], m["rows"]) for A in man["apps"].values() for m in A["tables"]]
def load(j):
    s, t, n = j; cc = rs.connect(); k = cc.cursor()
    if a.resume:
        k.execute(f"SELECT COUNT(*) FROM {s}.{t}"); got = k.fetchone()[0]
        if got == n: cc.close(); return s, t, n, got
        if got: k.execute(f"TRUNCATE {s}.{t}")
    k.execute(f"COPY {s}.{t} FROM 's3://{B}/estate/{s}.{t}/' IAM_ROLE '{ROLE}' CSV GZIP NULL AS '\\\\N' TIMEFORMAT 'auto'")
    k.execute(f"SELECT COUNT(*) FROM {s}.{t}"); got = k.fetchone()[0]; cc.close()
    return s, t, n, got
bad = tot = done = 0
with cf.ThreadPoolExecutor(int(os.environ.get("THREADS", "24" if a.resume else "8"))) as ex:
    for s, t, n, got in ex.map(load, jobs):
        tot += got; done += 1
        if got != n: bad += 1; print("MISMATCH", s, t, n, got, flush=True)
        if done % 100 == 0: print("progress", done, flush=True)
print(f"[LOAD {os.environ.get('CLUSTER', '')}] tables={len(jobs)} rows={tot:,} mismatches={bad}", flush=True)
