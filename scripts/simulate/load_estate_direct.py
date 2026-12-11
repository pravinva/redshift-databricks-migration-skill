"""Load a small generated estate into a simulated Redshift server without S3 (INSERT batches over the Redshift connection),
then create its code objects (views, SQL UDFs, procedures + CALLs) in file order. For test estates (< ~1M rows) when
the S3 COPY path (phase2_load_estate.py) is not available, e.g. AWS credentials have expired.

usage: load_estate_direct.py --manifest clusters/<c>/sim_manifest.json --estate <gen dir> [--create-db] [--admin-db dev]
Env (cluster state.env): REDSHIFT_HOST, RS_DB (target database), RS_USER, RS_PASS. --create-db creates RS_DB first by
connecting to --admin-db. Recreates the manifest's schemas (DROP SCHEMA ... CASCADE) in RS_DB only.
"""
from __future__ import annotations
import argparse, csv, gzip, io, json, os, re, sys, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import psycopg2, psycopg2.extras, rs

ap = argparse.ArgumentParser(); ap.add_argument("--manifest", required=True); ap.add_argument("--estate", required=True)
ap.add_argument("--create-db", action="store_true"); ap.add_argument("--admin-db", default="dev"); ap.add_argument("--batch", type=int, default=2000)
a = ap.parse_args()
man = json.load(open(a.manifest)); db = os.environ["RS_DB"]
if not re.fullmatch(r"[a-z_][a-z0-9_]*", db): sys.exit(f"unexpected database name {db!r}")
if a.create_db:
    c = psycopg2.connect(host=os.environ["REDSHIFT_HOST"], port=5439, dbname=a.admin_db, user=os.environ["RS_USER"], password=os.environ["RS_PASS"], sslmode="require", connect_timeout=30)
    c.autocommit = True; k = c.cursor(); k.execute("SELECT 1 FROM pg_database WHERE datname = %s", (db,))
    if not k.fetchone(): k.execute(f"CREATE DATABASE {db}"); print(f"created database {db}", flush=True)
    c.close()
c = rs.connect(); k = c.cursor(); t0 = time.time(); rows = 0
for app, A in man["apps"].items():
    s = A["schema"]; k.execute(f"DROP SCHEMA IF EXISTS {s} CASCADE")
    for st in [x for x in re.sub(r"--[^\n]*", "", open(f"{a.estate}/ddl/{s}.sql").read()).split(";") if x.strip()]: k.execute(st)
    for m in A["tables"]:
        cols = ", ".join(m["cols"]); path = f"{a.estate}/data/{s}.{m['table']}/part-00.csv.gz"
        with gzip.open(path, "rt", encoding="utf-8", newline="") as f:
            batch = []
            for r in csv.reader(f):
                batch.append([None if v == r"\N" else v for v in r])
                if len(batch) >= a.batch:
                    psycopg2.extras.execute_values(k, f"INSERT INTO {s}.{m['table']} ({cols}) VALUES %s", batch, page_size=a.batch); rows += len(batch); batch = []
            if batch: psycopg2.extras.execute_values(k, f"INSERT INTO {s}.{m['table']} ({cols}) VALUES %s", batch, page_size=a.batch); rows += len(batch)
        k.execute(f"SELECT COUNT(*) FROM {s}.{m['table']}"); n = k.fetchone()[0]
        if n != m["rows"]: sys.exit(f"{s}.{m['table']}: loaded {n} rows, expected {m['rows']}")
    for f in sorted(os.listdir(f"{a.estate}/etl/{s}")):
        for st in open(f"{a.estate}/etl/{s}/{f}").read().split("--@@"):
            if st.strip(): k.execute(st)
    print(f"{s}: {len(A['tables'])} tables, {len(os.listdir(f'{a.estate}/etl/{s}'))} code objects", flush=True)
c.close()
print(f"[LOAD DIRECT] {db}: {rows:,} rows in {time.time() - t0:.0f}s")
