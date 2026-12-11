"""Create the topology's Redshift datashares between simulated servers (same AWS account, Redshift Serverless namespaces).

usage: create_datashares.py [--datashares metadata/datashares.json] [--drop]
For each share: on the producer CREATE DATASHARE, ADD SCHEMA + ALL TABLES for each schema, GRANT USAGE TO NAMESPACE '<consumer>';
on each consumer CREATE DATABASE <share>_db FROM DATASHARE <share> OF NAMESPACE '<producer>'. Namespace ids come from
`aws redshift-serverless get-namespace`. Idempotent (existing shares / databases are kept). --drop removes them.
Run from $MIG_DIR; per-server credentials from clusters/<c>/state.env. Writes metadata/datashares_created.json."""
import os, sys, json, argparse, subprocess
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import psycopg2, multicluster as MC
ap = argparse.ArgumentParser(); ap.add_argument("--datashares", default="metadata/datashares.json"); ap.add_argument("--drop", action="store_true"); a = ap.parse_args()
D = json.load(open(a.datashares))
def env(c): return MC.read_env(f"clusters/{c}/state.env")
def conn(c, db=None):
    e = env(c); k = psycopg2.connect(host=e["REDSHIFT_HOST"], port=5439, dbname=db or e["RS_DB"], user=e["RS_USER"], password=e["RS_PASS"],
                                     sslmode="require", connect_timeout=60)
    k.autocommit = True; return k
NSID = {}
def nsid(c):
    if c not in NSID:
        NSID[c] = subprocess.check_output(["aws", "redshift-serverless", "get-namespace", "--namespace-name", env(c)["NS"],
                                           "--query", "namespace.namespaceId", "--output", "text"], text=True).strip()
    return NSID[c]
done = []
for s in D["datashares"]:
    p, name = s["producer"], s["share"]; pc = conn(p).cursor()
    if a.drop:
        for c in s["consumers"]:
            conn(c).cursor().execute(f"DROP DATABASE IF EXISTS {name}_db")
        pc.execute(f"DROP DATASHARE IF EXISTS {name}"); continue
    pc.execute("SELECT 1 FROM svv_datashares WHERE share_name = %s AND share_type = 'OUTBOUND'", (name,))
    if not pc.fetchone(): pc.execute(f"CREATE DATASHARE {name} SET PUBLICACCESSIBLE TRUE")
    for sch in s["schemas"]:
        try: pc.execute(f"ALTER DATASHARE {name} ADD SCHEMA {sch}")
        except psycopg2.Error as e:
            if "already" not in str(e).lower(): raise
        pc.execute(f"ALTER DATASHARE {name} ADD ALL TABLES IN SCHEMA {sch}")
    for c in s["consumers"]:
        pc.execute(f"GRANT USAGE ON DATASHARE {name} TO NAMESPACE '{nsid(c)}'")
        cc = conn(c).cursor(); cc.execute("SELECT 1 FROM pg_database WHERE datname = %s", (f"{name}_db",))
        if not cc.fetchone(): cc.execute(f"CREATE DATABASE {name}_db FROM DATASHARE {name} OF NAMESPACE '{nsid(p)}'")
        cc.execute(f"SELECT count(*) FROM svv_datashare_objects WHERE share_name = %s", (name,)); n = cc.fetchone()[0]
        done.append({"share": name, "producer": p, "consumer": c, "consumer_database": f"{name}_db", "objects_visible": n})
        print(f"[DATASHARE] {name}: {p} -> {c} ({name}_db, {n} objects visible)", flush=True)
if not a.drop:
    json.dump({"created": done, "namespaces": NSID}, open("metadata/datashares_created.json", "w"), indent=1)
print(f"[DATASHARES] {'dropped' if a.drop else 'created'} {len(D['datashares'])} shares, {len(done)} consumer grants")
