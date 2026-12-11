"""POC: create consumer-side views that read through Redshift datashares, then capture their definitions back from
Redshift (pg_views) into clusters/<server>/estate/etl/poc_share/ so column_lineage.py traces them like discovery would.
usage (from $MIG_DIR, cluster env loaded): run_cluster.sh insurance -- python create_share_consumer_views.py [views.sql]"""
import os, sys, rs
SQL = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(os.path.abspath(__file__)), "poc_share_views.sql")
c = rs.connect(); k = c.cursor()
for st in open(SQL).read().split("--@@"):
    st = "\n".join(l for l in st.splitlines() if not l.strip().startswith("--")).strip()
    if st: k.execute(st)
k.execute("SELECT viewname, definition FROM pg_views WHERE schemaname = 'poc_share' ORDER BY viewname")
out = os.path.join(os.environ.get("CLUSTER_DIR", "."), "estate", "etl", "poc_share"); os.makedirs(out, exist_ok=True)
for i, (v, d) in enumerate(k.fetchall()):
    body = d.strip()
    if not body.lower().startswith("create"): body = f"CREATE OR REPLACE VIEW poc_share.{v} AS\n{body}"
    p = os.path.join(out, f"{9001 + i:04d}_view_{v}.sql"); open(p, "w").write(body.rstrip().rstrip(";") + "\n")
    k.execute(f"SELECT COUNT(*) FROM poc_share.{v}"); print(f"  {v}: {k.fetchone()[0]} rows -> {p}")
c.close()
