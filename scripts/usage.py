"""Query-usage evidence per object from the Redshift query history (read-only). Feeds deprecation candidates and run-cost scores.

usage: usage.py [--days 30] [--exclude-users admin,svc_migration] [--out usage.json]
Run per cluster (run_cluster.sh <c> -- python $SK/usage.py) after discover.py: reads estate/manifest.json for the object list.
Source: SYS_QUERY_HISTORY (Serverless and provisioned RA3; ~7 days retained on Serverless), falling back to STL_QUERY +
STL_QUERYTEXT (provisioned; 2-5 days). For a longer window export audit logs (useractivitylog) and pass --log FILE.
Queries by the migration user (RS_USER) are always excluded so discovery, UNLOAD and reconciliation don't count as usage.
Output: {"window_days", "source", "queries_scanned", "objects": {"schema.object": {"queries", "users", "first_seen", "last_seen"}}}
Objects missing from "objects" had no query in the window: build_dep_graph.py marks them UNOBSERVED_IN_WINDOW."""
import os, re, sys, json, argparse, collections
import rs, manifest, multicluster as MC
ap = argparse.ArgumentParser(); ap.add_argument("--days", type=int, default=30); ap.add_argument("--exclude-users", default="")
ap.add_argument("--out", default="usage.json"); ap.add_argument("--log", help="useractivitylog export (one query per line, 'user=... LOG: <sql>')"); a = ap.parse_args()
man = manifest.load(); excl = {u for u in a.exclude_users.split(",") if u} | {os.environ.get("RS_USER", "admin"), "rdsdb"}
known = set()
for A in man["apps"].values():
    s = A["schema"].lower(); known |= {(s, t["table"].lower()) for t in A["tables"]}
    known |= {(s, (e.get("output") or e["object"]).lower()) for e in A["etl"]} | {(s, e["object"].lower()) for e in A["etl"]}
c = rs.connect(); k = c.cursor()
def q(sql):
    k.execute(sql); return k.fetchall()
rows, source = [], None
if a.log:
    source = f"log:{a.log}"
    for line in open(a.log, errors="replace"):
        m = re.search(r"user=(\S+).*?LOG:\s*(.*)$", line)
        if m: rows.append((m.group(1), None, m.group(2)))
else:
    users = {r[0]: r[1] for r in q("SELECT usesysid, usename FROM pg_user")}
    try:
        hist = q(f"""SELECT user_id, start_time, query_text FROM sys_query_history
                     WHERE start_time > DATEADD(day, -{a.days}, GETDATE()) AND status = 'success'
                       AND query_type IN ('SELECT', 'INSERT', 'UPDATE', 'DELETE', 'CTAS', 'UTILITY', 'COPY', 'UNLOAD', 'OTHER')""")
        source = "sys_query_history"
    except Exception:
        if not c.autocommit: c.rollback()
        hist = q(f"""SELECT q.userid, q.starttime, LISTAGG(t.text) WITHIN GROUP (ORDER BY t.sequence) FROM stl_query q JOIN stl_querytext t USING (query)
                     WHERE q.starttime > DATEADD(day, -{a.days}, GETDATE()) AND q.aborted = 0 GROUP BY 1, 2, q.query""")
        source = "stl_query"
    rows = [(users.get(u, str(u)), t, txt or "") for u, t, txt in hist]
obj = collections.defaultdict(lambda: {"queries": 0, "users": set(), "first_seen": None, "last_seen": None}); scanned = 0
for user, t, txt in rows:
    if user in excl or re.match(r"\s*(UNLOAD|COPY|SHOW|SET|ANALYZE|VACUUM|GRANT|CREATE USER|ALTER USER)\b", txt, re.I): continue
    scanned += 1
    r = MC.sql_refs(txt, None, known)
    for s, o in r["reads"] | r["writes"]:
        d = obj[f"{s}.{o}"]; d["queries"] += 1; d["users"].add(user); ts = str(t) if t else None
        if ts: d["first_seen"] = min(filter(None, [d["first_seen"], ts])); d["last_seen"] = max(filter(None, [d["last_seen"], ts]))
out = {"window_days": a.days, "source": source, "queries_scanned": scanned, "excluded_users": sorted(excl),
       "objects": {k2: {**v, "users": sorted(v["users"])} for k2, v in sorted(obj.items())}}
json.dump(out, open(a.out, "w"), indent=1)
print(f"[USAGE {os.environ.get('CLUSTER', '')}] source={source} window={a.days}d queries={scanned} objects_used={len(obj)}/{len(known)}")
