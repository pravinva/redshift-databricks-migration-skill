"""Replay a BI / scheduler / ad hoc workload on the simulated servers so the query history has real usage (simulate mode).

usage: run_workload.py setup <cluster>          create svc_tableau, svc_cognos, svc_controlm, svc_analyst + grants (passwords -> state.env)
       run_workload.py run <cluster> [--scale 1] [--users u1,u2]  replay the queries as those users (needs setup + phase_etl.py src done)
       run_workload.py offline                  write clusters/<c>/usage.json predicted from the metadata, no cluster (tests)
Workload per server, from $MIG_DIR/metadata and the merged manifest:
  svc_tableau   every Tableau datasource table (SELECT ... LIMIT) and custom SQL, repeated by workbook popularity (stale workbooks: none)
  svc_cognos    every Cognos query subject, data-module table and PowerCube source
  svc_controlm  every Control-M job: CTAS SELECT bodies, procedure CALLs, data-quality queries
  svc_analyst   ad hoc SELECTs on the remaining objects, except the 'dark' slice (DARK_PCT) left unused on purpose
Run from $MIG_DIR with the cluster's env (run_cluster.sh <c> -- python ... changes into clusters/<c>; this script uses $MIG_DIR)."""
import os, re, sys, json, secrets, collections, concurrent.futures as cf
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
MIG = os.environ.get("MIG_DIR", "."); os.chdir(MIG)
from meta_common import estate
import multicluster as MC
USERS = ["svc_tableau", "svc_cognos", "svc_controlm", "svc_analyst"]
op = sys.argv[1]; CL = sys.argv[2] if len(sys.argv) > 2 and not sys.argv[2].startswith("--") else None
SCALE = float(sys.argv[sys.argv.index("--scale") + 1]) if "--scale" in sys.argv else 1.0
man, objs = estate()
_DBC = {v["database"]: c for c, v in man["clusters"].items()}
_DBN = collections.Counter(v["database"] for v in man["clusters"].values())
_HOSTC = {(v.get("host") or "").lower(): c for c, v in man["clusters"].items() if v.get("host")}
class _Lookup(dict):   # host first (several servers can share a database name such as "prod"), unique database name second
    def get(self, db, host=None):
        if isinstance(db, dict): db, host = db.get("name"), db.get("hostName")
        c = _HOSTC.get((host or "").lower())
        return c or (_DBC.get(db) if _DBN.get(db, 0) == 1 else None)
DBC = _Lookup()

def plan():
    """[(cluster, user, sql, repeat)]"""
    W = []; touched = collections.defaultdict(set)
    def add(c, user, sql, n, *refs):
        W.append((c, user, sql, max(1, int(n * SCALE)))); touched[c] |= set(refs)
    tb = MC.load_json("metadata/tableau.json", {"data": {"workbooks": [], "publishedDatasources": []}})["data"]
    for w in tb["workbooks"]:
        n = 0 if w["viewCount"] == 0 else min(6, 1 + w["viewCount"] // 400)
        if not n: continue
        for d in w["embeddedDatasources"]:
            for cs in d["customSQLTables"]:
                c = DBC.get(cs["database"]) or DBC.get(*[(t["database"]["name"], t["database"].get("hostName")) for t in cs["tables"]][0]); add(c, "svc_tableau", cs["query"], n, *[(t["schema"], t["name"]) for t in cs["tables"]])
            if not d["customSQLTables"]:
                for t in d["upstreamTables"]:
                    c = DBC.get(t["database"])
                    if (c, t["schema"], t["name"]) in objs: add(c, "svc_tableau", f'SELECT * FROM {t["schema"]}.{t["name"]} LIMIT 500', n, (t["schema"], t["name"]))
    for p in tb["publishedDatasources"]:
        for t in p["upstreamTables"]:
            c = DBC.get(t["database"]); add(c, "svc_tableau", f'SELECT COUNT(*) FROM {t["schema"]}.{t["name"]}', 2, (t["schema"], t["name"]))
    cg = MC.load_json("metadata/cognos.json", {}); ds = {d["name"]: DBC.get(d["database"], d.get("host")) for d in cg.get("datasources", [])}
    for m in cg.get("fm_models", []):
        for x in m["query_subjects"]: add(ds.get(m["datasource"]), "svc_cognos", f'SELECT * FROM {x["source_schema"]}.{x["source_object"]} LIMIT 200', 2, (x["source_schema"], x["source_object"]))
    for m in cg.get("data_modules", []):
        for x in m["tables"]: add(ds.get(m["datasource"]), "svc_cognos", f'SELECT * FROM {x["source_schema"]}.{x["source_object"]} LIMIT 200', 1, (x["source_schema"], x["source_object"]))
    for p in cg.get("powercubes", []): add(ds.get(p["datasource"]), "svc_cognos", f'SELECT * FROM {p["source_schema"]}.{p["source_object"]}', 1, (p["source_schema"], p["source_object"]))
    ctm = MC.load_json("metadata/controlm.json", {}); prof = {k: DBC.get(v.get("DatabaseName"), v.get("Host")) for k, v in ctm.items() if isinstance(v, dict) and v.get("Type", "").startswith("ConnectionProfile")}
    for F in ctm.values():
        if not (isinstance(F, dict) and F.get("Type") == "Folder"): continue
        for j, d in F.items():
            if not isinstance(d, dict) or not d.get("Type", "").startswith("Job:Database"): continue
            c = prof.get(d["ConnectionProfile"])
            if d["Type"].endswith("StoredProcedure"):
                for ps in d.get("x-ParameterSets") or [[]]:
                    add(c, "svc_controlm", f"CALL {d['Schema']}.{d['StoredProcedure']}(" + ", ".join("'" + p.replace("'", "''") + "'" for p in ps) + ")", 1, (d["Schema"], d["StoredProcedure"]))
            elif d["Type"].endswith("SQLScript"):
                s, f = d["SQLScript"].split("/")[-2:]; o = next((v for v in objs.values() if v["cluster"] == c and v["schema"] == s and v["kind"] == "CTAS" and f.endswith(f"_{v['name']}.sql")), None)
                if o:
                    body = re.split(r"\bAS\s*\n", o["text"], maxsplit=1, flags=re.I)[-1].strip().rstrip(";")
                    add(c, "svc_controlm", f"SELECT COUNT(*) FROM (\n{body}\n) q", 1, (s, o["name"]), *MC.sql_refs(body, s, {(v['schema'], v['name']) for v in objs.values() if v['cluster'] == c})["reads"])
            else:
                for st in [x for x in d["Query"].split(";") if x.strip()]:
                    m = re.search(r"FROM\s+(\w+)\.(\w+)", st); add(c, "svc_controlm", st.strip(), 1, *([m.groups()] if m else []))
    for (c, s, o), v in sorted(objs.items()):        # ad hoc analysts touch everything else except the dark slice
        if v["dark"] or (s, o) in touched[c] or v["kind"] == "PROC": continue
        add(c, "svc_analyst", f"SELECT * FROM {s}.{o} LIMIT 50", 1, (s, o))
    return W

if op == "offline":
    W = plan(); per = collections.defaultdict(lambda: collections.defaultdict(lambda: {"queries": 0, "users": set()}))
    for c, user, sql, n in W:
        r = MC.sql_refs(sql, None, {(v["schema"], v["name"]) for v in objs.values() if v["cluster"] == c})
        for s, o in r["reads"] | r["writes"]:
            d = per[c][f"{s}.{o}"]; d["queries"] += n; d["users"].add(user)
    for c in man["clusters"]:
        out = {"window_days": 30, "source": "offline-prediction", "queries_scanned": sum(n for cc, _, _, n in W if cc == c),
               "objects": {k: {"queries": v["queries"], "users": sorted(v["users"]), "first_seen": None, "last_seen": None} for k, v in sorted(per[c].items())}}
        json.dump(out, open(f"clusters/{c}/usage.json", "w"), indent=1)
        print(f"[WORKLOAD offline] {c}: queries={out['queries_scanned']} objects_used={len(out['objects'])}")
    sys.exit(0)

import psycopg2, rs
st = f"clusters/{CL}/state.env"
def put(k, v):
    lines = [l for l in open(st) if not l.startswith(f"export {k}=")] + [f"export {k}='{v}'\n"]
    open(st, "w").writelines(lines); os.chmod(st, 0o600)
if op == "setup":
    env = MC.read_env(st); c = rs.connect(); k = c.cursor()
    schemas = [A["schema"] for A in man["apps"].values() if A["source_cluster"] == CL]
    for u in USERS:
        pw = env.get(f"PW_{u.upper()}") or ("Wk" + secrets.token_hex(10) + "7!")
        k.execute("SELECT 1 FROM pg_user WHERE usename = %s", (u,))
        k.execute(f"ALTER USER {u} PASSWORD %s" if k.fetchone() else f"CREATE USER {u} PASSWORD %s", (pw,)); put(f"PW_{u.upper()}", pw)
    for s in schemas:
        for u in USERS:
            k.execute(f"GRANT USAGE ON SCHEMA {s} TO {u}"); k.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {s} TO {u}")
        k.execute(f"GRANT ALL ON ALL TABLES IN SCHEMA {s} TO svc_controlm"); k.execute(f"GRANT EXECUTE ON ALL PROCEDURES IN SCHEMA {s} TO svc_controlm")
    print(f"[WORKLOAD setup] {CL}: users={USERS} schemas={len(schemas)} (passwords in {st})")
elif op == "run":
    env = MC.read_env(st); W = [w for w in plan() if w[0] == CL]
    def run(user):
        cc = psycopg2.connect(host=env["REDSHIFT_HOST"], port=5439, dbname=env["RS_DB"], user=user, password=env[f"PW_{user.upper()}"], sslmode="require", connect_timeout=20)
        cc.autocommit = True; k = cc.cursor(); ok = bad = 0
        for _, u, sql, n in W:
            if u != user: continue
            for _ in range(n):
                try: k.execute(sql); k.fetchall() if k.description else None; ok += 1
                except Exception as e: bad += 1; print(f"  {user} FAILED {sql[:80]!r}: {str(e)[:120]}", flush=True)
        cc.close(); return user, ok, bad
    RUN_USERS = sys.argv[sys.argv.index("--users") + 1].split(",") if "--users" in sys.argv else USERS   # replay only these users
    with cf.ThreadPoolExecutor(len(RUN_USERS)) as ex:
        for user, ok, bad in ex.map(run, RUN_USERS): print(f"[WORKLOAD run] {CL} {user}: ok={ok} failed={bad}", flush=True)
