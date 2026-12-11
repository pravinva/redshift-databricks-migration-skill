"""Tableau repoint plan: every workbook / datasource connection and table mapped from Redshift to Databricks, with status
and proof, plus rewritten Tableau datasource files (.tds) ready to publish.

usage: tableau_repoint.py [--out tableau]        run from $MIG_DIR after the migration (and scorecard.py run DC-3 for proofs)
Inputs : metadata/tableau.json (Metadata API shape), estate/manifest.json, wave_plan.json, lb_results.json, recon_exact.json,
         scorecard/results/queries_detail.json (report-level query diffs: EU-2 datasources, DC-3 custom SQL)
Outputs: tableau/repoint_plan.json; tableau/tds/<datasource>.redshift.tds and .databricks.tds (before / after);
         per workbook: READY (every table migrated and verified), BLOCKED (a table is excluded or never existed), with the proof per datasource.
Connection rewrite: class 'redshift' (server, port 5439, dbname, schema) -> class 'databricks' (server = workspace host,
v-http-path = /sql/1.0/warehouses/<WAREHOUSE_ID>, catalog = CATALOG, schema = target schema). Custom SQL is converted with the
same playbook rules as the dbt models. Open one .tds in Tableau Desktop to confirm the connector attributes for your Tableau version
before bulk publishing (the Tableau REST API cannot change a connection's connector class; republish the rewritten files)."""
import os, re, json, html, argparse, collections
import multicluster as MC, convert_v5 as C
ap = argparse.ArgumentParser(); ap.add_argument("--out", default="tableau"); a = ap.parse_args()
os.makedirs(f"{a.out}/tds", exist_ok=True)
man = json.load(open("estate/manifest.json")); tb = json.load(open("metadata/tableau.json"))["data"]
plan = MC.load_json("wave_plan.json", {}).get("objects", {})
lb = {(o["schema"], o["table"]): o for o in MC.load_json("lb_results.json", {}).get("objects", [])}
xc = {x["object"]: x for x in MC.load_json("recon_exact.json", {}).get("results", [])}
qd = MC.load_json("scorecard/results/queries_detail.json", [])
CAT = os.environ["CATALOG"]; HOST = os.environ.get("DATABRICKS_HOST", "").replace("https://", "").rstrip("/")
HTTP = f"/sql/1.0/warehouses/{os.environ.get('WAREHOUSE_ID', '')}"
DBC = {v["database"]: c for c, v in man["clusters"].items()}; HOSTC = {v["database"]: v.get("host") for c, v in man["clusters"].items()}
def target(c, s, o):
    i = MC.db_id(c, s, o); p = plan.get(i)
    if p is None: return None, "BLOCKED", "object not found on any server"
    if not p.get("wave"): return None, "BLOCKED", "excluded as deprecation candidate (no queries, no consumers): restore it or drop the reference"
    ts = C.tgt_schema(s); ok_lb = str((lb.get((s, o)) or {}).get("status", "")).lower() == "true"; ok_x = (xc.get(f"{s}.{o}") or {}).get("status") == "PASS"
    return f"{CAT}.{ts}.{o}", "READY" if ok_lb and ok_x else "CHECK", f"wave {p['wave']}; Lakebridge {'OK' if ok_lb else '—'}, cross-check {'PASS' if ok_x else '—'}"
def proof(wb, kind, tables=()):
    if kind == "DC-3": labels = {f"custom SQL in '{wb}'"}
    else: labels = {f"'{wb}' datasource {x['source'].split('.', 1)[1]}" for x in tables}
    hits = [q for q in qd if q["test"] == kind and q["label"] in labels]
    return [{"test": q["test"], "ok": q["ok"], "detail": q["detail"], "rs_s": q.get("rs_s"), "db_s": q.get("db_s")} for q in hits]
def tds(name, conn, relations):
    rel = "".join(relations)
    return (f"<?xml version='1.0' encoding='utf-8' ?>\n<datasource formatted-name='{html.escape(name, quote=True)}' inline='true' version='18.1'>\n"
            f"  <connection class='federated'>\n    <named-connections>\n      <named-connection caption='{conn['caption']}' name='{conn['name']}'>\n"
            f"        <connection {' '.join(k + "='" + html.escape(str(v), quote=True) + "'" for k, v in conn['attrs'].items())} />\n"
            f"      </named-connection>\n    </named-connections>\n{rel}  </connection>\n</datasource>\n")
def safe(n): return re.sub(r"[^\w.-]+", "_", n)[:120]
wbs = []; counts = collections.Counter()
for w in tb["workbooks"]:
    dss = []
    for d in w["embeddedDatasources"]:
        tabs = []; dbs = set()
        for t in d["upstreamTables"]:
            dbn = t["database"]["name"]; c = DBC.get(dbn); dbs.add(dbn)
            tgt, st, why = target(c, t["schema"], t["name"]) if c else (None, "BLOCKED", "unknown server")
            tabs.append({"source": f"{dbn}.{t['schema']}.{t['name']}", "server": c, "target": tgt, "status": st, "why": why})
        sql = [{"source_sql": cs["query"], "target_sql": C.convert_sql(C.deparse_normalise(cs["query"]), "Q")} for cs in d["customSQLTables"]]
        st = "BLOCKED" if any(x["status"] == "BLOCKED" for x in tabs) else "READY" if all(x["status"] == "READY" for x in tabs) else "CHECK"
        pr = proof(w["name"], "DC-3") if sql else proof(w["name"], "EU-2", tabs)
        if pr and not all(p["ok"] for p in pr): st = "CHECK"
        # before / after datasource files
        before, after = [], []
        for x in tabs:
            if x["server"] is None: continue
            _, s, o = x["source"].split(".")
            before.append(f"    <relation connection='redshift.{x['server']}' name='{o}' table='[{s}].[{o}]' type='table' />\n")
            if x["target"]: after.append(f"    <relation connection='databricks.sql' name='{o}' table='[{x['target'].split('.')[1]}].[{o}]' type='table' />\n")
        for q in sql:
            before.append(f"    <relation connection='redshift.{tabs[0]['server'] if tabs else 'x'}' name='Custom SQL Query' type='text'>{html.escape(q['source_sql'])}</relation>\n")
            after.append(f"    <relation connection='databricks.sql' name='Custom SQL Query' type='text'>{html.escape(q['target_sql'])}</relation>\n")
        c0 = tabs[0]["server"] if tabs else None; db0 = next(iter(dbs), "")
        fn = safe(d["name"])
        open(f"{a.out}/tds/{fn}.redshift.tds", "w").write(tds(d["name"], {"caption": HOSTC.get(db0) or db0, "name": f"redshift.{c0}",
             "attrs": {"class": "redshift", "server": HOSTC.get(db0) or db0, "port": "5439", "dbname": db0, "sslmode": "require", "username": "svc_tableau"}}, before))
        if st != "BLOCKED":
            open(f"{a.out}/tds/{fn}.databricks.tds", "w").write(tds(d["name"], {"caption": HOST, "name": "databricks.sql",
                 "attrs": {"class": "databricks", "server": HOST, "port": "443", "v-http-path": HTTP, "dbname": CAT, "authentication": "auth-token", "username": "token"}}, after))
        dss.append({"name": d["name"], "servers": sorted({x["server"] for x in tabs if x["server"]}), "tables": tabs, "custom_sql": sql,
                    "status": st, "proof": pr, "tds": {"before": f"tds/{fn}.redshift.tds", "after": f"tds/{fn}.databricks.tds" if st != "BLOCKED" else None}})
    servers = sorted({s for d in dss for s in d["servers"]})
    wst = "BLOCKED" if any(d["status"] == "BLOCKED" for d in dss) else "READY" if all(d["status"] == "READY" for d in dss) else "CHECK"
    counts[wst] += 1
    wbs.append({"workbook": w["name"], "project": w.get("projectName"), "owner": (w.get("owner") or {}).get("username"), "views": len(w.get("views", [])),
                "view_count": w.get("viewCount"), "stale": w.get("viewCount") == 0, "servers": servers, "cross_server": len(servers) > 1,
                "status": wst, "datasources": dss,
                "note": "Blends data from several Redshift servers; on Databricks every table is in one catalog, so the blend can become a single join" if len(servers) > 1 else ""})
out = {"target": {"host": HOST, "http_path": HTTP, "catalog": CAT}, "summary": {"workbooks": len(wbs), **counts,
       "datasources": sum(len(w["datasources"]) for w in wbs), "cross_server_workbooks": sum(w["cross_server"] for w in wbs),
       "stale_workbooks": sum(w["stale"] for w in wbs), "with_query_proof": sum(1 for w in wbs if any(d["proof"] for d in w["datasources"]))}, "workbooks": wbs}
json.dump(out, open(f"{a.out}/repoint_plan.json", "w"), indent=1)
print(f"[TABLEAU REPOINT] {out['summary']} -> {a.out}/repoint_plan.json, {len(os.listdir(f'{a.out}/tds'))} .tds files")
