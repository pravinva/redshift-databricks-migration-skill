"""Discovery evidence: what was checked on each server and in each metadata source, and how the dependency graph and
waves were derived. Re-runs the read-only catalog checks (counts only) so the evidence shows exactly what each query returns.

usage: discovery_evidence.py [--out discovery_evidence.json]      run from $MIG_DIR (source servers reachable)
Sections: checks (SQL + result per server), discovered (per server), keys, usage (by user, top objects), metadata (per source,
edges by type with samples and provenance, unresolved), lineage (edges parsed from SQL with samples), graph (nodes/edges by kind
and type, SCCs, units, deprecation derivation, scoring distribution), objects (per-object explorer data)."""
import os, re, sys, json, argparse, collections
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import psycopg2, multicluster as MC
ap = argparse.ArgumentParser(); ap.add_argument("--out", default="discovery_evidence.json"); a = ap.parse_args()
man = json.load(open("estate/manifest.json")); plan = MC.load_json("wave_plan.json", {}); g = MC.load_json("graph/dep_graph.json", {"nodes": [], "edges": []})
CL = list(man["clusters"]); disc = MC.load_json("estate/discovery.json", {})
SCOPE = "nspname LIKE 'a\\\\_%'"
CHECKS = [
    ("Schemas", "Which schemas exist (system and external schemas excluded)", "SELECT count(*) FROM pg_namespace WHERE nspname LIKE 'a\\\\_%'"),
    ("Tables and views", "Every relation in scope: relkind r = table, v = view", "SELECT c.relkind, count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname LIKE 'a\\\\_%' AND c.relkind IN ('r','v') GROUP BY 1"),
    ("Columns and types", "Every column with its Redshift type (format_type) and NOT NULL flag", "SELECT count(*) FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname LIKE 'a\\\\_%' AND c.relkind IN ('r','v') AND a.attnum > 0 AND NOT a.attisdropped"),
    ("Sizes and row estimates", "svv_table_info: size (1 MB blocks) and tbl_rows per table", "SELECT count(*), sum(tbl_rows) FROM svv_table_info WHERE \"schema\" LIKE 'a\\\\_%'"),
    ("Primary / unique keys", "pg_constraint contype p/u: join keys for Lakebridge and dbt tests", "SELECT count(*) FROM pg_constraint c JOIN pg_class k ON k.oid = c.conrelid JOIN pg_namespace n ON n.oid = k.relnamespace WHERE n.nspname LIKE 'a\\\\_%' AND c.contype IN ('p','u')"),
    ("Materialized views", "svv_mv_info (stv_mv_info is restricted on Serverless)", "SELECT count(*) FROM svv_mv_info WHERE schema_name LIKE 'a\\\\_%'"),
    ("Stored procedures", "pg_proc_info prokind p; bodies read with SHOW PROCEDURE", "SELECT count(*) FROM pg_proc_info p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname LIKE 'a\\\\_%' AND p.prokind = 'p'"),
    ("User-defined functions", "pg_proc_info prokind f with language (SQL converted, Python flagged for manual)", "SELECT count(*) FROM pg_proc_info p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname LIKE 'a\\\\_%' AND p.prokind = 'f'"),
    ("External schemas", "Spectrum / federated schemas are reported, not migrated", "SELECT count(*) FROM svv_external_schemas"),
    ("Datashares", "Datashares in or out of the namespace", "SELECT count(*) FROM svv_datashares"),
    ("Query history", "sys_query_history: statements in the last 7 days (usage evidence)", "SELECT count(*) FROM sys_query_history WHERE start_time > DATEADD(day, -7, GETDATE())"),
    ("Users", "Database users (to exclude the migration user from usage)", "SELECT count(*) FROM pg_user")]
PER_OBJECT = ["SHOW VIEW <schema>.<view> for every view (definition, deparsed by Redshift)", "SHOW PROCEDURE <schema>.<proc>(<args>) for every procedure",
              "SELECT COUNT(*) per table (exact row counts; svv_table_info is an estimate)",
              "Uniqueness probe on candidate keys (id, <table>_id, *_id/_key/_sk/_no/_number/_code): COUNT(*) = COUNT(DISTINCT k) = COUNT(k)",
              "pg_get_late_binding_view_cols() for late-binding views", "--sql-dir scheduler scripts: a single CREATE TABLE AS over an existing table becomes a CTAS model"]
checks = []
for c in CL:
    e = MC.read_env(f"clusters/{c}/state.env")
    k = psycopg2.connect(host=e["REDSHIFT_HOST"], port=5439, dbname=e["RS_DB"], user=e["RS_USER"], password=e["RS_PASS"], sslmode="require", connect_timeout=30); k.autocommit = True
    cur = k.cursor()
    for name, why, sql in CHECKS:
        try: cur.execute(sql); r = cur.fetchall(); val = ", ".join(" ".join(str(x) for x in row) for row in r)
        except Exception as ex: val = f"error: {str(ex).splitlines()[0][:120]}"
        checks.append({"server": c, "check": name, "why": why, "sql": sql.replace("\\\\", "\\"), "result": val})
    k.close()
# ---------------- discovered per server ----------------
dsc = []
for c in CL:
    d = MC.load_json(f"clusters/{c}/estate/discovery.json", {}); m = MC.load_json(f"clusters/{c}/estate/manifest.json", {"apps": {}})
    T = [t for A in m["apps"].values() for t in A["tables"]]; Ecode = [e for A in m["apps"].values() for e in A["etl"]]
    dsc.append({"server": c, "database": man["clusters"][c]["database"], "schemas": len(m["apps"]), "tables": len(T), "rows": sum(t.get("rows") or 0 for t in T),
                "keys_pk": sum(1 for t in T if t.get("pk")), "keys_probed": sum(1 for t in T if t.get("key") and not t.get("pk")), "keyless": sum(1 for t in T if not t.get("key")),
                "code": dict(collections.Counter(e["kind"] for e in Ecode)), "ctas_from_scripts": d.get("ctas_from_scripts", 0),
                "unsupported_types": len(d.get("unsupported_types", [])), "mapped_with_note": len(d.get("mapped_with_note", [])), "manual_udfs": len(d.get("manual_udfs", [])),
                "external_schemas": len(d.get("external_schemas", {})), "datashares": len(d.get("datashares", []))})
# ---------------- usage ----------------
usage = []
for c in CL:
    u = MC.load_json(f"clusters/{c}/usage.json", {"objects": {}}); by = collections.Counter(); objs = u.get("objects", {})
    for o, v in objs.items():
        for x in v.get("users", []): by[x] += 1
    top = sorted(objs.items(), key=lambda kv: -kv[1]["queries"])[:8]
    usage.append({"server": c, "source": u.get("source"), "window_days": u.get("window_days"), "queries": u.get("queries_scanned"), "excluded_users": u.get("excluded_users"),
                  "objects_used": len(objs), "objects_by_user": dict(by), "top": [{"object": o, "queries": v["queries"], "users": v["users"]} for o, v in top]})
# ---------------- metadata edges with provenance ----------------
N = {n["id"]: n for n in g["nodes"]}
PROV = {"report_to_table": "Tableau Metadata API: workbook.embeddedDatasources[].upstreamTables[] (or customSQLTables[].tables[])",
        "datasource_to_table": "Tableau Metadata API: publishedDatasources[].upstreamTables[]", "report_to_datasource": "Tableau Metadata API: embeddedDatasources[].upstreamDatasources[]",
        "job_to_table": "Control-M SQLScript file parsed (tables created / read) or EmbeddedQuery text", "job_to_proc": "Control-M Job:Database:StoredProcedure (Schema + StoredProcedure)",
        "flow_order": "Control-M Flow.Sequence (soft: not a wave constraint)", "event_wait": "Control-M eventsToWaitFor -> the job that adds the event (soft)",
        "cognos_package_to_table": "Cognos FM model query subjects / data module tables", "cube_to_table": "Cognos PowerCube source", "cube_to_job": "Cognos PowerCube refresh job in Control-M",
        "cognos_report_to_package": "Cognos report -> package / data module", "lineage": "Parsed from the object's SQL (FROM / JOIN / CALL references)",
        "proc_writes": "Procedure body INSERT / UPDATE / DELETE targets", "maintained_by": "Procedure output table maintained by the procedure"}
by_type = collections.defaultdict(list)
for e in g["edges"]: by_type[e["type"]].append(e)
def label(i):
    n = N.get(i, {}); k = n.get("kind", "")
    return f"{k.lower().replace('_', ' ')} {i.split(':', 2)[-1] if i.startswith('db:') else n.get('name', i)}" + (f" ({n.get('cluster')})" if i.startswith("db:") else "")
edges = [{"type": t, "count": len(v), "hard": t not in ("flow_order", "event_wait"), "provenance": PROV.get(t, ""),
          "samples": [{"from": label(e["from"]), "to": label(e["to"])} for e in v[:: max(1, len(v) // 5)][:5]]} for t, v in sorted(by_type.items(), key=lambda kv: -len(kv[1]))]
ds = MC.load_json("estate/discovery_summary.json", {})
meta = {"tableau": ds.get("tableau", {}), "controlm": ds.get("controlm", {}), "cognos": ds.get("cognos", {}), "unresolved": man.get("unresolved", []),
        "procedure_calls": ds.get("procedure_calls_from_controlm"), "files": {"tableau": "metadata/tableau.json", "controlm": "metadata/controlm.json", "cognos": "metadata/cognos.json"}}
# ---------------- graph derivation ----------------
kinds = collections.Counter(n.get("kind") for n in g["nodes"])
st = collections.Counter(n.get("usage_status") for n in g["nodes"] if n["id"].startswith("db:"))
lev = {k: dict(collections.Counter(o.get(k) for o in plan.get("objects", {}).values() if o.get(k) is not None)) for k in ("run_cost", "risk_removal", "change_effort", "capability")}
graph = {"nodes": len(g["nodes"]), "edges": len(g["edges"]), "kinds": dict(kinds), "usage_status": dict(st), "sccs": plan.get("sccs_multi", []),
         "units": plan.get("migration_units"), "largest_unit": plan.get("largest_unit"), "deprecation": len(plan.get("deprecation_candidates", [])),
         "levers": lev, "regulated_regex": plan.get("regulated_regex"), "targets": plan.get("targets"), "actual": plan.get("actual"), "violations": plan.get("dependency_violations"),
         "cross_wave": plan.get("cross_wave_edges"), "cross_wave_scheduler": plan.get("cross_wave_scheduler_edges")}
# ---------------- per-object explorer ----------------
out_e, in_e = collections.defaultdict(list), collections.defaultdict(list)
for e in g["edges"]: out_e[e["from"]].append((e["to"], e["type"])); in_e[e["to"]].append((e["from"], e["type"]))
objs = {}
for n in g["nodes"]:
    i = n["id"]; p = plan.get("objects", {}).get(i, {})
    objs[i] = {"k": n.get("kind"), "c": n.get("cluster"), "w": p.get("wave"), "t": n.get("tier"), "why": n.get("why") or [], "u": n.get("usage_status"),
               "q": (n.get("usage") or {}).get("queries") if isinstance(n.get("usage"), dict) else None, "s": [p.get(x) for x in ("run_cost", "risk_removal", "change_effort", "capability", "value")],
               "o": [[t, ty, (plan.get("objects", {}).get(t) or {}).get("wave")] for t, ty in out_e[i][:40]], "i": [[f, ty, (plan.get("objects", {}).get(f) or {}).get("wave")] for f, ty in in_e[i][:40]]}
json.dump({"checks": checks, "per_object_checks": PER_OBJECT, "discovered": dsc, "usage": usage, "metadata": meta, "edges": edges, "graph": graph, "objects": objs},
          open(a.out, "w"), indent=1, default=str)
print(f"[DISCOVERY EVIDENCE] checks={len(checks)} servers={len(CL)} edge_types={len(edges)} objects={len(objs)} -> {a.out}")
