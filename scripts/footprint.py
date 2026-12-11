"""Phase 7: inventory what already exists in the Databricks workspace and map its overlap with the Redshift estate.

usage: footprint.py [--out footprint.json] [--days 90] [--exclude-catalog C ...] [--max-tables 400000]
Run from $MIG_DIR after merge_manifests.py (reads estate/manifest.json). Read-only: system tables and information_schema.
What it finds
  catalogs / schemas      system.information_schema.catalogs + schemata (type, owner, created) and table counts per schema
  dbt-managed tables      tables written by statements carrying dbt's query comment ('"app": "dbt"') in system.query.history
                          over --days, plus schemas whose tables follow dbt layer names (stg_ / dim_ / fct_ / int_) as a weaker signal
  Fivetran-ingested       tables with Fivetran system columns (_fivetran_synced / _fivetran_deleted / _fivetran_id)
  overlap                 Redshift objects (schema.table) whose table name exists in the workspace: exact schema+table match,
                          table-name match only, and the catalogs they sit in. Excluded catalogs (the migration's own targets) are
                          not counted as overlap.
Writes footprint.json; report/gate1_package.py renders it. Each query has a timeout; a failed query is recorded, not fatal."""
import os, re, sys, json, time, argparse, collections
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import dbsql
ap = argparse.ArgumentParser(); ap.add_argument("--out", default="footprint.json"); ap.add_argument("--days", type=int, default=90)
ap.add_argument("--exclude-catalog", action="append", default=[])
ap.add_argument("--catalog", action="append", default=[], help="scan only these catalogs (their information_schema); recommended on large metastores"); ap.add_argument("--max-tables", type=int, default=400000); a = ap.parse_args()
EXC = set(a.exclude_catalog) | {os.environ.get("CATALOG", ""), os.environ.get("DBT_STAGING_CATALOG", "")} - {""}
SYS = {"system", "samples", "__databricks_internal", "hive_metastore"}
res = {"generated": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "excluded_catalogs": sorted(EXC), "queries": []}
def run(name, sql, bulk=False):
    t = time.time()
    try: r = dbsql.sql_rows_json(sql) if bulk else dbsql.sql(sql)[1]
    except Exception as e:
        res["queries"].append({"name": name, "ok": False, "error": str(e)[:300], "s": round(time.time() - t)}); print(f"[FOOTPRINT] {name}: ERROR {str(e)[:160]}", flush=True); return []
    res["queries"].append({"name": name, "ok": True, "rows": len(r), "s": round(time.time() - t)}); print(f"[FOOTPRINT] {name}: {len(r)} rows {time.time() - t:.0f}s", flush=True)
    return r
CATS = a.catalog
INFO = (lambda v: " UNION ALL ".join(f"SELECT * FROM {c}.information_schema.{v}" for c in CATS)) if CATS else (lambda v: f"system.information_schema.{v}")
cats = run("catalogs", "SELECT catalog_name, catalog_owner, created, comment FROM system.information_schema.catalogs" + (" WHERE catalog_name IN (" + ", ".join(f"'{c}'" for c in CATS) + ")" if CATS else ""))
res["catalogs"] = [{"catalog": c, "owner": o, "created": str(cr)[:10], "comment": (cm or "")[:120]} for c, o, cr, cm in cats if c not in SYS]
sch = run("schemas", f"SELECT catalog_name, schema_name, schema_owner, created FROM ({INFO('schemata')}) WHERE schema_name <> 'information_schema'")
tabs = run("tables", f"SELECT table_catalog, table_schema, table_name, table_type, data_source_format, created, last_altered "
                     f"FROM ({INFO('tables')}) WHERE table_schema <> 'information_schema' AND table_catalog NOT IN ('system', 'samples') LIMIT {a.max_tables}", bulk=True)
per_schema = collections.Counter((t[0], t[1]) for t in tabs)
res["schemas"] = [{"catalog": c, "schema": s, "owner": o, "created": str(cr)[:10], "tables": per_schema.get((c, s), 0)} for c, s, o, cr in sch if c not in SYS]
res["totals"] = {"catalogs": len(res["catalogs"]), "schemas": len(res["schemas"]), "tables": sum(1 for t in tabs if t[0] not in SYS),
                 "by_type": dict(collections.Counter(t[3] for t in tabs if t[0] not in SYS)), "by_format": dict(collections.Counter(t[4] or "?" for t in tabs if t[0] not in SYS))}
fiv = run("fivetran", "SELECT table_catalog, table_schema, table_name, max(CASE WHEN column_name = '_fivetran_synced' THEN 1 ELSE 0 END) "
                      f"FROM ({INFO('columns')}) WHERE column_name IN ('_fivetran_synced', '_fivetran_deleted', '_fivetran_id') "
                      "GROUP BY 1, 2, 3")
res["fivetran"] = {"tables": len(fiv), "schemas": [{"catalog": c, "schema": s, "tables": n} for (c, s), n in
                                                    collections.Counter((r[0], r[1]) for r in fiv).most_common()]}
dbt = run("dbt_query_history", f"""SELECT lower(regexp_extract(statement_text, '(?i)create\\\\s+(?:or\\\\s+replace\\\\s+)?(?:temporary\\\\s+)?(?:table|view|materialized view)\\\\s+(?:if\\\\s+not\\\\s+exists\\\\s+)?`?([\\\\w-]+)`?\\\\.`?([\\\\w-]+)`?\\\\.`?([\\\\w-]+)`?', 0)) AS tgt,
    count(*) AS n, max(start_time) AS last_run, count(DISTINCT executed_by) AS users
  FROM system.query.history
  WHERE start_time > current_timestamp() - INTERVAL {a.days} DAYS AND statement_text LIKE '%"app": "dbt"%'{"".join(f" AND statement_text LIKE '%{c}%'" for c in CATS[:1])}
    AND upper(statement_type) IN ('CREATE', 'CREATE_TABLE_AS_SELECT', 'CREATE_VIEW', 'REPLACE', 'MERGE', 'INSERT')
  GROUP BY 1""")
dbt_t = collections.Counter(); dbt_last = {}
for tgt, n, last, users in dbt:
    m = re.search(r"([\w-]+)`?\.`?([\w-]+)`?\.`?([\w-]+)`?\s*$", (tgt or "").replace("`", ""))
    if m: k = (m.group(1), m.group(2), m.group(3)); dbt_t[k] += int(n); dbt_last[k] = str(last)[:10]
layer = re.compile(r"^(stg|int|dim|fct|fact|mart|base|bre|h|l|s|snap)_", re.I)
lay = collections.Counter((t[0], t[1]) for t in tabs if t[0] not in SYS and layer.match(t[2]))
res["dbt"] = {"tables_by_history": len(dbt_t), "days": a.days,
              "schemas_by_history": [{"catalog": c, "schema": s, "tables": n} for (c, s), n in collections.Counter((k[0], k[1]) for k in dbt_t).most_common()],
              "schemas_by_naming": [{"catalog": c, "schema": s, "tables": n, "share": round(n / max(1, per_schema[(c, s)]), 2)}
                                    for (c, s), n in lay.most_common() if n >= 3 and n / max(1, per_schema[(c, s)]) >= 0.5][:200]}
# ---------------- overlap with the Redshift estate ----------------
man = json.load(open("estate/manifest.json"))
rs_objs = []
for app, A in man["apps"].items():
    for t in A["tables"]: rs_objs.append((A["source_cluster"], A["schema"].lower(), t["table"].lower(), "TABLE"))
    for e in A["etl"]: rs_objs.append((A["source_cluster"], A["schema"].lower(), (e.get("output") or e["object"]).lower(), e["kind"]))
by_name = collections.defaultdict(list)
for t in tabs:
    if t[0] in SYS or t[0] in EXC: continue
    by_name[t[2].lower()].append((t[0], t[1].lower()))
ov = []
for c, s, n, k in rs_objs:
    hits = by_name.get(n, [])
    if not hits: continue
    exact = [h for h in hits if h[1] == s or h[1].endswith("_" + s) or h[1] == re.sub(r"^(sds|ins|sor)_", "", s)]
    ov.append({"cluster": c, "schema": s, "object": n, "kind": k, "match": "schema+table" if exact else "table name",
               "where": sorted({f"{h[0]}.{h[1]}" for h in (exact or hits)})[:6], "catalogs": sorted({h[0] for h in hits})})
res["overlap"] = {"redshift_objects": len(rs_objs), "matched": len(ov), "schema_and_table": sum(1 for o in ov if o["match"] == "schema+table"),
                  "table_name_only": sum(1 for o in ov if o["match"] == "table name"),
                  "by_cluster": dict(collections.Counter(o["cluster"] for o in ov)),
                  "by_catalog": dict(collections.Counter(c for o in ov for c in o["catalogs"]).most_common(25)), "objects": ov}
json.dump(res, open(a.out, "w"), indent=1, default=str)
print(f"[FOOTPRINT] catalogs={res['totals']['catalogs']} schemas={res['totals']['schemas']} tables={res['totals']['tables']} "
      f"dbt_tables={len(dbt_t)} fivetran_tables={len(fiv)} overlap={len(ov)}/{len(rs_objs)} -> {a.out}")
