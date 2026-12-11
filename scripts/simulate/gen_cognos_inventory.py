"""Synthetic Cognos Analytics inventory for a simulated estate (names and source references only: Cognos is migrated by hand).

usage: gen_cognos_inventory.py [out=metadata/cognos.json]      also writes the same rows as <out>.csv
JSON: {"datasources": [{name, database, connection_type}],
       "fm_models": [{name, package, datasource, query_subjects: [{name, source_schema, source_object}]}],
       "data_modules": [{name, datasource, tables: [{source_schema, source_object}]}],
       "powercubes": [{name, model, source_schema, source_object, refresh_job}],
       "reports": [{name, package, type, owner, last_run, runs_90d}]}
Every entry is flagged manual_translation_required=true. Run from $MIG_DIR after gen_controlm_metadata.py (cube refresh jobs)."""
import os, csv, json, argparse, datetime as dt
from meta_common import estate, by_cluster, rng, title
ap = argparse.ArgumentParser(); ap.add_argument("out", nargs="?", default="metadata/cognos.json")
ap.add_argument("--datasource-plan", help="datasources per server, e.g. finance=6,corporate-prod=4,sandbox=5 ; names not in the estate are servers "
                "outside the discovery scope (their packages stay unresolved and are reported)"); a = ap.parse_args()
man, objs = estate(); R = rng("cognos"); NOW = dt.date(2026, 12, 1)
POOL = by_cluster(objs, lambda o: o["kind"] in ("TABLE", "VIEW", "CTAS"))
ctm = json.load(open("metadata/controlm.json")) if os.path.exists("metadata/controlm.json") else {}
cube_jobs = {d["Description"].split(" from ")[1]: f"{f}/{j}" for f, F in ctm.items() if isinstance(F, dict) and F.get("Type") == "Folder"
             for j, d in F.items() if isinstance(d, dict) and d.get("Type") == "Job:Command" and " from " in d.get("Description", "")}
PLAN = [(k, int(v)) for k, v in (x.split("=") for x in a.datasource_plan.split(","))] if a.datasource_plan else None
if PLAN:
    DS = []
    for c, n in PLAN:
        v = man["clusters"].get(c, {})
        for k in range(n):
            DS.append({"name": f"RS_{c.upper().replace('-', '_')}" + (f"_{k + 1:02d}" if k else ""), "database": v.get("database", "prod"),
                       "host": v.get("host") or f"{c}.redshift.example", "server": c, "in_scope": c in man["clusters"], "connection_type": "Amazon Redshift (JDBC)"})
else:
    # host identifies the server when several share a database name; without a host, use the "<server>/<database>" form
    DS = [{"name": f"RS_{c.upper()}", "database": v["database"] if v.get("host") else f"{c}/{v['database']}", **({"host": v["host"]} if v.get("host") else {}),
           "server": c, "connection_type": "Amazon Redshift (JDBC)"} for c, v in man["clusters"].items()]
out = {"datasources": DS, "fm_models": [], "data_modules": [], "powercubes": [], "reports": []}
if PLAN:
    POOL = {c: p for c, p in POOL.items() if c in dict(PLAN)}
    for c, n in PLAN:
        if c in man["clusters"]: continue
        ds = f"RS_{c.upper().replace('-', '_')}"            # server outside the discovery scope: package points at objects nobody discovered
        out["fm_models"].append({"name": f"{title(c)} FM Model", "package": f"{title(c)} Package", "datasource": ds,
                                 "query_subjects": [{"name": q.replace("_", " ").title(), "source_schema": "reporting", "source_object": q}
                                                    for q in ("gl_summary", "cost_centre_view", "policy_listing", "premium_bordereau")[:2 + n % 3]]})
def _dsname(c): return f"RS_{c.upper()}" if not PLAN else f"RS_{c.upper().replace('-', '_')}"
for i, (c, pool) in enumerate(sorted(POOL.items())):
    apps = sorted({o["app"] for o in pool})
    for k in range(2):                                     # two Framework Manager models per server
        app = apps[(k * 7 + i) % len(apps)]; qs = [o for o in pool if o["app"] == app][:R.randint(4, 9)]
        out["fm_models"].append({"name": f"{title(app)} FM Model", "package": f"{title(app)} Package", "datasource": _dsname(c),
                                 "query_subjects": [{"name": o["name"].replace("_", " ").title(), "source_schema": o["schema"], "source_object": o["name"]} for o in qs]})
    for k in range(2):                                     # two data modules per server
        app = apps[(k * 5 + i + 3) % len(apps)]; ts = [o for o in pool if o["app"] == app][:R.randint(2, 5)]
        out["data_modules"].append({"name": f"{title(app)} Data Module", "datasource": _dsname(c),
                                    "tables": [{"source_schema": o["schema"], "source_object": o["name"]} for o in ts]})
for key, job in sorted(cube_jobs.items()):
    c, so = key.split(":"); s, o = so.split(".")
    if PLAN and c not in dict(PLAN): continue          # cube on a server without a Cognos datasource in the plan
    out["powercubes"].append({"name": f"{o} cube", "model": f"/cubes/{o}.mdl", "datasource": _dsname(c), "source_schema": s, "source_object": o, "refresh_job": job})
pk = [m["package"] for m in out["fm_models"]] + [d["name"] for d in out["data_modules"]] + [p["name"] for p in out["powercubes"]]
for i in range(30):
    p = pk[i % len(pk)]; stale = R.random() < 0.2
    out["reports"].append({"name": f"{p.replace(' Package', '').replace(' Data Module', '').replace(' cube', '')} - {R.choice(['Monthly Pack', 'Regulatory Return', 'Board Pack', 'Ops Report', 'Variance', 'Listing'])} {i + 1:02d}",
                           "package": p, "type": R.choice(["List", "Crosstab", "Active Report", "Dashboard"]), "owner": f"finance{R.randint(1, 20):02d}",
                           "last_run": str(NOW - dt.timedelta(days=R.randint(200, 600) if stale else R.randint(0, 30))), "runs_90d": 0 if stale else R.randint(1, 400)})
for sec in out.values():
    for x in sec: x["manual_translation_required"] = True
out["_generated"] = {"by": "gen_cognos_inventory.py", "note": "synthetic Cognos inventory (FM models, data modules, PowerCubes, reports)"}
os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True); json.dump(out, open(a.out, "w"), indent=1)
db = {d["name"]: d["database"] for d in DS}
with open(os.path.splitext(a.out)[0] + ".csv", "w", newline="") as f:
    w = csv.writer(f); w.writerow(["object_type", "name", "package_or_model", "database", "source_schema", "source_object", "manual_translation_required"])
    for m in out["fm_models"]:
        for q in m["query_subjects"]: w.writerow(["fm_model", m["name"], m["package"], db.get(m["datasource"], ""), q["source_schema"], q["source_object"], "true"])
    for d in out["data_modules"]:
        for t in d["tables"]: w.writerow(["data_module", d["name"], d["name"], db.get(d["datasource"], ""), t["source_schema"], t["source_object"], "true"])
    for p in out["powercubes"]: w.writerow(["powercube", p["name"], p["model"], db.get(p["datasource"], ""), p["source_schema"], p["source_object"], "true"])
    for r in out["reports"]: w.writerow(["report", r["name"], r["package"], "", "", "", "true"])
print(f"[COGNOS] fm_models={len(out['fm_models'])} data_modules={len(out['data_modules'])} powercubes={len(out['powercubes'])} reports={len(out['reports'])} -> {a.out}")
