"""Synthetic Tableau metadata for a simulated estate, shaped like a Tableau Metadata API (GraphQL) response.

usage: gen_tableau_metadata.py [out=metadata/tableau.json] [--workbooks 48] [--published 16]
Shape (field names as in the Metadata API):
  data.workbooks[]: name, luid, projectName, owner.username, updatedAt, viewCount, lastViewedAt, views[],
                    embeddedDatasources[]: name, hasExtracts, upstreamDatabases[], upstreamTables[] {name, schema, fullName,
                    database {name, connectionType, hostName}}, upstreamDatasources[] (published), customSQLTables[] {query}
  data.publishedDatasources[]: name, luid, projectName, upstreamTables[], downstreamWorkbooks[]
Datasources point at views, CTAS outputs and dimension-like tables on all servers. About 1 in 5 workbooks blends data
from two servers. Custom SQL joins base tables on the core columns so run_workload.py can replay it. Run from $MIG_DIR."""
import os, sys, json, argparse, datetime as dt
from meta_common import estate, by_cluster, rng, title, TOPICS, H
ap = argparse.ArgumentParser(); ap.add_argument("out", nargs="?", default="metadata/tableau.json")
ap.add_argument("--workbooks", type=int, default=48); ap.add_argument("--published", type=int, default=16)
ap.add_argument("--weights", help="workbooks per server, e.g. sandbox=30,retail=8,finance=6,insurance=6 (overrides --workbooks; default: round robin)")
a = ap.parse_args()
man, objs = estate(); R = rng("tableau"); NOW = dt.datetime(2026, 12, 1)
BI = by_cluster(objs, lambda o: o["kind"] in ("VIEW", "CTAS", "MV") or (o["kind"] == "TABLE" and not o["consumed"]))
BASE = by_cluster(objs, lambda o: o["kind"] == "TABLE")
DB = {c: v["database"] for c, v in man["clusters"].items()}
HOST = {c: (v.get("host") or f"{v['database']}.redshift.example") for c, v in man["clusters"].items()}
PROJ = {"insurance": "Insurance Analytics", "finance": "Finance Analytics", "retail": "Personal Lines", "sandbox": "Self-Service",
        "hub": "Hub", "intl": "International"}            # Tableau project per server; others use the server name
def tref(o): return {"id": f"t{H(o['cluster'], o['schema'], o['name'])}", "name": o["name"], "schema": o["schema"],
                     "fullName": f"[{o['schema']}].[{o['name']}]",
                     "database": {"name": DB[o["cluster"]], "connectionType": "redshift", "hostName": HOST[o["cluster"]]}}
def ts(days): return (NOW - dt.timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ")
def pick_app(c):
    apps = sorted({o["app"] for o in BI[c]}); return R.choice(apps)
def datasource(c, name, custom_ok=True, app=None):
    app = app or pick_app(c); pool = [o for o in BI[c] if o["app"] == app]; base = [o for o in BASE[c] if o["app"] == app]
    ds = {"id": f"ds{H(name)}", "name": name, "hasExtracts": R.random() < 0.35, "upstreamDatabases": [{"name": DB[c], "connectionType": "redshift"}],
          "upstreamTables": [], "customSQLTables": []}
    if custom_ok and len(base) >= 2 and R.random() < 0.25:
        x, y = R.sample(base, 2)
        q = (f"SELECT a.category, DATE_TRUNC('month', a.event_ts) AS month, COUNT(*) AS n, SUM(a.amount) AS amount, COUNT(b.id) AS linked\n"
             f"FROM {x['schema']}.{x['name']} a LEFT JOIN {y['schema']}.{y['name']} b ON b.parent_id = a.id\nGROUP BY 1, 2")
        ds["customSQLTables"].append({"id": f"cs{H(name, 'sql')}", "name": "Custom SQL Query", "query": q, "database": {"name": DB[c], "connectionType": "redshift"},
                                      "tables": [tref(x), tref(y)]})
        ds["upstreamTables"] += [tref(x), tref(y)]
    else:
        for o in R.sample(pool, min(len(pool), R.randint(1, 4))): ds["upstreamTables"].append(tref(o))
    return ds, app
clusters = list(man["clusters"])
pubs = []
for i in range(a.published):
    c = clusters[i % len(clusters)]; app = pick_app(c); ds, _ = datasource(c, f"{title(app)} Certified {i + 1:02d}", custom_ok=False, app=app)
    ds.update({"luid": f"pds-{H('p', i):08x}", "projectName": PROJ.get(c, c.title()) + " / Certified", "downstreamWorkbooks": []}); pubs.append((c, ds))
wbs = []
WB_CL = [c for c in clusters for _ in range(0)]
if a.weights:
    for kv in a.weights.split(","):
        k, v = kv.split("="); WB_CL += [k] * int(v)
    WB_CL = [x for x in WB_CL if x in clusters]
for i in range(len(WB_CL) if WB_CL else a.workbooks):
    c = WB_CL[i] if WB_CL else clusters[i % len(clusters)]; app = pick_app(c); name = f"{title(app)} {TOPICS[H(app, i) % len(TOPICS)]}"
    if any(w["name"] == name for w in wbs): name += f" {i + 1}"
    stale = R.random() < 0.15
    wb = {"luid": f"wb-{H('w', i):08x}", "name": name, "projectName": PROJ.get(c, c.title()), "owner": {"username": f"analyst{H(app) % 40:02d}"},
          "updatedAt": ts(R.randint(5, 400)), "viewCount": 0 if stale else R.randint(5, 2500), "lastViewedAt": ts(R.randint(200, 700) if stale else R.randint(0, 20)),
          "views": [{"name": f"{t}", "path": f"{name.replace(' ', '')}/{t.replace(' ', '')}"} for t in R.sample(["Summary", "Trend", "Detail", "By State", "By Brand", "Exceptions"], R.randint(1, 4))],
          "embeddedDatasources": []}
    n_ds = R.randint(1, 3)
    for j in range(n_ds):
        cc = c if (j == 0 or R.random() > 0.35) else R.choice([x for x in clusters if x != c])   # data blending across servers
        ds, _ = datasource(cc, f"{name} ({j + 1})", app=app if cc == c and j == 0 else None)
        if R.random() < 0.3:                                                                  # also uses a published datasource
            pc, pds = R.choice(pubs); ds["upstreamDatasources"] = [{"id": pds["id"], "name": pds["name"]}]; pds["downstreamWorkbooks"].append({"name": name})
        wb["embeddedDatasources"].append(ds)
    wbs.append(wb)
# a few references to objects that no longer exist on any server (realistic drift; ingest reports them as unresolved)
for i, wb in enumerate(wbs[:3]):
    c = clusters[i % len(clusters)]
    wb["embeddedDatasources"][0]["upstreamTables"].append({"id": f"tx{i}", "name": f"legacy_extract_{i + 1}", "schema": "a_archive", "fullName": f"[a_archive].[legacy_extract_{i + 1}]",
                                                           "database": {"name": DB[c], "connectionType": "redshift", "hostName": HOST[c]}})
out = {"data": {"workbooks": wbs, "publishedDatasources": [p for _, p in pubs]},
       "_generated": {"by": "gen_tableau_metadata.py", "seed": os.environ.get("META_SEED", "2026"), "note": "synthetic; Tableau Metadata API field names"}}
os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True); json.dump(out, open(a.out, "w"), indent=1)
refs = {(t["database"]["name"], t["schema"], t["name"]) for w in wbs for d in w["embeddedDatasources"] for t in d["upstreamTables"]} | \
       {(t["database"]["name"], t["schema"], t["name"]) for _, p in pubs for t in p["upstreamTables"]}
cross = sum(1 for w in wbs if len({t["database"]["name"] for d in w["embeddedDatasources"] for t in d["upstreamTables"]}) > 1)
print(f"[TABLEAU] workbooks={len(wbs)} published_datasources={len(pubs)} embedded_datasources={sum(len(w['embeddedDatasources']) for w in wbs)} "
      f"custom_sql={sum(len(d['customSQLTables']) for w in wbs for d in w['embeddedDatasources'])} distinct_objects={len(refs)} cross_server_workbooks={cross} -> {a.out}")
