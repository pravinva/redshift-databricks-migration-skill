"""Pick a representative, dependency-closed conversion sample from one server (Gate 1 conversion proof).

usage: sample_manifest.py --cluster insurance [--tables 20 --views 10 --procs 5 --udfs 2] [--wave 2] [--name s2]
Run from $MIG_DIR after build_dep_graph.py. Picks objects in --wave (domain waves) on --cluster:
  procedures first (one per app, apps ranked by value score), then views from the same apps (then other apps),
  UDFs (SQL), then every table those objects read, topped up with the highest-value tables of the same apps
  (Guidewire cc_* names first) until --tables. CTAS objects are added only when a picked object reads them.
Writes waves/<name>/<cluster>.json and .cum.json (wave-manifest shape: run_cluster.sh --wave <name> works),
waves/<name>/all.cum.json (dbt scaffold) and waves/<name>/summary.json (counts + the reason each object was chosen)."""
import os, json, argparse, collections
import multicluster as MC
ap = argparse.ArgumentParser(); ap.add_argument("--cluster", required=True); ap.add_argument("--wave", type=int, default=2)
ap.add_argument("--tables", type=int, default=20); ap.add_argument("--views", type=int, default=10); ap.add_argument("--procs", type=int, default=5)
ap.add_argument("--udfs", type=int, default=2); ap.add_argument("--name", default="s2"); a = ap.parse_args()
man = json.load(open("estate/manifest.json")); plan = json.load(open("wave_plan.json")); O = plan["objects"]
C = a.cluster
def oid(s, o): return MC.db_id(C, s, o)
def val(i): return (O.get(i) or {}).get("value", 0)
apps = {app: A for app, A in man["apps"].items() if A["source_cluster"] == C}
known = {(A["schema"].lower(), t["table"].lower()) for A in apps.values() for t in A["tables"]} | \
        {(A["schema"].lower(), (e.get("output") or e["object"]).lower()) for A in apps.values() for e in A["etl"]}
def text(A, e):
    f = f"{A['etl_dir']}/{e['file']}" if e.get("file") else None
    return open(f).read() if f and os.path.exists(f) else ""
code = []
for app, A in apps.items():
    s = A["schema"].lower()
    for e in A["etl"]:
        i = oid(s, e["object"])
        if (O.get(i) or {}).get("wave") != a.wave: continue
        code.append({"app": app, "schema": s, "e": e, "id": i, "value": val(i), **{k: v for k, v in MC.sql_refs(text(A, e), s, known).items() if k in ("reads", "writes")}})
app_rank = sorted({c["app"] for c in code}, key=lambda x: -sum(c["value"] for c in code if c["app"] == x))
pick, why = [], {}
procs = sorted([c for c in code if c["e"]["kind"] == "PROC"], key=lambda c: (app_rank.index(c["app"]), -c["value"]))
seen_apps = []
for c in procs:
    if len([p for p in pick if p["e"]["kind"] == "PROC"]) >= a.procs: break
    if c["app"] in seen_apps: continue
    pick.append(c); seen_apps.append(c["app"]); why[c["id"]] = "procedure (highest-value app with PL/pgSQL)"
views = sorted([c for c in code if c["e"]["kind"] in ("VIEW", "MV")], key=lambda c: (c["app"] not in seen_apps, -c["value"], c["id"]))
for c in views[:a.views]: pick.append(c); why[c["id"]] = "view in a sampled app" if c["app"] in seen_apps else "high-value view"
udfs = sorted([c for c in code if c["e"]["kind"] == "UDF"], key=lambda c: (c["app"] not in seen_apps, c["id"]))
for c in udfs[:a.udfs]: pick.append(c); why[c["id"]] = "SQL UDF"
need = set()
for c in pick: need |= {x for x in c["reads"]}
ctas = {(c["schema"], (c["e"].get("output") or c["e"]["object"]).lower()): c for c in code if c["e"]["kind"] == "CTAS"}
for x in sorted(need):
    if x in ctas and ctas[x]["id"] not in why:
        pick.append(ctas[x]); why[ctas[x]["id"]] = "CTAS read by a sampled object"; need |= ctas[x]["reads"]
procout = {x for c in pick if c["e"]["kind"] == "PROC" for x in (c.get("writes") or set()) | ({(c["schema"], c["e"]["output"].lower())} if c["e"].get("output") else set())}
need -= procout                      # procedure output tables are rebuilt by the procedure: they come with it, not in the table count
tables = {}
for app, A in apps.items():
    s = A["schema"].lower()
    for t in A["tables"]:
        if (s, t["table"].lower()) in need: tables[(s, t["table"].lower())] = (app, t, "read by a sampled object")
top = sorted(((app, A["schema"].lower(), t) for app, A in apps.items() if app in seen_apps for t in A["tables"]),
             key=lambda x: (not x[2]["table"].lower().startswith("cc_"), -val(oid(x[1], x[2]["table"])), x[1], x[2]["table"]))
for app, s, t in top:
    if len(tables) >= a.tables: break
    if (s, t["table"].lower()) in procout: continue
    tables.setdefault((s, t["table"].lower()), (app, t, "Guidewire ClaimCenter table" if t["table"].startswith("cc_") else "high-value table in a sampled app"))
out = {"mode": "live", "cluster": C, "database": man["clusters"][C]["database"], "apps": {}}
for (s, tn), (app, t, w) in sorted(tables.items()):
    B = out["apps"].setdefault(app, dict({k: v for k, v in apps[app].items() if k not in ("tables", "etl")}, tables=[], etl=[]))
    B["tables"].append(dict(t, wave=a.wave)); why[oid(s, tn)] = w
for app, A in apps.items():           # procedure output tables travel with their procedure (loaded + reconciled, not counted)
    for t in A["tables"]:
        if (A["schema"].lower(), t["table"].lower()) in procout:
            B = out["apps"].setdefault(app, dict({k: v for k, v in A.items() if k not in ("tables", "etl")}, tables=[], etl=[]))
            B["tables"].append(dict(t, wave=a.wave, proc_output=True)); why[oid(A["schema"].lower(), t["table"].lower())] = "procedure output table"
for c in pick:
    B = out["apps"].setdefault(c["app"], dict({k: v for k, v in apps[c["app"]].items() if k not in ("tables", "etl")}, tables=[], etl=[]))
    B["etl"].append(dict(c["e"], wave=a.wave))
d = f"waves/{a.name}"; os.makedirs(d, exist_ok=True)
json.dump(out, open(f"{d}/{C}.json", "w"), indent=1); json.dump(out, open(f"{d}/{C}.cum.json", "w"), indent=1)
allc = dict(out, mode="multi", clusters={C: man["clusters"][C]}); json.dump(allc, open(f"{d}/all.cum.json", "w"), indent=1)
kinds = collections.Counter(e["kind"] for B in out["apps"].values() for e in B["etl"])
summ = {"cluster": C, "wave": a.wave, "apps": sorted(out["apps"]), "tables": len(tables), "proc_output_tables": len(procout), "code": dict(kinds),
        "rows": sum(t.get("rows") or 0 for B in out["apps"].values() for t in B["tables"]), "why": why}
json.dump(summ, open(f"{d}/summary.json", "w"), indent=1)
print(f"[SAMPLE] {C} wave {a.wave}: apps={len(out['apps'])} tables={len(tables)} (+{len(procout)} procedure outputs) code={dict(kinds)} rows={summ['rows']:,} -> {d}/")
