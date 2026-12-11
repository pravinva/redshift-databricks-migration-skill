"""Post-refit Tableau repoint: rewrite the Databricks .tds files for objects whose name or schema changes when the
refit dbt project (customer conventions) is promoted. Objects that keep their name and schema (base tables, marts
with alias = Redshift name) are left alone.

usage: tableau_refit.py --map refit/name_map.json --tds tableau/tds --out tableau/tds_refit --plan tableau/repoint_plan.json
Writes <out>/*.databricks.tds (only files that change) and tableau/refit_repoint.json (what changes, per datasource).
"""
import argparse, collections, glob, json, os, re
TP = os.environ.get("TGT_PREFIX", "mig_")   # target schema prefix (config.env)
ap = argparse.ArgumentParser(); ap.add_argument("--map", required=True); ap.add_argument("--tds", required=True)
ap.add_argument("--out", required=True); ap.add_argument("--plan", required=True); a = ap.parse_args()
nm = json.load(open(a.map)); plan = json.load(open(a.plan))
move = {}                                                  # (schema, object) -> (new schema, new name)
for old, v in nm["models"].items():
    d, entity = old.split("__", 1)
    if (v["schema"], v["alias"]) != (f"{TP}{d}", entity): move[(f"{TP}{d}", entity)] = (v["schema"], v["alias"])
os.makedirs(a.out, exist_ok=True)
changes, files = [], 0
for f in sorted(glob.glob(f"{a.tds}/*.databricks.tds")):
    t = open(f).read(); n0 = t; hit = []
    for (s, o), (ns, nn) in move.items():
        for pat, rep in [(rf"\[{s}\]\.\[{o}\]", f"[{ns}].[{nn}]"), (rf"\b{s}\.{o}\b", f"{ns}.{nn}")]:
            t, k = re.subn(pat, rep, t)
            if k: hit.append({"from": f"{s}.{o}", "to": f"{ns}.{nn}", "occurrences": k})
    if t != n0:
        open(os.path.join(a.out, os.path.basename(f)), "w").write(t); files += 1
        changes.append({"file": os.path.basename(f), "changes": hit})
per_ds = []
for w in plan["workbooks"]:
    for d in w["datasources"]:
        mv = []
        for x in d["tables"]:
            p = (x.get("target") or "").split(".")
            if len(p) == 3 and (p[1], p[2]) in move: mv.append({"from": ".".join(p[1:]), "to": ".".join(move[(p[1], p[2])])})
        if mv: per_ds.append({"workbook": w["workbook"], "datasource": d["name"], "moves": mv})
json.dump({"moved_objects": len(move), "tds_files_changed": files, "datasources": per_ds, "files": changes},
          open(os.path.join(os.path.dirname(a.plan), "refit_repoint.json"), "w"), indent=1)
print(f"[TABLEAU REFIT] {len(move)} objects move; {len(per_ds)} datasources in {len({x['workbook'] for x in per_ds})} workbooks affected; {files} .tds files rewritten -> {a.out}")
