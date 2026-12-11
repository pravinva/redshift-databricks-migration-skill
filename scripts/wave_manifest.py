"""Per-wave, per-cluster manifests from the merged manifest and wave_plan.json, plus wave helpers for the run loop.

usage: wave_manifest.py write                 waves/<N>/<c>.json (objects first migrated in wave N) and waves/<N>/<c>.cum.json
                                              (waves 1..N), waves/<N>/all.cum.json (all clusters, for the dbt scaffold), waves/<N>/summary.json
       wave_manifest.py folders <N>           merge clusters/<c>/lakebridge_folders.json -> waves/<N>/lakebridge_folders.json (one fan-out job)
       wave_manifest.py select <N> [dbt|procs|tables]   print a dbt selector / procedure macro names / schema.table list for wave N
Deprecation candidates excluded by the plan appear in no wave. Every object carries "wave" and "source_cluster".
Run from $MIG_DIR."""
import os, sys, json, copy, collections
import multicluster as MC
op = sys.argv[1]
man = json.load(open("estate/manifest.json")); plan = json.load(open("wave_plan.json")); O = plan["objects"]
def wave_of(c, s, o): return (O.get(MC.db_id(c, s, o)) or {}).get("wave")
def subset(cluster, pred):
    out = {"mode": "live", "cluster": cluster, "database": man["clusters"].get(cluster, {}).get("database"), "apps": {}}
    for app, A in man["apps"].items():
        if cluster and A["source_cluster"] != cluster: continue
        c, s = A["source_cluster"], A["schema"]
        tb = [dict(t, wave=wave_of(c, s, t["table"])) for t in A["tables"] if pred(wave_of(c, s, t["table"]))]
        et = [dict(e, wave=wave_of(c, s, e["object"])) for e in A["etl"] if pred(wave_of(c, s, e["object"]))]
        if tb or et:
            B = {k: v for k, v in A.items() if k not in ("tables", "etl")}; B["tables"], B["etl"] = tb, et; out["apps"][app] = B
    return out
WAVES = (sorted({v["wave"] for v in O.values() if v.get("wave") is not None}) if (plan.get("targets") or {}).get("mode") == "domain" else (1, 2, 3))
if op == "write":
    for n in WAVES:
        os.makedirs(f"waves/{n}", exist_ok=True); summ = {}
        for c in man["clusters"]:
            w = subset(c, lambda x: x == n); cum = subset(c, lambda x: x is not None and x <= n)
            json.dump(w, open(f"waves/{n}/{c}.json", "w"), indent=1); json.dump(cum, open(f"waves/{n}/{c}.cum.json", "w"), indent=1)
            summ[c] = {"tables": sum(len(A["tables"]) for A in w["apps"].values()), "code": dict(collections.Counter(e["kind"] for A in w["apps"].values() for e in A["etl"])),
                       "rows": sum(t.get("rows") or 0 for A in w["apps"].values() for t in A["tables"])}
        allc = subset(None, lambda x: x is not None and x <= n); allc["mode"] = "multi"; allc["clusters"] = man["clusters"]
        json.dump(allc, open(f"waves/{n}/all.cum.json", "w"), indent=1)
        json.dump(summ, open(f"waves/{n}/summary.json", "w"), indent=1)
        print(f"[WAVE {n}] " + " ".join(f"{c}: tables={v['tables']} code={v['code']}" for c, v in summ.items()))
elif op == "folders":
    n = sys.argv[2]; allf = []
    for c in man["clusters"]:
        f = f"clusters/{c}/lakebridge_folders.json"
        if os.path.exists(f): allf += json.load(open(f))
    json.dump(allf, open(f"waves/{n}/lakebridge_folders.json", "w"), indent=1); print(f"[WAVE {n}] lakebridge folders={len(allf)} -> waves/{n}/lakebridge_folders.json")
elif op == "select":
    n = int(sys.argv[2]); what = sys.argv[3] if len(sys.argv) > 3 else "dbt"
    if what == "dbt": print(f"tag:wave_{n}")
    elif what == "procs":
        import re
        print(" ".join("deploy__" + re.sub(r"\W+", "_", f"{app}__{e['object']}").lower() for app, A in man["apps"].items() for e in A["etl"]
                       if e["kind"] == "PROC" and wave_of(A["source_cluster"], A["schema"], e["object"]) == n))
    else:
        print(" ".join(f"{A['schema']}.{t['table']}" for A in man["apps"].values() for t in A["tables"] if wave_of(A["source_cluster"], A["schema"], t["table"]) == n))
