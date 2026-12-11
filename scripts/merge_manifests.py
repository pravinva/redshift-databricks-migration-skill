"""Merge per-cluster discovery manifests into one estate manifest with source_cluster on every app and object.

usage: merge_manifests.py [cluster ...]       (default: every $MIG_DIR/clusters/<c> with estate/manifest.json)
Reads   clusters/<c>/estate/manifest.json, estate/discovery.json, usage.json (usage.py, optional)
Writes  estate/manifest.json            merged manifest (apps keyed by app name; app names and target schemas unique)
        estate/discovery.json          per-cluster and total discovery summary
        clusters/<c>/schema_map.json   source schema -> target schema, only when two clusters share a schema name
                                       (cluster_env.sh exports it as SCHEMA_MAP_FILE for that cluster)
Run from $MIG_DIR. Every later phase reads the merged manifest; per-cluster phases read waves/<N>/<c>.json."""
import os, sys, json, collections
import multicluster as MC

cls = sys.argv[1:] or [c for c in MC.clusters() if os.path.exists(f"clusters/{c}/estate/manifest.json")]
if not cls: sys.exit("no clusters/<c>/estate/manifest.json found: run discover.py per cluster first")
apps, per, schema_owner, schema_map = collections.OrderedDict(), {}, {}, {}
for c in cls:
    d = f"clusters/{c}"; m = json.load(open(f"{d}/estate/manifest.json"))
    disc = MC.load_json(f"{d}/estate/discovery.json", {}); usage = MC.load_json(f"{d}/usage.json", {}).get("objects", {})
    meta = MC.load_json(f"{d}/cluster.json", {}); st = MC.read_env(f"{d}/state.env")
    db = m.get("database") or meta.get("database") or st.get("RS_DB")
    kinds = collections.Counter(e["kind"] for A in m["apps"].values() for e in A["etl"])
    for app, A in m["apps"].items():
        s = A["schema"]
        if s in schema_owner:      # same schema name on two servers: keep both, give this one a cluster-qualified target
            schema_map.setdefault(c, {})[s] = f"{os.environ.get('TGT_PREFIX', 'mig_')}{c}_{s}"
            print(f"WARN schema {s} exists on {schema_owner[s]} and {c}: target for {c} = {schema_map[c][s]}")
        schema_owner.setdefault(s, c)
        name = app if app not in apps else f"{c}__{app}"
        A = dict(A); A["source_cluster"] = c; A["database"] = db; A["etl_dir"] = f"{d}/estate/etl/{s}"
        for t in A["tables"]:
            t["source_cluster"] = c
            u = usage.get(f"{s}.{t['table']}".lower())
            if u is not None: t["usage"] = u
        for e in A["etl"]:
            e["source_cluster"] = c
            u = usage.get(f"{s}.{(e.get('output') or e['object'])}".lower())
            if u is not None: e["usage"] = u
        apps[name] = A
    per[c] = {"database": db, "host": st.get("REDSHIFT_HOST") or disc.get("host"), "schemas": len(m["apps"]),
              "tables": sum(len(A["tables"]) for A in m["apps"].values()),
              "rows": sum((t.get("rows") or 0) for A in m["apps"].values() for t in A["tables"]),
              "size_mb": disc.get("size_mb"), "code_objects": dict(kinds),
              "unsupported_types": len(disc.get("unsupported_types", [])), "manual_udfs": len(disc.get("manual_udfs", [])),
              "keyless_tables": len(disc.get("keyless_tables", [])), "usage_window_days": MC.load_json(f"{d}/usage.json", {}).get("window_days")}
man = {"mode": "multi", "clusters": {c: {"database": per[c]["database"], "host": per[c]["host"], "dir": f"clusters/{c}",
                                       "usage_collected": os.path.exists(f"clusters/{c}/usage.json")} for c in cls}, "apps": apps}
os.makedirs("estate", exist_ok=True)
json.dump(man, open("estate/manifest.json", "w"), indent=1)
tot = {k: sum((p.get(k) or 0) for p in per.values()) for k in ("schemas", "tables", "rows", "size_mb", "unsupported_types", "manual_udfs", "keyless_tables")}
tot["code_objects"] = dict(sum((collections.Counter(p["code_objects"]) for p in per.values()), collections.Counter()))
json.dump({"clusters": per, "total": tot, "schema_conflicts": schema_map}, open("estate/discovery.json", "w"), indent=1)
for c, sm in schema_map.items(): json.dump(sm, open(f"clusters/{c}/schema_map.json", "w"), indent=1); print(f"wrote clusters/{c}/schema_map.json")
for c, p in per.items(): print(f"[MERGE] {c:10s} db={p['database']} schemas={p['schemas']} tables={p['tables']} rows={p['rows']:,} code={p['code_objects']}")
print(f"[MERGE] total clusters={len(cls)} schemas={tot['schemas']} tables={tot['tables']} rows={tot['rows']:,} code={tot['code_objects']}")
