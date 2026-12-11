"""Collect each cluster's converted SQL into $MIG_DIR/sql so one dbt project covers every server.

usage: merge_converted.py [--clusters a,b]   run from $MIG_DIR after convert_v5.py has run in every clusters/<c> (run_cluster.sh <c> --upto N)
Copies clusters/<c>/sql/{ddl,etl,review}/<target schema>/ for the cluster's own schemas, sql/ddl/_util once, and
clusters/<c>/etl_calls/*.sql; merges the convert reports (lists concatenated, counters summed, review queue kept per file).
Fails if two clusters produce the same target file (fix with clusters/<c>/schema_map.json)."""
import os, sys, json, shutil, collections, importlib
import multicluster as MC
man = json.load(open("estate/manifest.json"))
rep = {"etl": [], "needs_review": [], "sqlglot_fail": [], "gate_fail": {}, "fires": {}, "gate": {}, "unverified_functions": {},
       "tables": 0, "files": 0, "by_cluster": {}}
def deep_add(a, b):
    """Sum numbers, merge dicts, concatenate lists (convert_report counters are nested)."""
    if isinstance(b, dict):
        a = dict(a) if isinstance(a, dict) else {}
        for k, v in b.items(): a[k] = deep_add(a.get(k), v)
        return a
    if isinstance(b, list): return (a or []) + b
    if isinstance(b, (int, float)) and not isinstance(b, bool): return (a or 0) + b
    return b if a is None else a
owner, resolved = {}, []
ONLY = sys.argv[sys.argv.index("--clusters") + 1].split(",") if "--clusters" in sys.argv else None   # e.g. a single-server sample
for c in [x for x in man["clusters"] if not ONLY or x in ONLY]:
    d = f"clusters/{c}"; r = MC.load_json(f"{d}/sql/convert_report.json")
    if r is None: sys.exit(f"{c}: no {d}/sql/convert_report.json (run convert_v5.py there first)")
    os.environ["SCHEMA_MAP_FILE"] = f"{d}/schema_map.json" if os.path.exists(f"{d}/schema_map.json") else ""
    import convert_v5 as C; C = importlib.reload(C)
    mine = {C.tgt_schema(A["schema"]) for A in man["apps"].values() if A["source_cluster"] == c}
    for sub in ("ddl", "etl", "review/etl"):
        for ts in mine:
            src = f"{d}/sql/{sub}/{ts}"
            if not os.path.isdir(src): continue
            for f in os.listdir(src):
                dst = f"sql/{sub}/{ts}/{f}"
                if dst in owner and owner[dst] != c: sys.exit(f"{dst} produced by {owner[dst]} and {c}")
                owner[dst] = c; os.makedirs(os.path.dirname(dst), exist_ok=True); shutil.copy(f"{src}/{f}", dst)
    if os.path.isdir(f"{d}/sql/ddl/_util"): shutil.copytree(f"{d}/sql/ddl/_util", "sql/ddl/_util", dirs_exist_ok=True)
    if os.path.isdir(f"{d}/etl_calls"): shutil.copytree(f"{d}/etl_calls", "etl_calls", dirs_exist_ok=True)
    resolved += MC.load_json(f"{d}/sql/review/resolved.json", [])
    src_schemas = {A["schema"] for A in man["apps"].values() if A["source_cluster"] == c}
    rep["etl"] += [dict(x, cluster=c) for x in r.get("etl", []) if x.get("schema") in src_schemas]
    for k in ("needs_review", "sqlglot_fail"): rep[k] += [dict(x, cluster=c) if isinstance(x, dict) else x for x in r.get(k, [])]
    for k in ("fires", "gate", "unverified_functions"):
        rep[k] = deep_add(rep[k], r.get(k) or {})
    rep["gate_fail"].update({f"{c}:{k}": v for k, v in (r.get("gate_fail") or {}).items()})
    rep["tables"] += r.get("tables", 0); rep["files"] += r.get("files", 0)
    rep["by_cluster"][c] = {"etl": sum(1 for x in r.get("etl", []) if x.get("schema") in src_schemas), "needs_review": len(r.get("needs_review", [])), "gate_fail": len(r.get("gate_fail") or {}),
                            "sqlglot_fail": len(r.get("sqlglot_fail", []))}
os.makedirs("sql/review", exist_ok=True); json.dump(sorted(set(resolved)), open("sql/review/resolved.json", "w"), indent=1)
json.dump(rep, open("sql/convert_report.json", "w"), indent=1, default=dict)
print(f"[MERGE SQL] files={len(owner)} etl={len(rep['etl'])} needs_review={len(rep['needs_review'])} gate_fail={len(rep['gate_fail'])} "
      f"sqlglot_fail={len(rep['sqlglot_fail'])} by_cluster={rep['by_cluster']}")
