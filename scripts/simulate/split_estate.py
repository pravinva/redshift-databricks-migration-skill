"""Split a generated estate (gen_estate.py output) across several simulated Redshift servers.

usage: python split_estate.py <gen_estate_dir> <clusters.json> [--fake-discovery]
clusters.json: {"<cluster>": {"database": "<db>", "apps": ["app", ...]}, ...}   (every app in exactly one cluster)

Writes under $MIG_DIR (cwd):
  clusters/<c>/sim_manifest.json        simulate-mode manifest for this cluster's apps (phase2_load_estate.py, phase_etl.py src)
  clusters/<c>/seed/estate/etl          symlink to the generated ETL (phase_etl.py src runs from clusters/<c>/seed)
  clusters/<c>/seed/scripts/<schema>/   the CTAS scripts as a scheduler SQL repository (discover.py --sql-dir; Control-M SQLScript jobs)
  clusters/<c>/cluster.json             name, database, apps
--fake-discovery (offline tests only): also writes clusters/<c>/estate/manifest.json + estate/etl/<schema> links as if
  discover.py had run, so the merge / metadata / graph / wave steps can be tested without AWS."""
import os, re, sys, json, shutil
CTAS = re.compile(r"\s*CREATE\s+TABLE\s+[\w.\"]+[^;]*?\bAS\s*\(?\s*(SELECT|WITH)\b", re.I | re.S)
GEN, CL = os.path.abspath(sys.argv[1]), json.load(open(sys.argv[2]))
FAKE = "--fake-discovery" in sys.argv
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
man = json.load(open(f"{GEN}/manifest.json"))
seen = {}
for c, spec in CL.items():
    for a in spec["apps"]:
        if a not in man["apps"]: sys.exit(f"{c}: app {a} not in the generated estate")
        if a in seen: sys.exit(f"app {a} assigned to {seen[a]} and {c}")
        seen[a] = c
missing = sorted(set(man["apps"]) - set(seen))
if missing: sys.exit(f"apps not assigned to any cluster: {missing}")
for c, spec in CL.items():
    d = f"clusters/{c}"; os.makedirs(f"{d}/seed/estate", exist_ok=True)
    sub = {k: v for k, v in man.items() if k != "apps"}; sub["apps"] = {a: man["apps"][a] for a in spec["apps"]}
    sub["database"] = spec["database"]
    json.dump(sub, open(f"{d}/sim_manifest.json", "w"), indent=1)
    link = f"{d}/seed/estate/etl"
    if os.path.islink(link): os.remove(link)
    if not os.path.exists(link): os.symlink(f"{GEN}/etl", link)
    for a in spec["apps"]:
        s = man["apps"][a]["schema"]; out = f"{d}/seed/scripts/{s}"; os.makedirs(out, exist_ok=True)
        for f in sorted(os.listdir(f"{GEN}/etl/{s}")):
            if CTAS.match(open(f"{GEN}/etl/{s}/{f}").read()):              # CREATE TABLE ... AS SELECT scripts
                shutil.copy(f"{GEN}/etl/{s}/{f}", f"{out}/{f}")
    json.dump({"name": c, "database": spec["database"], "apps": spec["apps"]}, open(f"{d}/cluster.json", "w"), indent=1)
    if FAKE:
        import manifest as M
        os.makedirs(f"{d}/estate/etl", exist_ok=True)
        for a in spec["apps"]:
            s = man["apps"][a]["schema"]; l = f"{d}/estate/etl/{s}"
            if not os.path.exists(l): os.symlink(f"{GEN}/etl/{s}", l)
        cwd = os.getcwd(); os.chdir(d)
        fm = M.load(os.path.abspath("sim_manifest.json")); fm["mode"] = "simulate"
        os.chdir(cwd)
        json.dump(fm, open(f"{d}/estate/manifest.json", "w"), indent=1)
        json.dump({"schemas": [A["schema"] for A in fm["apps"].values()], "tables": sum(len(A["tables"]) for A in fm["apps"].values()),
                   "rows": sum(m["rows"] for A in fm["apps"].values() for m in A["tables"]), "unsupported_types": [], "manual_udfs": [],
                   "keyless_tables": [], "fake": True, "host": f"{c}.redshift.example"},   # host tells servers apart when databases share a name
                  open(f"{d}/estate/discovery.json", "w"), indent=1)
    nt = sum(len(man["apps"][a]["tables"]) for a in spec["apps"]); ne = sum(len(man["apps"][a]["etl"]) for a in spec["apps"])
    print(f"[SPLIT] {c:10s} db={spec['database']:13s} apps={len(spec['apps']):3d} tables={nt:4d} etl={ne:3d}")
