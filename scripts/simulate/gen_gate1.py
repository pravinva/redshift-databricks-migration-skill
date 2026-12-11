"""Generate a multi-server test estate from a topology file: servers, applications (schemas), domains and waves,
datashares and cross-server feeds, with synthetic tables, data and code.

usage: python -I gen_gate1.py <outdir> [--topology example_topology.json] [--profiles analyzer_estate.json] [--rowscale 0.5]
Writes into <outdir>:
  estate.json        gen_estate.py input (one app per schema, table list, function profile, has_procedures)
  ddl/ data/ etl/ manifest.json   gen_estate.py output, plus SQL UDF files (NN_udf_*.sql) for the apps that have UDFs
  clusters.json      split_estate.py input: {server: {database, apps}}
  domains.json       {app: {server, domain, wave, label}} and {domain_waves}; build_dep_graph.py --domain-waves reads it
  datashares.json    Redshift datashares (producer -> consumers) and the table-level feeds behind them (cross-server edges)
Profiles: when --profiles points at a Lakebridge Analyzer-derived estate.json (simulate/build_estate.py), each app borrows
the function mix of the analyzer app with the closest name, so the converted SQL exercises the same Redshift functions as
the real estate. Without it a domain default is used. Deterministic."""
import argparse, json, os, re, subprocess, sys, hashlib, difflib
HERE = os.path.dirname(os.path.abspath(__file__))
ap = argparse.ArgumentParser(); ap.add_argument("out"); ap.add_argument("--topology", default=os.path.join(HERE, "example_topology.json"))
ap.add_argument("--profiles"); ap.add_argument("--rowscale", type=float, default=0.5); a = ap.parse_args()
T = json.load(open(a.topology)); os.makedirs(a.out, exist_ok=True)
def H(*x): return int(hashlib.md5("|".join(map(str, x)).encode()).hexdigest()[:8], 16)
PROF = json.load(open(a.profiles)) if a.profiles and os.path.exists(a.profiles) else {}
DEFAULT = {  # function name -> weight, mixed per domain when no analyzer profile is given
    "date": {"DATEADD": 400, "DATEDIFF": 300, "DATE_TRUNC": 200, "TO_CHAR": 150, "CONVERT_TIMEZONE": 120, "LAST_DAY": 60},
    "win": {"ROW_NUMBER": 300, "LAG": 200, "LEAD": 150, "DENSE_RANK": 80, "FIRST_VALUE": 40},
    "str": {"REGEXP_REPLACE": 120, "REGEXP_SUBSTR": 90, "INITCAP": 40, "MD5": 40, "LEN": 60},
    "clean": {"NVL": 500, "COALESCE": 400, "DECODE": 120, "TRIM": 200, "CAST": 600}}
G = T.get("generator", {})                         # optional knobs in the topology file
DOMAIN_MIX = {k: tuple(v) for k, v in G.get("domain_mix", {}).items()}
MIXES = [("clean", "date"), ("win", "str"), ("date", "win"), ("str", "clean")]
ROLE = {k: v.get("role", "domain") for k, v in T["servers"].items()}   # hub | domain | user_area
def profile(schema, domain):
    if PROF:
        names = list(PROF); m = difflib.get_close_matches(re.sub(r"^[a-z]{2,4}_|_0\d$", "", schema), names, n=1, cutoff=0.3)
        src = PROF[m[0] if m else names[H(schema) % len(names)]]
        return dict(src["functions"]), m[0] if m else None
    f = {}
    for k in DOMAIN_MIX.get(domain) or MIXES[H(domain) % len(MIXES)]: f.update(DEFAULT[k])
    return f, None
UDF_APPS = {k: [tuple(x) for x in v] for k, v in G.get("udf_apps", {}).items()}   # app schema -> SQL UDFs ($1.. arguments)
PROC_APPS = set(G.get("procedure_apps", []))       # apps that get a PL/pgSQL procedure
BIG = tuple(G.get("big_schema_prefixes", []))      # schemas with more downstream references
est, clusters, domains = {}, {}, {}
for srv, dom, schema, label, _pfx, tables in T["apps"]:
    funcs, borrowed = profile(schema, dom)
    big = 3 if ROLE[srv] == "hub" else (2 if BIG and schema.startswith(BIG) else 1)
    tabs = [{"name": t.lower(), "layer": schema, "orig": f"{T['servers'][srv]['label']}:{schema}.{t.lower()}",
             "refs": (40 + H(schema, t) % 260) * big // (2 if ROLE[srv] == "user_area" else 1), "written": H("w", schema, t) % 3 == 0} for t in tables]
    est[schema] = {"schema": schema, "files": len(tables) * 7, "complexity": {}, "categories": {}, "functions": funcs,
                   "has_procedures": schema in PROC_APPS, "tables": tabs}
    clusters.setdefault(srv, {"database": T["servers"][srv]["database"], "label": T["servers"][srv]["label"], "apps": []})["apps"].append(schema)
    domains[schema] = {"server": srv, "server_label": T["servers"][srv]["label"], "domain": dom, "wave": T["domain_waves"][dom], "label": label,
                       "profile_from": borrowed}
json.dump(est, open(f"{a.out}/estate.json", "w"), indent=1)
env = dict(os.environ, ROWSCALE=str(a.rowscale))
subprocess.run([sys.executable, "-I", os.path.join(HERE, "gen_estate.py"), f"{a.out}/estate.json", a.out], check=True, env=env)
man = json.load(open(f"{a.out}/manifest.json")); nudf = 0
for schema, fns in UDF_APPS.items():
    d = f"{a.out}/etl/{schema}"
    os.makedirs(d, exist_ok=True); k = len(os.listdir(d))
    for name, args, ret, body in fns:
        k += 1; open(f"{d}/{k:02d}_udf_{name}.sql", "w").write(
            f"CREATE OR REPLACE FUNCTION {schema}.{name}({', '.join(x.split()[1] if len(x.split()) > 1 else x for x in args.split(', '))})\n"
            f"RETURNS {ret} STABLE AS $$\n  {body}\n$$ LANGUAGE sql\n")
        man["apps"][schema]["etl"].append({"template": "udf", "kind": "UDF", "object": name, "base": None, "join": None, "output": None}); nudf += 1
json.dump(man, open(f"{a.out}/manifest.json", "w"), indent=1)
json.dump({k: {"database": v["database"], "apps": v["apps"]} for k, v in clusters.items()}, open(f"{a.out}/clusters.json", "w"), indent=1)
json.dump({"servers": T["servers"], "domain_waves": T["domain_waves"], "apps": domains}, open(f"{a.out}/domains.json", "w"), indent=1)
json.dump({"datashares": T["datashares"], "feeds": [dict(zip(("consumer_server", "consumer_schema", "consumer_table", "producer_server", "producer_schema", "producer_table"), f))
                                                     for f in T["feeds"]]}, open(f"{a.out}/datashares.json", "w"), indent=1)
print(f"[GATE1] servers={len(clusters)} apps={len(est)} (excl. user areas {sum(1 for v in domains.values() if ROLE[v['server']] != 'user_area')}) "
      f"tables={sum(len(v['tables']) for v in est.values())} udfs={nudf} datashares={len(T['datashares'])} feeds={len(T['feeds'])} -> {a.out}")
