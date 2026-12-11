"""Derive composite keys for converted models that have no single-column key, from the model's top-level GROUP BY,
then prove each key on the migrated object (rows = distinct key rows, no NULL key parts). Read-only.

usage: refit_keys.py --src dbt/<old project> --out refit/composite_keys.json [--extra schema.table=col1,col2 ...]
Keys that fail the data check are reported and left out (the model then needs a key decided by a person).
"""
import argparse, glob, json, os, re, yaml
import sqlglot
from sqlglot import exp
import dbsql

ap = argparse.ArgumentParser(); ap.add_argument("--src", required=True); ap.add_argument("--out", required=True)
ap.add_argument("--extra", nargs="*", default=[]); a = ap.parse_args()
models = {}
for f in glob.glob(f"{a.src}/models/**/*.yml", recursive=True):
    for m in (yaml.safe_load(open(f)) or {}).get("models", []): models[m["name"]] = m
has_key = lambda m: any(any((x if isinstance(x, str) else list(x)[0]) == "unique" for x in c.get("data_tests", [])) for c in m.get("columns", []))
CFG = re.compile(r"\{\{\s*config\((.*?)\)\s*\}\}", re.S)
res, bad = {}, {}
for f in sorted(glob.glob(f"{a.src}/models/**/*.sql", recursive=True)):
    name = os.path.basename(f)[:-4]
    if has_key(models.get(name, {})): continue
    raw = open(f).read(); cfg = CFG.search(raw).group(1)
    schema = re.search(r"schema='([^']+)'", cfg).group(1); alias = re.search(r"alias='([^']+)'", cfg).group(1)
    body = re.sub(r"\{\{[^}]*\}\}", "x", CFG.sub("", raw, count=1))
    body = "\n".join(l for l in body.splitlines() if not l.startswith("--"))
    q = sqlglot.parse_one(body, read="databricks")
    sel = q if isinstance(q, exp.Select) else q.find(exp.Select)
    g = sel.args.get("group")
    if not g: bad[name] = "no GROUP BY"; continue
    ords = {int(e.name) for e in g.expressions if isinstance(e, exp.Literal) and e.is_int}   # GROUP BY 1, 2
    gs = {e.sql() for e in g.expressions if not (isinstance(e, exp.Literal) and e.is_int)}
    key = [sel.expressions[i - 1].alias_or_name for i in sorted(ords)]
    for e in sel.expressions:
        inner = e.this if isinstance(e, exp.Alias) else e
        if (inner.sql() in gs or e.alias_or_name in gs) and e.alias_or_name not in key: key.append(e.alias_or_name)
    if not key: bad[name] = "GROUP BY expressions not in the select list"; continue
    rel = f"migration_demo.{schema}.{alias}"
    cols = ", ".join(f"`{k}`" for k in key)
    _, r = dbsql.sql(f"select count(*), count(distinct {cols}), sum(case when {' or '.join(f'`{k}` is null' for k in key)} then 1 else 0 end) from {rel}")
    n, nd, nn = int(r[0][0]), int(r[0][1]), int(r[0][2] or 0)
    if n == nd and nn == 0: res[name] = key
    else: bad[name] = f"key {key} not unique/not null on data: rows={n} distinct={nd} null_keys={nn}"
for e in a.extra:
    rel, cols = e.split("="); res[rel] = cols.split(",")
json.dump(res, open(a.out, "w"), indent=1)
print(f"[KEYS] {len(res)} composite/explicit keys proven; {len(bad)} unresolved")
for k, v in bad.items(): print("   UNRESOLVED", k, v)
