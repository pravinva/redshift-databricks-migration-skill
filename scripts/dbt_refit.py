"""Refit a migrated dbt project to a customer's dbt conventions, without touching data or reconciliation.

usage: dbt_refit.py --src dbt/<old> --out dbt/<repo> --conventions refit/conventions.yml --columns refit/uc_columns.json
                    [--keys refit/composite_keys.json]

What it does (all driven by the conventions YAML; see references/conventions_example.yml):
  * one stage model per source table (import CTE `source` -> `renamed` with explicit columns), named
    <stage prefix><domain>__<table>, so every source has exactly one consumer and marts never read sources directly
  * every converted view / CTAS classified into a layer by name (layer_rules, first match wins) and renamed
    <prefix><domain>__<entity>; its source() calls become import CTEs over ref(<stage model>); the query becomes `final`
  * Data Vault folder layout (sources/, stage/<domain>/, <domain>/raw_vault|business_vault|bre/, marts/dims|facts/)
  * one underscore-prefixed YAML per model and per source; PK tests on every model (unique + not_null, or
    dbt_utils.unique_combination_of_columns for composite keys from --keys)
  * schemas per layer in dbt_project.yml, generate_schema_name (custom schema as-is), packages.yml, .sqlfluff,
    a staging target in a separate catalog so validation never overwrites reconciled objects
  * writes refit/name_map.json (old model / Redshift object -> new model, layer, schema, alias) for reports
Raw-vault hubs/links/sats are not generated (left empty unless layer_rules map objects there).
"""
import argparse, collections, glob, json, os, re, shutil, yaml
import sqlglot
from sqlglot import exp

ap = argparse.ArgumentParser()
ap.add_argument("--src", required=True); ap.add_argument("--out", required=True)
ap.add_argument("--conventions", required=True); ap.add_argument("--columns", required=True)
ap.add_argument("--keys", default=None)
a = ap.parse_args()
C = yaml.safe_load(open(a.conventions)); COLS = json.load(open(a.columns))
KEYS = json.load(open(a.keys)) if a.keys and os.path.exists(a.keys) else {}
PRJ = C["project"]; DOM_RE = re.compile(C["domain_from_schema"])
out = a.out.rstrip("/")
if os.path.exists(out): shutil.rmtree(out)                 # regenerated output only (never the source project)
os.makedirs(out)
W = lambda rel, text: (os.makedirs(os.path.dirname(os.path.join(out, rel)) or ".", exist_ok=True), open(os.path.join(out, rel), "w").write(text))
Y = lambda obj: yaml.safe_dump(obj, sort_keys=False, width=140, allow_unicode=True)
dom = lambda schema: DOM_RE.match(schema).group(1)
ren = C.get("source_renames", {})
FD = C.get("source_freshness_derive") or {}               # freshness from observed query history (usage.json files)
USAGE = {}
for f in FD.get("usage_files", []):
    for path in glob.glob(f):
        U = json.load(open(path)); win = max(1, U.get("window_days") or 7)
        for k, v in U.get("objects", {}).items(): USAGE[k] = (v.get("queries", 0) / win, v.get("last_seen"))
INC = C.get("incremental_detection") or {}
TS_PREF = ["updated_ts", "updated_at", "modified_ts", "modified_at", "load_ts", "loaded_at", "created_ts", "created_at", "event_ts"]

def freshness_for(redshift_obj, colnames):
    """loaded_at_field = the first change-tracking timestamp column; thresholds from queries per day in the window."""
    cand = [c for c in FD.get("timestamp_columns", []) + TS_PREF if c in colnames]
    tsish = [c for c in colnames if re.search(r"(_ts|_at|_timestamp|_time|_date)$|^last_", c)]
    cand += sorted(tsish, key=lambda c: (not re.search(r"updat|modif|load|etl|last|set|paid|complet|upload", c), colnames.index(c)))
    qpd = USAGE.get(redshift_obj, (0, None))[0]
    warn, err = ((6, 12) if qpd >= 24 else (24, 48) if qpd >= 1 else (24 * 7, 24 * 14)) if redshift_obj in USAGE else (24 * 7, 24 * 14)
    basis = f"{qpd:.1f} queries/day observed" if redshift_obj in USAGE else "not queried in the window"
    fr = {"freshness": {"warn_after": {"count": warn, "period": "hour"}, "error_after": {"count": err, "period": "hour"}}}
    if cand: return {"loaded_at_field": cand[0], **fr, "meta": {"freshness_basis": basis}}
    return {**fr, "meta": {"freshness_basis": basis + "; no timestamp column: metadata-based (Delta last modified)"}}

# ---------------- read the old project ----------------
srcs = []
for f in glob.glob(f"{a.src}/models/**/*.yml", recursive=True):
    d = yaml.safe_load(open(f)) or {}
    srcs += d.get("sources", [])
old_models = {}
for f in glob.glob(f"{a.src}/models/**/*.yml", recursive=True):
    for m in (yaml.safe_load(open(f)) or {}).get("models", []): old_models[m["name"]] = m

name_map = {"sources": {}, "models": {}, "renamed_tables": {}}
stats = collections.Counter()
# ---------------- sources + stage models ----------------
stage = C["stage"]; stage_of = {}                          # (old source name, table) -> stage model name
domains = set()
for s in srcs:
    d = dom(s["schema"]); domains.add(d)
    tables = []
    for t in s["tables"]:
        tname = ren.get(t["name"], t["name"])
        if tname != t["name"]: name_map["renamed_tables"][f'{s["schema"]}.{t["name"]}'] = tname
        cols = COLS.get(f'{s["schema"]}.{t["name"]}') or []
        colnames = [c[0].lower() for c in cols]
        tcfg = dict(t.get("config", {}))
        if FD:
            fr = freshness_for(f'{C.get("schema_map", {}).get(s["schema"], s["schema"])}.{t["name"]}', colnames)   # usage keys use the Redshift schema
            if fr:
                tcfg.update({k: fr[k] for k in ("loaded_at_field", "freshness") if k in fr}); tcfg.setdefault("meta", {}).update(fr["meta"])
        tables.append({"name": tname, **({"identifier": t["name"]} if tname != t["name"] else {}),
                       "description": t.get("description") or f"Table {t['name']}", "config": tcfg})
        model = f'{stage["prefix"]}{d}__{tname}'
        stage_of[(s["name"], t["name"])] = model
        collist = ",\n".join(f"        {c}" for c in colnames) or "        *"
        pk = [c["name"] for c in t.get("columns", []) if any((x if isinstance(x, str) else list(x)[0]) == "unique" for x in c.get("data_tests", []))]
        key = pk or KEYS.get(f'{s["schema"]}.{t["name"]}', [])
        inc = next((c for c in INC.get("timestamp_columns", []) if c in colnames), None) if INC.get("enabled") else None
        if inc and key:                                     # change-tracking column -> incremental merge on the key
            cfg_s = "{{ config(\n    materialized='incremental',\n    incremental_strategy='merge',\n    tblproperties={'delta.feature.allowColumnDefaults': 'supported'},\n    unique_key=" + json.dumps(key if len(key) > 1 else key[0]).replace('"', "'") + ",\n    tags=" + json.dumps(t.get("config", {}).get("tags", []) + ["stage", "incremental"]).replace('"', "'") + "\n) }}\n\n"
            src_sel = (f"    select * from {{{{ source('{d}', '{tname}') }}}}\n    {{% if is_incremental() %}}\n"
                       f"    where {inc} > (select max(tgt.{inc}) from {{{{ this }}}} as tgt)\n    {{% endif %}}\n")
            stats["incremental_stage"] += 1
        else:
            cfg_s = "{{ config(tags=" + json.dumps(t.get("config", {}).get("tags", []) + ["stage"]) + ") }}\n\n"
            src_sel = f"    select * from {{{{ source('{d}', '{tname}') }}}}\n"
        W(f'models/{stage["folder"]}/{d}/{model}.sql', cfg_s + f"with source as (\n\n{src_sel}\n),\n\n"
          f"renamed as (\n\n    select\n{collist}\n    from source\n\n)\n\nselect * from renamed\n")
        sm = {"name": model, "description": f"Stage view over {s['schema']}.{t['name']} ({(t.get('description') or '').rstrip('.')}). Columns passed through unchanged.",
              "columns": [{"name": k, "description": "Primary key" if len(key) == 1 else "Part of the composite key",
                           "data_tests": ["not_null"] + (["unique"] if len(key) == 1 else [])} for k in key]}
        if len(key) > 1: sm["data_tests"] = [{"dbt_utils.unique_combination_of_columns": {"arguments": {"combination_of_columns": key}}}]
        W(f'models/{stage["folder"]}/{d}/_{model}.yml', Y({"version": 2, "models": [sm]}))
        name_map["sources"][f'{s["schema"]}.{t["name"]}'] = {"stage_model": model, "layer": "stage", "schema": C["layer_schemas"]["stage"], "alias": model, "key": key}
    W(f'models/{C["sources_folder"]}/{d}/_{d}__sources.yml', Y({"version": 2, "sources": [{
        "name": d, "description": f"Base tables migrated from Redshift schema {os.environ.get('SRC_PREFIX', 'a_')}{d} and loaded once into {s['database']}.{s['schema']}.",
        "database": s["database"], "schema": s["schema"], **({"config": {"freshness": C["source_freshness"]}} if C.get("source_freshness") else {}),
        "tables": tables}]}))

# ---------------- converted models ----------------
AGG_RE = re.compile(r"(?is)\b(sum|count|avg|min|max|listagg|group\s+by)\s*\(|\bgroup\s+by\b")
def layer_of(entity, raw=""):
    """First matching rule wins. A rule may also require `joins_min` distinct input tables and `aggregates` true/false
    (the 'views that join several tables -> marts: fct_ when they aggregate, dim_ otherwise' convention)."""
    n_in = len(set(SRC_RE.findall(raw))) + len(set(REF_RE.findall(raw)))
    agg = bool(AGG_RE.search(CFG_RE.sub("", raw)))
    for r in C["layer_rules"]:
        if not re.search(r["match"], entity): continue
        if r.get("joins_min") and n_in < r["joins_min"]: continue
        if "aggregates" in r and bool(r["aggregates"]) != agg: continue
        return r
    raise SystemExit(f"no layer rule for {entity}")

def static_group_key(sql):
    """Composite key from the top-level GROUP BY (scaffold time, before data exists; refit_keys.py proves it on data)."""
    try:
        q = sqlglot.parse_one(re.sub(r"\{\{[^}]*\}\}", "x", CFG_RE.sub("", sql)), read="databricks")
        sel = q if isinstance(q, exp.Select) else q.find(exp.Select); g = sel.args.get("group")
        if not g: return []
        ords = [int(e.name) for e in g.expressions if isinstance(e, exp.Literal) and e.is_int]
        gs = {e.sql() for e in g.expressions if not (isinstance(e, exp.Literal) and e.is_int)}
        key = [sel.expressions[i - 1].alias_or_name for i in ords]
        for e in sel.expressions:
            inner = e.this if isinstance(e, exp.Alias) else e
            if (inner.sql() in gs or e.alias_or_name in gs) and e.alias_or_name not in key: key.append(e.alias_or_name)
        return key
    except Exception: return []

SRC_RE = re.compile(r"\{\{\s*source\(\s*'([^']+)'\s*,\s*'([^']+)'\s*\)\s*\}\}")
REF_RE = re.compile(r"\{\{\s*ref\(\s*'([^']+)'\s*\)\s*\}\}")
CFG_RE = re.compile(r"\{\{\s*config\((.*?)\)\s*\}\}", re.S)
TGT = "__tgtcat__"
old_files = {os.path.basename(f)[:-4]: f for f in glob.glob(f"{a.src}/models/**/*.sql", recursive=True)}
new_name = {}
for old in old_files:
    d, entity = old.split("__", 1)
    r = layer_of(entity, open(old_files[old]).read())
    new_name[old] = r["prefix"] + d + "__" + re.sub(r.get("strip", "^$"), "", entity)
assert len(set(new_name.values())) == len(new_name), "model name collision after renaming"

def cfg_dict(text):
    """Parse the old config(...) kwargs (python-literal style) into a dict, keeping schema expression out."""
    body = re.sub(r"schema\s*=\s*'[^']*'\s*~\s*var\([^)]*\)\s*,?", "", text)
    return eval("dict(" + body + ")", {"__builtins__": {"dict": dict, "True": True, "False": False}}, {"var": lambda *x: "", "true": True, "false": False})

for old, f in sorted(old_files.items()):
    raw = open(f).read()
    d, entity = old.split("__", 1); r = layer_of(entity, raw); nm = new_name[old]
    header = "".join(l for l in raw.splitlines(True) if l.startswith("--") and raw.index(l) < raw.index("{{"))
    cfg = cfg_dict(CFG_RE.search(raw).group(1)); body = CFG_RE.sub("", raw, count=1)
    body = "\n".join(l for l in body.splitlines() if not l.startswith("--")).strip().rstrip(";")
    imports = collections.OrderedDict()                        # placeholder -> (cte name, jinja ref)
    def sub_src(m):
        stg = stage_of[(m.group(1), m.group(2))]; ph = f"__imp{len(imports)}__"
        for k, v in imports.items():
            if v[1] == stg: return k
        imports[ph] = (None, stg); return ph
    body = SRC_RE.sub(sub_src, body)
    assert not REF_RE.search(body), f"{old}: ref() between converted models is not handled yet"
    body = body.replace("{{ target.catalog }}", TGT)
    assert "{{" not in body and "{%" not in body, f"unhandled jinja in {old}"
    tree = sqlglot.parse_one(body, read="databricks")
    for sel_ in tree.find_all(exp.Select):                     # Redshift deparse wraps a join chain: FROM (a t JOIN b p ON ..)
        fr = sel_.args.get("from_") or sel_.args.get("from")
        tb = fr.this if fr is not None else None
        def _flat(n):                                         # ((a JOIN b) LEFT JOIN c): a left-deep chain means the same unparenthesised
            if isinstance(n, exp.Subquery) and not n.alias and isinstance(n.this, (exp.Subquery, exp.Table)):
                base, js = _flat(n.this); return base, (js + list(n.args.get("joins") or [])) if base is not None else (None, [])
            if isinstance(n, exp.Table):
                js = list(n.args.get("joins") or []); n.set("joins", None); return n, js
            return None, []
        if isinstance(tb, exp.Subquery) and not tb.alias:
            base, js = _flat(tb.copy())
            if base is not None and js:
                fr.set("this", base); sel_.set("joins", js + list(sel_.args.get("joins") or [])); stats["unwrapped_join_parens"] += 1
    w = tree.args.get("with"); existing = []
    if w: existing = [(c.alias, c.this) for c in w.expressions]; tree.set("with", None)
    taken = {n for n, _ in existing} | {"final"}
    for ph, (_, stg) in list(imports.items()):
        base = stg.split("__", 1)[1]; n = base; i = 2
        while n in taken: n = f"{base}_{i}"; i += 1
        taken.add(n); imports[ph] = (n, stg)
    sqlx = lambda e: e.sql(dialect="databricks", pretty=True)
    ind = lambda s_: "\n".join(("    " + l) if l.strip() else l for l in s_.splitlines())
    parts = [f"{n} as (\n\n    select * from {{{{ ref('{stg}') }}}}\n\n)" for n, stg in imports.values()]
    parts += [f"{n} as (\n\n{ind(sqlx(q))}\n\n)" for n, q in existing]
    parts += [f"final as (\n\n{ind(sqlx(tree))}\n\n)"]
    sql = "with " + ",\n\n".join(parts) + "\n\nselect * from final\n"
    for ph, (n, _) in imports.items(): sql = re.sub(rf"\b{re.escape(ph)}\b", n, sql)
    sql = sql.replace(TGT, "{{ target.catalog }}")
    sql = re.sub(r"(LISTAGG\((?:DISTINCT\s+)?.*?),\s*('[^']*')\s*,\s*\2\s*\)(\s*WITHIN GROUP)", r"\1, \2)\3", sql, flags=re.I | re.S)  # sqlglot 28.5 duplicates the separator
    sql = re.sub(r"\) DIV ", ") div ", sql)                      # SQLFluff 3.4 crashes on upper-case DIV (databricks dialect)
    sql = "\n".join((l + "  -- noqa: RF02") if re.search(r"\bWITHIN GROUP\b", l, re.I) else l for l in sql.split("\n"))  # parser reads `within` as a column
    cfg["tags"] = [t for t in cfg.get("tags", []) if t not in ("staging", "marts", "intermediate")] + [r["layer"]]
    if r["layer"] in ("dims", "facts"):                       # marts keep the Redshift object name in the application schema
        cfg["schema"] = C["application_schema"].format(domain=d); cfg["alias"] = entity
    else: cfg.pop("alias", None)
    path = r["path"].format(domain=d)
    W(f"models/{path}/{nm}.sql", header.replace("; converted by rules (playbook v5).", f".\n-- Converted by rules (playbook v5); refit to {C['convention_name']}.") + "{{ config(\n" + ",\n".join(f"    {k}={json.dumps(v) if not isinstance(v, str) else repr(v)}" for k, v in cfg.items()) + "\n) }}\n\n" + sql)
    om = old_models.get(old, {}); key = [c["name"] for c in om.get("columns", []) if any((x if isinstance(x, str) else list(x)[0]) == "unique" for x in c.get("data_tests", []))]
    key = key or KEYS.get(old, [])
    inferred = False                                       # key inferred from SQL before data exists: NULL is a valid group value
    if not key and C.get("derive_keys_from_group_by"):
        key = static_group_key(raw); inferred = bool(key)
        if key: stats["keys_from_group_by"] += 1
        else:                                               # join without GROUP BY: the inputs' keys, when all are selected
            outcols = [e.alias_or_name for e in (tree if isinstance(tree, exp.Select) else tree.find(exp.Select)).expressions]
            ins = [name_map["sources"][k]["key"] for k, v in name_map["sources"].items() if v["stage_model"] in {stg for _, stg in imports.values()}]
            cand = [c for kk in ins for c in kk]
            if ins and all(kk for kk in ins) and all(c in outcols for c in cand) and len(set(cand)) == len(cand):
                key = cand; inferred = True; stats["keys_from_join_inputs"] += 1
    if not key: stats["no_key"] += 1
    m = {"name": nm, "description": (om.get("description") or f"Migrated from Redshift {entity}.").rstrip(".") + f". Layer: {r['layer']}.",
         "columns": [{"name": k, "description": "Primary key" if len(key) == 1 else "Part of the composite key" + (" (inferred from the SQL)" if inferred else ""),
                      **({"data_tests": ["not_null"] + (["unique"] if len(key) == 1 else [])} if len(key) == 1 or not inferred else {})} for k in key]}
    if len(key) > 1: m["data_tests"] = [{"dbt_utils.unique_combination_of_columns": {"arguments": {"combination_of_columns": key}}}]
    W(f"models/{path}/_{nm}.yml", Y({"version": 2, "models": [m]}))
    stats[r["layer"]] += 1
    schema = cfg.get("schema") or C["layer_schemas"][r["layer"]]
    name_map["models"][old] = {"model": nm, "layer": r["layer"], "schema": schema, "alias": cfg.get("alias", nm), "redshift": f"{os.environ.get('SRC_PREFIX', 'a_')}{d}.{entity}",
                               "imports": [stg for _, stg in imports.values()], "key": key, "materialized": cfg.get("materialized")}

# ---------------- empty Data Vault folders (raw vault is generated by the customer's modelling pipeline) ----------------
for d in sorted(domains):
    for p in C.get("empty_layer_paths", []): W(f"models/{p.format(domain=d)}/.gitkeep", "")

# ---------------- project files ----------------
proj = {"name": PRJ, "version": "1.0.0", "config-version": 2, "profile": PRJ,
        "model-paths": ["models"], "macro-paths": ["macros"], "test-paths": ["tests"], "seed-paths": ["seeds"],
        "target-path": "target", "clean-targets": ["target", "dbt_packages"],
        "flags": C.get("flags", {}), "vars": C.get("vars", {}), "on-run-start": ["{{ create_udfs() }}"], **({"on-run-end": C["on_run_end"]} if C.get("on_run_end") else {}),
        "models": {PRJ: {C["stage"]["folder"]: {"+schema": C["layer_schemas"]["stage"], "+materialized": C["stage"]["materialized"]},
                         "marts": {"+materialized": "table"}},
                   **C.get("package_model_config", {})}}
proj["vars"]["layer_schemas"] = {"raw_vault": C["layer_schemas"]["hubs"], "business_vault": C["layer_schemas"]["bv_sats"], "bre": C["layer_schemas"]["bre"]}
W("dbt_project.yml", Y(proj))
W("packages.yml", Y({"packages": C["packages"]}))
prof = yaml.safe_load(open(f"{a.src}/profiles.yml")); old_prof = list(prof.values())[0]; base = old_prof["outputs"][old_prof["target"]]
W("profiles.yml", Y({PRJ: {"target": "prod", "outputs": {"prod": base, "staging": {**base, "catalog": C["staging_catalog"], "threads": 16}}}}))
for sub in ("procedures", "scripts", "udfs"):
    for f in glob.glob(f"{a.src}/macros/{sub}/*.sql"): W(f"macros/{sub}/{os.path.basename(f)}", open(f).read())
for f in glob.glob(f"{a.src}/macros/*.sql"):
    if not f.endswith("generate_schema_name.sql"): W(f"macros/{os.path.basename(f)}", open(f).read())
udf = os.path.join(out, "macros/udfs/create_udfs.sql"); t = open(udf).read()
if "create schema if not exists" not in t.lower():
    t = t.replace("{% macro create_udfs() %}", "{% macro create_udfs() %}\n  {% call statement('create_udf_schema', fetch_result=False) %}\n"
                  "    create schema if not exists {{ target.catalog }}." + os.environ.get("UTIL_SCHEMA", "mig_util") + "\n  {% endcall %}", 1); open(udf, "w").write(t)
W("macros/generate_schema_name.sql", """{# Schema = the configured +schema / config(schema=...) as-is (no <target>_ prefix), else the Data Vault layer
   schema from var('layer_schemas') by folder (<domain>/raw_vault|business_vault|bre/), else target.schema.
   Same object name in the same schema in every target; targets differ only by catalog (prod vs staging). #}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- if custom_schema_name is not none -%}{{ custom_schema_name | trim }}
  {%- else -%}
    {%- set ns = namespace(schema=target.schema) -%}
    {%- for folder, schema in var('layer_schemas', {}).items() -%}
      {%- if node.resource_type == 'model' and node.package_name == project_name and folder in node.fqn[1:-1] -%}{%- set ns.schema = schema -%}{%- endif -%}
    {%- endfor -%}
    {{ ns.schema }}
  {%- endif -%}
{%- endmacro %}
""")
W(".sqlfluff", C["sqlfluff"]); W(".sqlfluffignore", "dbt_packages/\ntarget/\nlogs/\nmacros/\n")
W(".gitignore", "target/\ndbt_packages/\nlogs/\n.user.yml\n")
for k, v in (C.get("extra_files") or {}).items(): W(k, v)
if C.get("catalogue_pattern") or C.get("audit_schema_pattern"):
    proj["vars"].update({k: C[k] for k in ("catalogue_pattern", "audit_schema_pattern") if C.get(k)}); W("dbt_project.yml", Y(proj))
json.dump(name_map, open(os.path.join(os.path.dirname(a.conventions), "name_map.json"), "w"), indent=1)
print(f"[REFIT] {out}: stage={len(name_map['sources'])} " + " ".join(f"{k}={v}" for k, v in stats.items() if k not in ('no_key', 'incremental_stage', 'keys_from_group_by', 'keys_from_join_inputs', 'unwrapped_join_parens'))
      + f" domains={len(domains)} renamed_tables={len(name_map['renamed_tables'])} models_without_key={stats['no_key']}"
      + f" incremental_stage={stats['incremental_stage']} keys_from_group_by={stats['keys_from_group_by']} keys_from_join_inputs={stats['keys_from_join_inputs']}")
