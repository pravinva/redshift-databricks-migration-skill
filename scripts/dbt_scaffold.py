"""Phase 3.5: turn the converted Databricks SQL into a dbt project for the dbt-databricks adapter.

usage: dbt_scaffold.py [--out dbt] [--name PROJECT] [--conventions dbt_conventions.yml] [--allow-pending]

Mapping (every model keeps the original object name and target schema, so Lakebridge and the cross-check
reconcile dbt output exactly as they reconcile raw SQL output):
  base tables (loaded by phase 5)  -> sources.yml (catalog <CATALOG>, schema <tgt schema>), key tests
  VIEW                             -> model, materialized=view
  CTAS                             -> model, materialized=table (+ liquid_clustered_by from DISTKEY/SORTKEY)
  MV                               -> model, materialized=materialized_view (MV_MODE=table -> table)
  SQL UDF + rs_initcap             -> macros/udfs/create_udfs.sql, run on-run-start
  PROC                             -> macros/procedures/ (deploy_procedures, run_procedure_calls) via dbt run-operation
  SCRIPT (DML)                     -> macros/scripts/ via run-operation; listed for remodelling as incremental models
References: <CATALOG>.<schema>.<base table> -> {{ source() }}; <CATALOG>.<schema>.<model> -> {{ ref() }}.
Layers from lineage: referenced by another model -> intermediate; one source, view -> staging; otherwise marts.
dbt_conventions.yml (optional) overrides: layer_rules [{match: REGEX, layer: L}], prefixes {layer: prefix},
materialized {layer: view|table}, packages [...], descriptions {schema.object: text}.
GETDATE()/SYSDATE stay as the R10 expression (UTC wall clock as TIMESTAMP_NTZ): {{ dbt.current_timestamp() }} returns a
session-time-zone TIMESTAMP on Databricks, which changes results."""
import os, re, sys, glob, json, argparse, collections, shutil
import sqlglot, yaml
import manifest, convert_v5 as C

ap = argparse.ArgumentParser()
ap.add_argument("--out", default="dbt"); ap.add_argument("--name", default=re.sub(r"\W+", "_", os.environ.get("PROJECT", "migration")).lower())
ap.add_argument("--conventions", default="dbt_conventions.yml"); ap.add_argument("--allow-pending", action="store_true")
ap.add_argument("--application", default=None, help="application name for project/repo name patterns (data-vault conventions); default: --name")
a = ap.parse_args()
CAT = os.environ["CATALOG"]; UTIL = os.environ.get("UTIL_SCHEMA", C.TPFX + "util")
conv = yaml.safe_load(open(a.conventions)) if os.path.exists(a.conventions) else {}
DV = conv if conv.get("folder_structure") in ("data_vault", "modelling_agnostic") else None   # customer conventions (dbt_conventions_datavault.yml, dbt_conventions_gate1.yml)
if DV:                                                                    # scaffold the standard project first, then refit it
    conv = {}; a.name = "_base_" + a.name
man = manifest.load()
rep = json.load(open("sql/convert_report.json")) if os.path.exists("sql/convert_report.json") else {}
pending = rep.get("needs_review", [])
resolved = set(json.load(open("sql/review/resolved.json"))) if os.path.exists("sql/review/resolved.json") else set()
pending = [p for p in pending if p["file"] not in resolved]
if pending and not a.allow_pending:
    sys.exit(f"{len(pending)} objects still in the review queue (sql/review/); resolve them or pass --allow-pending")
P = os.path.join(a.out, a.name)
shutil.rmtree(P, ignore_errors=True)
for d in ("models/staging", "models/intermediate", "models/marts", "macros/udfs", "macros/procedures", "macros/scripts", "tests"):
    os.makedirs(f"{P}/{d}", exist_ok=True)

# ---------------- inventory of objects ----------------
base, models, procs, scripts, udfs = {}, {}, [], [], []
by = {(e["schema"], e["file"]): e.get("by", "rules") for e in rep.get("etl", [])}
for app, A in man["apps"].items():
    s = A["schema"]; ts = C.tgt_schema(s)
    for m in A["tables"]: base[(ts, m["table"].lower())] = {"app": app, "schema": s, "m": m}
    for e in A["etl"]:
        path = f"sql/etl/{ts}/{e['file']}"
        if not os.path.exists(path): continue
        text = open(path).read(); item = {"app": app, "schema": s, "ts": ts, "e": e, "text": text, "by": by.get((s, e["file"]), "rules")}
        if e["kind"] in ("VIEW", "MV", "CTAS"): models[(ts, e["object"].lower())] = item
        elif e["kind"] == "PROC": procs.append(item)
        elif e["kind"] == "UDF": udfs.append(item)
        else: scripts.append(item)
def ident(x): return re.sub(r"\W+", "_", x).lower()
def extra_tags(app, obj):
    """Multi-cluster estates: wave_<N> (wave_plan.json via wave_manifest.py) and the source server, for --select tag:wave_2."""
    A = man["apps"][app]; t = []
    if obj.get("wave"): t.append(f"wave_{obj['wave']}")
    if A.get("source_cluster"): t.append(f"server_{ident(A['source_cluster'])}")
    return t
def mname(ts, o): it = models[(ts, o)]; return ident(f"{it['app']}__{o}")
def jsafe(sql):
    """Keep literal Jinja delimiters in SQL text (regex quantifiers, comments) from being rendered."""
    return re.sub(r"(\{\{|\{%|\{#|#\}|%\}|\}\})", lambda m: "{{ '" + m.group(1) + "' }}", sql)

REF = re.compile(r"(?<![\w.`])`?" + re.escape(CAT) + r"`?\.`?(\w+)`?\.`?(\w+)`?(?![\w`])")
def jinja_refs(sql, deps, srcs):
    def sub(m):
        ts, o = m.group(1), m.group(2).lower()
        if (ts, o) in models: deps.add((ts, o)); return "{{ ref('%s') }}" % mname(ts, o)
        if (ts, o) in base: srcs.add((ts, o)); return "{{ source('%s', '%s') }}" % (ts, o)
        return "{{ target.catalog }}.%s.%s" % (ts, m.group(2))         # UDFs, utility objects
    return REF.sub(sub, sql)
HDR = re.compile(r"^\s*CREATE\s+OR\s+REPLACE\s+(TABLE|VIEW|MATERIALIZED\s+VIEW)\s+(\S+)(.*?)\bAS\n", re.S | re.I)

# ---------------- models ----------------
info = {}
for key, it in models.items():
    text = it["text"].strip().rstrip(";").strip()
    m = HDR.match(text)
    if not m: sys.exit(f"cannot split model header: {it['e']['file']}")
    hdr, body = m.group(3), text[m.end():]
    cluster = re.search(r"CLUSTER BY \((.*?)\)", hdr)
    deps, srcs = set(), set()
    body = jinja_refs(jsafe(body), deps, srcs)
    try: cols = [c for c in sqlglot.parse_one(text, read="databricks").expression.named_selects if c != "*"]
    except Exception: cols = []
    info[key] = {"deps": deps, "srcs": srcs, "body": body, "cluster": [c.strip() for c in cluster.group(1).split(",")] if cluster else [], "cols": cols}
referenced = {d for v in info.values() for d in v["deps"]}
rules = [(re.compile(r["match"]), r["layer"]) for r in conv.get("layer_rules", [])]
def layer(key):
    it = models[key]; full = f"{it['schema']}.{it['e']['object']}"
    for rx, L in rules:
        if rx.search(full): return L
    if key in referenced: return "intermediate"
    if it["e"]["kind"] == "VIEW" and not info[key]["deps"] and len(info[key]["srcs"]) == 1: return "staging"
    return "marts"
prefix = conv.get("prefixes", {})
yml = collections.defaultdict(list); counts = collections.Counter()
for key, it in models.items():
    e, I, L = it["e"], info[key], layer(key); counts[L] += 1
    mat = {"VIEW": "view", "CTAS": "table", "MV": "materialized_view" if os.environ.get("MV_MODE", "mv") == "mv" else "table"}[e["kind"]]
    mat = conv.get("materialized", {}).get(f"{L}:{e['kind']}", mat)
    cfg = [f"materialized='{mat}'", f"schema='{it['ts']}' ~ var('schema_suffix', '')", f"alias='{e['object']}'"]
    if mat == "table":
        cfg.append("tblproperties={'delta.feature.timestampNtz': 'supported'}")
        if I["cluster"]: cfg.append(f"liquid_clustered_by={I['cluster']}")
    cfg.append("tags=[" + ", ".join(f"'{t}'" for t in [ident(it['app']), L, e['kind'].lower()] + extra_tags(it['app'], e)) + "]")
    name = prefix.get(L, "") + mname(*key)
    hdr = (f"-- Migrated from Redshift {it['schema']}.{e['object']} ({e['kind']}); converted by {it['by']} (playbook v5).\n"
           f"-- Source: estate/etl/{it['schema']}/{e['file']}\n")
    open(f"{P}/models/{L}/{name}.sql", "w").write(hdr + "{{ config(\n    " + ",\n    ".join(cfg) + "\n) }}\n\n" + I["body"] + "\n")
    desc = conv.get("descriptions", {}).get(f"{it['schema']}.{e['object']}", f"Migrated from Redshift {it['schema']}.{e['object']} ({e['kind']}).")
    mod = {"name": name, "description": desc, "columns": []}
    keys = e.get("keys") or []
    for c in I["cols"]:
        col = {"name": c}
        if len(keys) == 1 and c == keys[0]: col["data_tests"] = ["not_null", "unique"]
        mod["columns"].append(col)
    if len(keys) > 1: mod["data_tests"] = [{"dbt_utils.unique_combination_of_columns": {"arguments": {"combination_of_columns": keys}}}]
    yml[L].append(mod)
for L, mods in yml.items():
    yaml.safe_dump({"version": 2, "models": mods}, open(f"{P}/models/{L}/_{L}__models.yml", "w"), sort_keys=False, width=200)

# ---------------- sources ----------------
src = collections.defaultdict(list)
for (ts, t), b in sorted(base.items()):
    m = b["m"]; tb = {"name": t, "description": f"Migrated from Redshift {b['schema']}.{m['table']} ({m.get('rows', 0):,} rows at migration)."}
    k = m.get("key") or []
    if len(k) == 1: tb["columns"] = [{"name": k[0], "data_tests": ["not_null", "unique"]}]
    if extra_tags(b["app"], m): tb["config"] = {"tags": extra_tags(b["app"], m)}
    src[ts].append(tb)
yaml.safe_dump({"version": 2, "sources": [{"name": ts, "database": CAT, "schema": ts, "tables": tbs} for ts, tbs in src.items()]},
               open(f"{P}/models/staging/_sources.yml", "w"), sort_keys=False, width=200)

# ---------------- macros: schema naming, UDFs, procedures, scripts ----------------
open(f"{P}/macros/generate_schema_name.sql", "w").write("""{# Use the configured schema as-is (no <target>_ prefix) so objects land where Redshift objects map to. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {{ custom_schema_name if custom_schema_name is not none else target.schema }}
{%- endmacro %}
""")
open(f"{P}/macros/fast_relation_listing.sql", "w").write("""{# dbt-databricks lists relations from system.information_schema.tables. On a large or busy metastore that took
   160-460 s per schema (also via the catalog-level information_schema) and hit UC rate limits. This override uses
   SHOW SCHEMAS / SHOW TABLES / SHOW VIEWS (sub-second) and returns the same fields the adapter reads. It is the
   entry point the adapter calls from Python, so the root project's version wins. #}
{% macro get_uc_tables(relation) %}
  {% set rows = [] %}
  {% set q %}SHOW SCHEMAS IN `{{ relation.database|lower }}` LIKE '{{ relation.schema|lower }}'{% endset %}
  {% if run_query(q)|length == 0 %}{{ return(rows) }}{% endif %}
  {% set t %}SHOW TABLES IN `{{ relation.database|lower }}`.`{{ relation.schema|lower }}`{% if relation.identifier %} LIKE '{{ relation.identifier|lower }}'{% endif %}{% endset %}
  {% set tables = run_query(t) %}
  {% if tables|length == 0 %}{{ return(rows) }}{% endif %}
  {% call statement('migration_use_catalog', fetch_result=False) %}USE CATALOG `{{ relation.database|lower }}`{% endcall %}
  {% set v %}SHOW VIEWS IN `{{ relation.schema|lower }}`{% endset %}
  {% set vmap = {} %}
  {% for r in run_query(v) %}{% do vmap.update({r['viewName']: (r['isMaterialized'] if 'isMaterialized' in r.keys() else false)}) %}{% endfor %}
  {% for r in tables %}
    {% if r['isTemporary'] %}{% continue %}{% endif %}
    {% set n = r['tableName'] %}
    {% if n in vmap %}
      {% do rows.append({'table_name': n, 'table_type': 'materialized_view' if vmap[n] else 'view', 'file_format': none, 'table_owner': none, 'databricks_table_type': none}) %}
    {% else %}
      {% do rows.append({'table_name': n, 'table_type': 'table', 'file_format': 'delta', 'table_owner': none, 'databricks_table_type': 'managed'}) %}
    {% endif %}
  {% endfor %}
  {{ return(rows) }}
{% endmacro %}
""")
def stmt_macro(name, stmts, doc):
    out = [f"{{# {doc} #}}", f"{{% macro {name}() %}}"]
    for i, st in enumerate(stmts):
        out += [f"  {{% call statement('{name}_{i}', fetch_result=False) %}}", "    " + st.strip().rstrip(";").replace("\n", "\n    "), "  {% endcall %}"]
    out += [f"  {{{{ log('{name}: {len(stmts)} statements', info=True) }}}}", "{% endmacro %}", ""]
    return "\n".join(out)
def retarget(sql, own):
    """Catalog -> target.catalog; the procedure itself and the tables it writes -> schema + schema_suffix."""
    def sub(m):
        ts, o = m.group(1), m.group(2)
        suf = "{{ var('schema_suffix', '') }}" if (ts, o.lower()) in own or (ts, o.lower()) in models else ""
        return "{{ target.catalog }}.%s%s.%s" % (ts, suf, o)
    return REF.sub(sub, jsafe(sql))
udf_sql = [open("sql/ddl/_util/rs_initcap.sql").read()] if os.path.exists("sql/ddl/_util/rs_initcap.sql") else []
udf_sql += [it["text"] for it in udfs]
open(f"{P}/macros/udfs/create_udfs.sql", "w").write(stmt_macro("create_udfs", [retarget(x, set()) for x in udf_sql], "Redshift-compatible UDFs (rs_initcap + migrated SQL UDFs); runs on-run-start"))
dep_all, call_all = [], []; by_wave = collections.defaultdict(list)
for it in procs:
    parts = [p.strip() for p in it["text"].split("--@@") if p.strip()]
    own = {(it["ts"], it["e"]["object"].lower())} | ({(it["ts"], it["e"]["output"].lower())} if it["e"].get("output") else set())
    for p in parts:
        mm = re.search(r"CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+\S+\.(\w+)\.(\w+)", p, re.I)
        if mm: own.add((mm.group(1), mm.group(2).lower()))
    deploy = [retarget(p, own) for p in parts if not re.match(r"(?i)CALL\b", p)]
    calls = [retarget(p, own) for p in parts if re.match(r"(?i)CALL\b", p)]
    if it["e"].get("output") is None and not calls and os.path.exists(f"etl_calls/{it['schema']}.sql"):
        for st in [x.strip() for x in open(f"etl_calls/{it['schema']}.sql").read().split(";") if x.strip()]:
            cm = re.match(r"(?is)CALL\s+\"?(\w+)\"?\.\"?(\w+)\"?\s*\((.*)\)$", st)
            if cm and cm.group(2).lower() == it["e"]["object"].lower():
                calls.append("CALL {{ target.catalog }}.%s{{ var('schema_suffix', '') }}.%s(%s)" % (it["ts"], cm.group(2), cm.group(3)))
    n = ident(f"{it['app']}__{it['e']['object']}")
    open(f"{P}/macros/procedures/{n}.sql", "w").write(stmt_macro(f"deploy__{n}", deploy, f"Redshift {it['schema']}.{it['e']['object']} (PL/pgSQL) as a Databricks SQL procedure")
                                                    + stmt_macro(f"call__{n}", calls, f"Representative CALLs for {it['e']['object']}"))
    dep_all.append(f"deploy__{n}"); call_all.append(f"call__{n}")
    if it["e"].get("wave"): by_wave[it["e"]["wave"]].append(n)
for it in scripts:
    n = ident(f"{it['app']}__{it['e']['object']}")
    open(f"{P}/macros/scripts/{n}.sql", "w").write(stmt_macro(f"script__{n}", [retarget(p, set()) for p in it["text"].split("--@@") if p.strip()],
                                                 f"Redshift ETL script {it['e']['file']}: candidate for an incremental model"))
def caller(name, ms): return f"{{% macro {name}() %}}\n" + "".join(f"  {{{{ {m}() }}}}\n" for m in ms) + "{% endmacro %}\n"
open(f"{P}/macros/procedures/_all.sql", "w").write(caller("deploy_procedures", dep_all) + caller("run_procedure_calls", call_all)
    + "".join(caller(f"deploy_procedures_wave_{w}", [f"deploy__{n}" for n in ns]) + caller(f"run_procedure_calls_wave_{w}", [f"call__{n}" for n in ns]) for w, ns in sorted(by_wave.items())))
open(f"{P}/macros/scripts/_all.sql", "w").write(caller("run_scripts", [f"script__{ident(it['app'] + '__' + it['e']['object'])}" for it in scripts]))

# ---------------- project, profile, packages ----------------
proj = {"name": a.name, "version": "1.0.0", "config-version": 2, "profile": a.name,
        "model-paths": ["models"], "macro-paths": ["macros"], "test-paths": ["tests"], "target-path": "target", "clean-targets": ["target", "dbt_packages"],
        "vars": {"schema_suffix": ""}, "on-run-start": ["{{ create_udfs() }}"],
        "models": {a.name: {"staging": {"+materialized": "view"}, "intermediate": {"+materialized": "view"}, "marts": {"+materialized": "table"}}}}
yaml.safe_dump(proj, open(f"{P}/dbt_project.yml", "w"), sort_keys=False)
host = re.sub(r"^https?://", "", os.environ.get("DATABRICKS_HOST", "")).rstrip("/")
prof = {a.name: {"target": "prod", "outputs": {"prod": {"type": "databricks", "catalog": CAT, "schema": UTIL,
        "host": host or "{{ env_var('DBT_DATABRICKS_HOST') }}", "http_path": f"/sql/1.0/warehouses/{os.environ.get('WAREHOUSE_ID', '')}" + (f"?o={os.environ['DATABRICKS_WORKSPACE_ID']}" if os.environ.get("DATABRICKS_WORKSPACE_ID") else ""),   # unified (SPOG) hosts route by ?o=
        "token": "{{ env_var('DATABRICKS_TOKEN') }}", "threads": int(os.environ.get("DBT_THREADS", "8"))}}}}
yaml.safe_dump(prof, open(f"{P}/profiles.yml", "w"), sort_keys=False)
pk = conv.get("packages") or ([{"package": "dbt-labs/dbt_utils", "version": [">=1.1.0", "<2.0.0"]}]
                              if any(len(e.get("keys") or []) > 1 for A in man["apps"].values() for e in A["etl"]) else [])
if pk: yaml.safe_dump({"packages": pk}, open(f"{P}/packages.yml", "w"), sort_keys=False)
open(f"{P}/README.md", "w").write(f"""# {a.name}: Redshift → Databricks (dbt-databricks)

Generated by the redshift-databricks-migration skill from the converted SQL. Base tables are loaded by the data
migration and declared as sources; every view, materialized view and CTAS is a model that builds the same
object name in the same schema, so reconciliation against Redshift applies unchanged.

| Layer | Models |
|---|---|
""" + "".join(f"| {L} | {counts[L]} |\n" for L in ("staging", "intermediate", "marts")) + f"""
Sources: {len(base)} tables. Procedures: {len(procs)} (macros/procedures). Scripts: {len(scripts)} (macros/scripts). UDFs: {len(udf_sql)}.

Run locally (token from the environment):
```
dbt deps && dbt build --profiles-dir .
dbt run-operation deploy_procedures --profiles-dir . && dbt run-operation run_procedure_calls --profiles-dir .
```
Build into side-by-side schemas for a dry run: `--vars '{{schema_suffix: _dbt}}'`.
""" + (f"\nPending review items not included: {len(pending)} (see sql/review/).\n" if pending else "")
     + (f"\nScripts to remodel as incremental models: {', '.join(it['e']['object'] for it in scripts)}\n" if scripts else ""))
json.dump({"project": P, "models": len(models), "layers": counts, "sources": len(base), "procedures": len(procs), "scripts": len(scripts),
           "udfs": len(udf_sql), "pending_review": len(pending)}, open("dbt_scaffold.json", "w"), indent=1, default=dict)
print(f"[DBT SCAFFOLD] {P}: models={len(models)} {dict(counts)} sources={len(base)} procedures={len(procs)} scripts={len(scripts)} udfs={len(udf_sql)} pending_review={len(pending)}")

# ---------------- customer conventions: refit the scaffolded project (dbt_refit.py) ----------------
if DV:
    import subprocess, conventions as K
    SK = os.path.dirname(os.path.abspath(__file__))
    app = a.application or a.name[len("_base_"):]
    smap = {C.tgt_schema(A["schema"]): A["schema"] for A in man["apps"].values()}
    cfg = K.resolve(DV, app, CAT, C.TPFX, usage_files=["usage.json", "clusters/*/usage.json"]); cfg["schema_map"] = smap
    rdir = os.path.join(a.out, "_refit"); os.makedirs(rdir, exist_ok=True)
    cols = {f"{C.tgt_schema(A['schema'])}.{m['table']}": [[c, ""] for c in m.get("cols", [])] for A in man["apps"].values() for m in A["tables"]}
    json.dump(cols, open(f"{rdir}/columns.json", "w")); yaml.safe_dump(cfg, open(f"{rdir}/conventions.resolved.yml", "w"), sort_keys=False, width=140)
    keys = {}                                               # procedure output tables: keyed by the column each CALL deletes / re-inserts
    for A in man["apps"].values():
        for e in A["etl"]:
            if e["kind"] != "PROC": continue
            for f in glob.glob(f"clusters/*/estate/etl/{A['schema']}/{e['file']}") + [f"estate/etl/{A['schema']}/{e['file']}"]:
                if not os.path.exists(f): continue
                for mm in re.finditer(r'DELETE\s+FROM\s+"?(\w+)"?\."?(\w+)"?\s+WHERE\s+\(?\s*"?(\w+)"?\s*=\s*"?p_\w+', open(f).read(), re.I):
                    keys[f"{C.tgt_schema(mm.group(1))}.{mm.group(2)}"] = [mm.group(3)]
                break
    json.dump(keys, open(f"{rdir}/keys.json", "w"), indent=1)
    outp = os.path.join(a.out, cfg["repo"])
    r = subprocess.run([sys.executable, f"{SK}/dbt_refit.py", "--src", P, "--out", outp, "--conventions", f"{rdir}/conventions.resolved.yml", "--columns", f"{rdir}/columns.json", "--keys", f"{rdir}/keys.json"],
                       capture_output=True, text=True)
    print(r.stdout.strip() or r.stderr.strip()[-2000:])
    if r.returncode: sys.exit(r.returncode)
    print(f"[DBT SCAFFOLD] conventions {a.conventions}: project {cfg['project']} in {outp} (base project kept in {P})")
