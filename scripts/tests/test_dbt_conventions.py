"""Offline tests: dbt_conventions_datavault.yml -> conventions.resolve() -> dbt_refit.py output follows the conventions.
Builds a tiny scaffold-style project (sources + three converted models) in a temp dir. No databases, no dbt CLI."""
import json, os, subprocess, sys, textwrap
import yaml
SK = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, SK)
import conventions as K

SPEC = yaml.safe_load(open(os.path.join(SK, "dbt_conventions_datavault.yml")))

def base_project(root):
    m = os.path.join(root, "base", "models", "staging"); os.makedirs(m); os.makedirs(os.path.join(root, "base", "models", "marts")); os.makedirs(os.path.join(root, "base", "macros", "udfs"))
    yaml.safe_dump({"version": 2, "sources": [{"name": "mig_claims", "database": "cat", "schema": "mig_claims", "tables": [
        {"name": "cc_claim", "description": "claims", "columns": [{"name": "claim_id", "data_tests": ["not_null", "unique"]}], "config": {"tags": ["wave_1"]}},
        {"name": "cc_policy", "description": "policies", "columns": [{"name": "policy_id", "data_tests": ["not_null", "unique"]}]},
        {"name": "claims", "description": "generic name", "columns": [{"name": "id", "data_tests": ["unique"]}]}]}]}, open(os.path.join(m, "_sources.yml"), "w"))
    cfg = lambda mat, alias: f"{{{{ config(\n    materialized='{mat}',\n    schema='mig_claims' ~ var('schema_suffix', ''),\n    alias='{alias}',\n    tags=['claims', 'marts', 'view', 'wave_2']\n) }}}}\n\n"
    files = {
        "claims__vw_claims_summary": cfg("view", "vw_claims_summary") + textwrap.dedent("""\
            SELECT p.brand_code, COUNT(*) AS claim_count, SUM(c.total) AS total
            FROM (
              {{ source('mig_claims', 'cc_claim') }} AS c
              JOIN {{ source('mig_claims', 'cc_policy') }} AS p
                ON p.policy_id = c.policy_id
            )
            GROUP BY 1"""),
        "claims__vw_policy_claim": cfg("view", "vw_policy_claim") + "SELECT c.claim_id, p.policy_id, p.brand_code FROM {{ source('mig_claims', 'cc_claim') }} AS c JOIN {{ source('mig_claims', 'cc_policy') }} AS p ON p.policy_id = c.policy_id",
        "claims__vw_open": cfg("view", "vw_open") + "SELECT c.claim_id, c.claim_status FROM {{ source('mig_claims', 'cc_claim') }} AS c WHERE c.claim_status = 'open'",
        "claims__dim_brand": cfg("table", "dim_brand") + "SELECT DISTINCT p.brand_code FROM {{ source('mig_claims', 'cc_policy') }} AS p"}
    for n, t in files.items(): open(os.path.join(root, "base", "models", "marts", n + ".sql"), "w").write(t)
    yaml.safe_dump({"version": 2, "models": [{"name": "claims__vw_open", "columns": [{"name": "claim_id", "data_tests": ["unique", "not_null"]}]},
                                             {"name": "claims__dim_brand", "columns": [{"name": "brand_code", "data_tests": ["unique", "not_null"]}]}]},
                   open(os.path.join(root, "base", "models", "marts", "_marts__models.yml"), "w"))
    open(os.path.join(root, "base", "macros", "udfs", "create_udfs.sql"), "w").write("{% macro create_udfs() %}\n{% endmacro %}\n")
    yaml.safe_dump({"p": {"target": "prod", "outputs": {"prod": {"type": "databricks", "catalog": "cat", "schema": "mig_util"}}}}, open(os.path.join(root, "base", "profiles.yml"), "w"))
    json.dump({"mig_claims.cc_claim": [["claim_id", ""], ["policy_id", ""], ["claim_status", ""], ["total", ""], ["updated_at", ""]],
               "mig_claims.cc_policy": [["policy_id", ""], ["brand_code", ""], ["created_ts", ""]], "mig_claims.claims": [["id", ""]]},
              open(os.path.join(root, "columns.json"), "w"))
    os.makedirs(os.path.join(root, "clusters", "a")); json.dump({"window_days": 7, "objects": {"a_claims.cc_claim": {"queries": 700}}}, open(os.path.join(root, "clusters", "a", "usage.json"), "w"))

def refit(root):
    spec = dict(SPEC, source_renames={"claims": "cc_claim_generic"})
    cfg = K.resolve(spec, "claims_test", "cat", "mig_", usage_files=[os.path.join(root, "clusters", "*", "usage.json")])
    cfg["schema_map"] = {"mig_claims": "a_claims"}
    os.makedirs(os.path.join(root, "refit"), exist_ok=True); yaml.safe_dump(cfg, open(os.path.join(root, "refit", "c.yml"), "w"))
    r = subprocess.run([sys.executable, os.path.join(SK, "dbt_refit.py"), "--src", os.path.join(root, "base"), "--out", os.path.join(root, "out"),
                        "--conventions", os.path.join(root, "refit", "c.yml"), "--columns", os.path.join(root, "columns.json")], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr[-2000:]
    return cfg, os.path.join(root, "out"), json.load(open(os.path.join(root, "refit", "name_map.json")))

def test_resolve_names_layers_packages():
    c = K.resolve(SPEC, "Example Claims Migration", "cat", "mig_")
    assert (c["project"], c["repo"]) == ("dbt_example_claims_migration", "dbt-example-claims-migration")
    assert c["stage"] == {"prefix": "stg_", "folder": "stage", "materialized": "view"} and c["sources_folder"] == "sources"
    assert c["layer_schemas"]["stage"] == "datavault_stg" and c["layer_schemas"]["bre"] == "datavault_bre" and c["layer_schemas"]["hubs"] == "datavault"
    assert [p["package"] for p in c["packages"]] == ["dbt-labs/dbt_utils", "calogica/dbt_expectations", "elementary-data/elementary", "dbt-labs/dbt_project_evaluator"]
    assert c["packages"][0]["version"] == [">=1.0.0", "<2.0.0"]
    assert "capitalisation_policy = lower" in c["sqlfluff"] and "exclude_rules = AM04, ST06" in c["sqlfluff"]
    assert c["audit_schema_pattern"] == "audit_{env}.dbt_audit_dbt_example_claims_migration"
    assert c["vars"]["staging_folder_name"] == "stage" and c["vars"]["intermediate_prefixes"] == ["bre_"]

def test_refit_output_follows_conventions(tmp_path):
    root = str(tmp_path); base_project(root); cfg, out, nm = refit(root)
    files = {os.path.relpath(os.path.join(d, f), out) for d, _, fs in os.walk(out) for f in fs}
    # folders + prefixes + underscore YAML
    assert "models/stage/claims/stg_claims__cc_claim.sql" in files and "models/stage/claims/_stg_claims__cc_claim.yml" in files
    assert "models/sources/claims/_claims__sources.yml" in files
    assert "models/marts/facts/fct_claims__vw_claims_summary.sql" in files            # joins 2 tables + aggregates -> fct_
    assert "models/marts/dims/dim_claims__vw_policy_claim.sql" in files               # joins 2 tables, no aggregate -> dim_
    assert "models/claims/bre/bre_claims__vw_open.sql" in files                       # single table -> bre_
    assert "models/marts/dims/dim_claims__brand.sql" in files                         # dim_ by name
    assert "models/claims/raw_vault/hubs/.gitkeep" in files and "models/claims/business_vault/sats/.gitkeep" in files
    assert all(os.path.basename(f).startswith("_") for f in files if f.endswith(".yml") and f.startswith("models/"))
    # import CTEs, lower case, source -> stage -> ref
    stg = open(os.path.join(out, "models/stage/claims/stg_claims__cc_policy.sql")).read()
    assert "with source as (" in stg and "renamed as (" in stg and "select * from renamed" in stg and "{{ source('claims', 'cc_policy') }}" in stg
    fct = open(os.path.join(out, "models/marts/facts/fct_claims__vw_claims_summary.sql")).read()
    assert "{{ ref('stg_claims__cc_claim') }}" in fct and "source(" not in fct and "select * from final" in fct
    assert "join cc_policy as p" in fct.lower() and "from (" not in fct.lower()     # parenthesised join chain unwrapped
    # schemas in dbt_project.yml
    proj = yaml.safe_load(open(os.path.join(out, "dbt_project.yml")))
    assert proj["models"][cfg["project"]]["stage"]["+schema"] == "datavault_stg"
    assert proj["vars"]["layer_schemas"] == {"raw_vault": "datavault", "business_vault": "datavault", "bre": "datavault_bre"}
    assert yaml.safe_load(open(os.path.join(out, "packages.yml")))["packages"][2]["package"] == "elementary-data/elementary"
    # PK tests: single (stage), composite from GROUP BY, composite from join inputs
    y = lambda p: yaml.safe_load(open(os.path.join(out, p)))["models"][0]
    assert any(c["name"] == "claim_id" and "unique" in c["data_tests"] for c in y("models/stage/claims/_stg_claims__cc_claim.yml")["columns"])
    fy = y("models/marts/facts/_fct_claims__vw_claims_summary.yml")             # GROUP BY 1 -> single-column key brand_code
    assert fy["columns"][0]["name"] == "brand_code" and fy["columns"][0]["data_tests"] == ["not_null", "unique"]
    assert y("models/marts/dims/_dim_claims__vw_policy_claim.yml")["data_tests"][0]["dbt_utils.unique_combination_of_columns"]["arguments"]["combination_of_columns"] == ["claim_id", "policy_id"]
    # incremental detection (updated_at is in timestamp_columns) and usage-derived freshness
    inc = open(os.path.join(out, "models/stage/claims/stg_claims__cc_claim.sql")).read()
    assert "materialized='incremental'" in inc and "is_incremental()" in inc and "unique_key='claim_id'" in inc
    assert "materialized" not in open(os.path.join(out, "models/stage/claims/stg_claims__cc_policy.sql")).read()
    src = yaml.safe_load(open(os.path.join(out, "models/sources/claims/_claims__sources.yml")))["sources"][0]["tables"]
    cc = next(t for t in src if t["name"] == "cc_claim")["config"]
    assert cc["loaded_at_field"] == "updated_at" and cc["freshness"]["warn_after"] == {"count": 6, "period": "hour"}   # 100 queries/day
    pol = next(t for t in src if t["name"] == "cc_policy")["config"]
    assert pol["loaded_at_field"] == "created_ts" and pol["freshness"]["warn_after"]["count"] == 168                   # not queried
    # generic -> Guidewire name with the physical identifier kept
    g = next(t for t in src if t["name"] == "cc_claim_generic"); assert g["identifier"] == "claims"
    assert nm["renamed_tables"] == {"mig_claims.claims": "cc_claim_generic"}

def test_mart_rule_names_only(tmp_path):
    c = K.resolve(dict(SPEC, mart_rule="names"), "x", "cat", "mig_")
    assert [r["layer"] for r in c["layer_rules"]] == ["dims", "facts", "bre"]
