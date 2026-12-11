"""Resolve a customer dbt-conventions file (e.g. dbt_conventions_datavault.yml) into dbt_refit.py settings."""
from __future__ import annotations
import re

SQLFLUFF = """[sqlfluff]
dialect = databricks
templater = jinja
max_line_length = 120
# AM04: the import-CTE pattern (select * from source / renamed / final) is the convention itself
# ST06: reorders select columns; column order is part of each migrated object's contract
exclude_rules = AM04, ST06

[sqlfluff:templater:jinja]
apply_dbt_builtins = True
library_path = .sqlfluff_lib

[sqlfluff:indentation]
tab_space_size = 4
indented_joins = False

[sqlfluff:rules:capitalisation.keywords]
capitalisation_policy = {kw}
[sqlfluff:rules:capitalisation.identifiers]
extended_capitalisation_policy = {ident}
[sqlfluff:rules:capitalisation.functions]
extended_capitalisation_policy = {kw}
[sqlfluff:rules:capitalisation.literals]
capitalisation_policy = {kw}
[sqlfluff:rules:capitalisation.types]
extended_capitalisation_policy = {kw}
{ignore}[sqlfluff:rules:aliasing.table]
aliasing = explicit
[sqlfluff:rules:aliasing.column]
aliasing = explicit
"""

def _case(v: str | None) -> str:
    return {"lowercase": "lower", "uppercase": "upper", None: "consistent"}.get(v, v or "consistent")

def _folder(path: str, root: str = "models/") -> str:
    return path[len(root):] if path.startswith(root) else path

def project_names(spec: dict, application: str) -> tuple[str, str]:
    app = re.sub(r"[^a-z0-9]+", "_", application.lower()).strip("_")
    return (spec.get("project_name_pattern", "dbt_{application_name}").replace("{application_name}", app),
            spec.get("repo_name_pattern", "dbt-{application-name}").replace("{application-name}", app.replace("_", "-")))

def resolve(spec: dict, application: str, catalog: str, target_prefix: str = "", usage_files: list[str] | None = None) -> dict:
    fs = spec.get("folder_structure")
    if fs not in ("data_vault", "modelling_agnostic"):
        raise ValueError("folder_structure must be data_vault or modelling_agnostic")
    agn = fs == "modelling_agnostic"      # staging + marts only: no raw vault, business vault or bre layer (modelling approach TBC)
    L = spec["layers"]; project, repo = project_names(spec, application)
    rv, bv, br, mt, st = L.get("raw_vault", {}), L.get("business_vault", {}), L.get("bre", {}), L.get("marts", {}), L["stage"]
    mp = mt.get("prefixes", {"dims": "dim_", "facts": "fct_"})
    rules = [{"match": "^dim_", "layer": "dims", "prefix": mp["dims"], "strip": "^dim_", "path": f"{_folder(mt.get('folder', 'models/marts'))}/dims"},
             {"match": "^(fct_|rpt_)", "layer": "facts", "prefix": mp["facts"], "strip": "^fct_", "path": f"{_folder(mt.get('folder', 'models/marts'))}/facts"}]
    if spec.get("mart_rule", "joins") == "joins":
        rules += [{"match": ".*", "joins_min": 2, "aggregates": True, "layer": "facts", "prefix": mp["facts"], "strip": "^$", "path": rules[1]["path"]},
                  {"match": ".*", "joins_min": 2, "aggregates": False, "layer": "dims", "prefix": mp["dims"], "strip": "^$", "path": rules[0]["path"]}]
    if agn:   # every converted object lands in a mart: fct_ when it aggregates, dim_ otherwise
        rules += [{"match": ".*", "aggregates": True, "layer": "facts", "prefix": mp["facts"], "strip": "^$", "path": rules[1]["path"]},
                  {"match": ".*", "layer": "dims", "prefix": mp["dims"], "strip": "^$", "path": rules[0]["path"]}]
    else:
        rules.append({"match": ".*", "layer": "bre", "prefix": br.get("prefix", "bre_"), "strip": "^$", "path": _folder(br.get("folder", "models/{domain}/bre"))})
    rvf = _folder(rv.get("folder", "models/{domain}/raw_vault"))
    empty = [] if agn else [f"{rvf}/{x}" for x in rv.get("subfolders", ["hubs", "links", "sats"])] + [_folder(bv.get("folder", "models/{domain}/business_vault/sats"))]
    ss = spec.get("sql_style", {})
    ign = spec.get("sqlfluff_ignore_words") or []
    sqlfluff = SQLFLUFF.format(kw=_case(ss.get("keywords")), ident=_case(ss.get("identifiers")),
                               ignore=(f"[sqlfluff:rules:references.keywords]\nignore_words = {', '.join(ign)}\n" if ign else ""))
    pk = lambda r: [x.strip() for x in str(r).split(",")] if "," in str(r) else r
    sf = spec.get("source_freshness", {}); inc = spec.get("incremental_detection", {})
    cfg = {
        "convention_name": f"{spec.get('customer', 'customer').title()} dbt conventions",
        "project": project, "repo": repo, "domain_from_schema": f"^{re.escape(target_prefix)}(.*)$", "target_prefix": target_prefix,
        "sources_folder": _folder(L.get("sources", {}).get("folder", "models/sources/{domain}")).split("/")[0],
        "staging_catalog": f"{catalog}_staging", "application_schema": target_prefix + "{domain}" if mt.get("schema") is None else mt["schema"],
        "stage": {"prefix": st.get("prefix", "stg_"), "folder": _folder(st.get("folder", "models/stage/{domain}")).split("/")[0], "materialized": "view"},
        "layer_rules": rules,
        "layer_schemas": {"stage": st.get("schema", "datavault_stg"), "hubs": rv.get("schema", "datavault"), "links": rv.get("schema", "datavault"),
                          "sats": rv.get("schema", "datavault"), "bv_sats": bv.get("schema", "datavault"), "bre": br.get("schema", "datavault_bre")},
        "empty_layer_paths": empty, "source_renames": spec.get("source_renames", {}),
        "packages": [{"package": p["name"], "version": pk(p["version"])} for p in spec.get("packages", [])],
        "derive_keys_from_group_by": bool(next((m.get("unique_combination_for_composite_keys") for m in spec.get("testing", {}).get("mandatory", []) if isinstance(m, dict) and "unique_combination_for_composite_keys" in m), True)),
        "flags": {}, "on_run_end": ["{{ dbt_project_evaluator.print_dbt_project_evaluator_issues() }}"] if spec.get("linting", {}).get("dbt_project_evaluator") else [],
        "vars": {"model_types": ["staging", "intermediate", "marts", "raw_vault", "business_vault"],
                 "staging_folder_name": "stage", "staging_prefixes": [st.get("prefix", "stg_")],
                 "intermediate_folder_name": "bre", "intermediate_prefixes": [br.get("prefix", "bre_")],
                 "marts_folder_name": "marts", "marts_prefixes": [mp["facts"], mp["dims"]],
                 "raw_vault_folder_name": "raw_vault", "raw_vault_prefixes": list(rv.get("prefixes", {"hubs": "h_", "links": "l_", "sats": "s_"}).values()),
                 "business_vault_folder_name": "business_vault", "business_vault_prefixes": [bv.get("prefix", "s_bv_")],
                 "exclude_packages": ["elementary"]},
        "package_model_config": {"elementary": {"+schema": "elementary"}, "dbt_project_evaluator": {"+schema": "dbt_project_evaluator"}},
        "catalogue_pattern": spec.get("catalogue_pattern"), "audit_schema_pattern": (spec.get("audit_schema_pattern") or "").replace("{project_name}", project) or None,
        "sqlfluff": sqlfluff,
        "extra_files": {".sqlfluff_lib/target.py": f'# Stand-in for dbt `target` when SQLFluff renders models with the jinja templater.\ncatalog = "{catalog}"\nschema = "{target_prefix}util"\nname = "prod"\n'},
    }
    if sf.get("derive_from_stl_query"):
        cfg["source_freshness_derive"] = {"usage_files": usage_files or ["usage.json", "clusters/*/usage.json"], "timestamp_columns": inc.get("timestamp_columns", [])}
    if inc.get("enabled"): cfg["incremental_detection"] = {"enabled": True, "timestamp_columns": inc.get("timestamp_columns", [])}
    if agn:
        v = cfg["vars"]; v["model_types"] = ["staging", "marts"]
        for k in ("intermediate_folder_name", "intermediate_prefixes", "raw_vault_folder_name", "raw_vault_prefixes", "business_vault_folder_name", "business_vault_prefixes"):
            v.pop(k, None)
        cfg["folder_structure"] = "modelling_agnostic"
    return cfg
