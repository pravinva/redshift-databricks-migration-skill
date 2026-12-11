---
name: redshift-databricks-migration
description: Run an autonomous, end-to-end Amazon Redshift → Databricks migration for any Redshift estate (one or many servers) - discover the estate from the catalog, build a dependency graph with datashares and BI/scheduler metadata, plan domain-based waves, trace column-level lineage, convert DDL, views, materialized views, procedures, UDFs and ETL scripts to Databricks SQL or to a dbt project in the customer's conventions, move the data into Unity Catalog, reconcile every object with the Lakebridge CLI, an exact cross-check and an in-database SHA-256/MD5 hash comparison, and produce the readiness package, inventory and reports. Also simulates an estate when there is no cluster to migrate.
---

# Redshift → dbt on Databricks: autonomous migration

The skill works on any Redshift database. Nothing in it assumes particular schemas, tables, keys or object counts.
- The **manifest** (`estate/manifest.json`) drives every phase. `discover.py` builds it from the live catalog.
- **Deterministic rules** (playbook v5, `references/playbook_v5.md`) convert what they cover. Anything they don't cover goes to
  a **review queue**, which you convert by hand to the same standard.
- **Reconciliation** proves the result object by object.

`$SK` = `~/.claude/skills/redshift-databricks-migration/scripts`. Work from `$MIG_DIR` (for example `~/migration-<customer>`).
Read `references/lakebridge.md` before Phase 7. `references/benchmark_run.md` has results of test runs on synthetic estates, as a benchmark, not a target.
The skill runs from any agent that reads `SKILL.md` (Claude Code, GitHub Copilot agent mode, Codex) or by hand: every step is a script, and the agent only orchestrates and stops at the gates.

## Source modes
- **live** (default): migrate an existing cluster. The source stays **read-only**: the skill only runs catalog queries, SELECT and UNLOAD.
  You need: the endpoint, a database user with read access to the schemas in scope and to `svv_table_info`/`stv_mv_info`, an IAM role
  attached to the cluster that can write the unload bucket, and the bucket itself.
- **multi-cluster**: several Redshift servers, optionally with Tableau / Control-M / Cognos metadata, a dependency-driven
  wave plan and Slack status updates. Read `references/multicluster.md`: every phase below runs per server through
  `run_cluster.sh <c> [--wave N|--upto N] -- <cmd>`, and the manifests merge into one estate, one wave plan and one dbt project.
- **simulate**: no cluster available. Build one from a Lakebridge Analyzer report with `scripts/simulate/` (provision, generate, load, teardown).
  Simulate only when the user asks for it.

## Approval gates: stop and ask the user
1. **Credentials.** The user writes `~/.migration_env` (`umask 077; cat > ~/.migration_env`, in a separate terminal if your agent's
   permission mode blocks it). It holds `DATABRICKS_HOST`, `DATABRICKS_TOKEN` and the AWS keys. Redshift credentials go in `$MIG_DIR/state.env`
   (mode 600: `REDSHIFT_HOST`, `RS_DB`, `RS_USER`, `RS_PASS`, `IAM_ROLE`, `BUCKET`). Never print either file.
2. **Network.** Lakebridge reads Redshift from serverless compute. Give the user the egress /32s (`$SK/egress_probe.md`) to add to the
   cluster's security group, or agree PrivateLink or VPC peering. Change a customer security group only with explicit approval.
3. **AWS or Databricks resources** you create: bucket, role, external location, catalog, connection, secret scope, jobs. Say what each one is and get an OK first.
4. **Scope.** Show the discovery summary (schemas, tables, rows, size, code objects, unsupported items) and confirm what is in scope before moving data. Never sample silently.
5. **Tool patches** (the Lakebridge DESCRIBE patch) and **teardown or deletes**: ask first.
6. **Waves** (multi-cluster): show the wave plan and the deprecation candidates before Phase 3; nothing is dropped without agreement.
   Slack posts (`slack_notify.py`) announce gates, but the approval itself comes from the user in the session.

## Setup
```bash
export MIG_DIR=~/migration-<name> SK=~/.claude/skills/redshift-databricks-migration/scripts
mkdir -p $MIG_DIR && cp $SK/../config.env.example $MIG_DIR/config.env      # fill in; set SRC_PREFIX= (empty) unless schemas share a prefix
uv venv ~/mig-venv && uv pip install --python ~/mig-venv/bin/python psycopg2-binary sqlglot requests pyyaml pexpect pytest openpyxl weasyprint
uv venv ~/dbt-venv && uv pip install --python ~/dbt-venv/bin/python "dbt-databricks>=1.9"   # dbt output only; separate venv
cd $MIG_DIR && source $SK/env.sh
```

## Phases (cwd = `$MIG_DIR`; check each printed summary and fix problems before going on)
| # | Phase | Command | Done when |
|---|---|---|---|
| 1 | Discover | `python $SK/discover.py [--schemas a,b] [--include RE] [--exclude RE] [--sql-dir <repo>]` | Manifest and `estate/discovery.json` written; user confirms scope and the unsupported list |
| 2 | Convert | `python $SK/convert_v5.py` | 0 sqlglot failures, empty `gate_fail`, review queue worked down to empty (see below) |
| 2b | Rule tests | `pytest -q $SK/tests/test_v5_rules.py` | Passes on both engines, including tests you added for new rules |
| 2c | dbt scaffold (dbt output) | `python $SK/dbt_scaffold.py [--conventions dbt_conventions.yml]` then `cd dbt/<name> && dbt deps && dbt parse --profiles-dir .` | Parses with 0 errors and 0 deprecations; one model per view, MV and CTAS |
| 2d | dbt job (dbt output) | `python $SK/dbt_job.py create` (after approval) | Job exists; project uploaded as workspace files |
| 3 | Target setup | create catalog, `$UTIL_SCHEMA`, volume `staging` (or an external location on the bucket), and run `sql/ddl/_util/*.sql` | Exists |
| 4 | Unload | `python $SK/phase4_unload.py` (`UNLOAD_EXTERNAL=1` for large estates) | Every table unloaded |
| 5 | Load | `python $SK/phase5_load.py` | 0 mismatches between manifest rows, inserted rows and target count |
| 5a | EXPLAIN validation | `python $SK/explain_check.py` (self-test: `--selftest <catalog.schema.table>`) | 0 FAIL in `sql/explain_report.json`. Every converted statement compiled and planned on the warehouse, nothing executed. DEFERRED = references an object another converted file creates, validated by the build. A missing object nothing creates is a FAIL. Catches syntax, unresolved tables/columns/functions, argument counts and visible type errors; not semantics or data-dependent errors |
| 6 | Code objects | raw SQL: `python $SK/phase_etl.py tgt` · dbt: `dbt build` + `dbt run-operation deploy_procedures` + `run_procedure_calls`, or `python $SK/dbt_job.py run` | Every view, MV, UDF and procedure created in dependency order; `etl_calls/<schema>.sql` CALLs run |
| 7 | Lakebridge | see below | Every object OK, 0 exceptions |
| 8 | Cross-check | `python $SK/reconcile_exact.py recon_exact.json` · `python $SK/schema_check.py schema_check.json` | All PASS; 0 type mismatches |
| 8b | Column recon | `run_cluster.sh <c> -- python $SK/reconcile_columns.py` per server, then `python $SK/reconcile_columns.py --merge` | Every object PASS/WARN; any FAIL has a row-level diff (keyed, or row hashes) and is explained. Watch: Redshift compares VARCHAR ignoring trailing blanks, so COUNT(DISTINCT) differs on columns that keep trailing blanks while every row is identical |
| 9 | Report | `python $SK/report/inventory.py $MIG_DIR out/` plus write-ups (see Reports) | Uploaded and linked |

For large estates, run Phases 4–8 per schema (each script takes `schema.table` filters) and run independent schemas in parallel.
In live mode, freeze ETL on the source during the copy window (or record the snapshot time) so row counts stay comparable.

### dbt output
Use this when the customer wants dbt instead of raw SQL. The conversion rules are identical; `dbt_scaffold.py` packages their output:
- **Sources and models.** Base tables are declared as `sources`. Each view, MV and CTAS becomes a model that builds the **same object name in the same
  schema** (`alias` + `schema` config, and a `generate_schema_name` override). Lakebridge, the cross-check and the schema check therefore run unchanged against dbt output.
- **References.** Redshift references become `{{ source() }}`/`{{ ref() }}`. Layers come from lineage: staging (one source, a view), intermediate (used by other
  models), marts (the rest).
- **Customer conventions.** Encode naming, layering, materialization and package choices in `dbt_conventions.yml`.
- **Tests.** Keys become `unique`/`not_null` tests, and composite keys use `dbt_utils.unique_combination_of_columns`.
- **Procedures, UDFs and scripts.** Procedures become macros run with `dbt run-operation`. UDFs are created `on-run-start`. DML scripts become macros flagged for remodelling as incremental models.
- **Timestamps.** Keep the R10 expression for GETDATE/SYSDATE. `{{ dbt.current_timestamp() }}` returns a session-time-zone TIMESTAMP on Databricks, which changes results.
- **Metadata listing.** The scaffold overrides `get_uc_tables` to read the catalog's own `information_schema`. The adapter default
  (`system.information_schema`) took 170–255 s per schema on a busy test workspace and hit UC rate limits.
- **Dry run.** Use `--vars '{schema_suffix: _dbt}'` to build into side-by-side schemas, then compare with an existing raw-SQL migration.
- **Fix loop.** Edit the model in `dbt/<name>/models/...`, run `dbt build --select <model>`, then reconcile again.
- **Report.** Add `python $SK/dbt_results.py dbt/<name> dbt_results.json` (models and tests by status, test pass rate, failures, slowest nodes).
- **Profiles.** Local runs use the generated `profiles.yml` (token from the environment; `?o=<workspace id>` on the HTTP path for unified hosts). The job's dbt task
  generates its own profile from the warehouse, so no token goes into the project.

### Review queue: how anything the rules don't cover gets migrated
`convert_v5.py` writes anything the rules can't convert (procedures with loops, cursors, dynamic SQL or exception blocks, COPY or UNLOAD inside
scripts, Python UDFs, unparseable SQL) to `sql/review/<path>` with the reason. It also lists `unverified_functions` (functions sqlglot passed
through unmapped). For each item:
1. Convert it by hand to Databricks SQL, keeping the playbook semantics (time zones, LISTAGG, DATEDIFF and the rest). Write the result to `sql/<path>`.
2. If you find a construct that will recur, add a rule to `convert_v5.py` and a both-engine test in `tests/test_v5_rules.py` instead of fixing it by hand each time.
3. Add `<path>` to `sql/review/resolved.json` and re-run the converter. Resolved files are kept, and the gate still applies to everything else.
Execution (Phase 6) and reconciliation (Phases 7–8) verify hand conversions the same way as rule-based ones. Procedures have no output to compare,
so validate them with a CALL harness: ask the user for representative CALLs and compare the tables each procedure writes.

### Phase 7: Lakebridge reconcile, unattended
```bash
bash $SK/lakebridge_setup.sh && source lakebridge_wheel.env     # lakebox fixes, org-id header, DESCRIBE patch (approved), wheel
python $SK/uc_connection.py create                              # secret scope + UC connection for remote_query()
python $SK/lb_driver.py configure-reconcile <src_schema> <tgt_schema>   # pexpect; aborts on any unknown prompt
REPORT_TYPE=data python $SK/lb_config.py                        # per-app folders: keyed -> data, keyless -> <app>__row (row report)
WHEEL=$WHEEL python $SK/lb_fanout_job.py run                    # for_each over all folders on serverless
python $SK/lb_results.py lb_results.json
```
Join keys come from primary or unique constraints, or from a uniqueness probe at discovery. Edit `key`/`keys` in the manifest when the user
knows better. Large keyed tables get `jdbc_reader_options` partitioning. Re-run failures only by passing `DONE_FILE` to `lb_config.py`.

## Refit to a customer's dbt conventions (after the migration; no data moves)
1. `python $SK/refit_keys.py --src dbt/<old> --out refit/composite_keys.json [--extra schema.table=col,...]`: composite keys from GROUP BY, proven on the data.
2. `python $SK/dbt_refit.py --src dbt/<old> --out dbt/<repo> --conventions refit/conventions.yml --columns refit/uc_columns.json --keys refit/composite_keys.json`
   (`references/conventions_example.yml` is a worked example: Data Vault layout, stg_/bre_/dim_/fct_, schemas, packages, .sqlfluff).
3. `dbt deps && dbt parse`, then `sqlfluff fix -p N models/`, `python $SK/sqlfluff_postfix.py dbt/<repo>` (re-attaches noqa RF02 to WITHIN GROUP lines) and `sqlfluff lint models/` (keep ST06 off: it reorders columns).
4. `dbt build --target staging` (separate catalog; dbt_project_evaluator runs inside the build, `exclude_packages: [elementary]`).
5. `python $SK/refit_equivalence.py --map refit/name_map.json --prod-catalog <c> --staging-catalog <c_staging>`: every rebuilt object identical to the reconciled one.
6. `python $SK/refit_validate.py ...` writes refit/validation.json; `python $SK/tableau_refit.py ...` rewrites .tds for objects that move; rebuild the reports.
Known: sqlglot 28.5 duplicates the LISTAGG separator and SQLFluff 3.4 crashes on upper-case DIV; dbt_refit.py corrects both.

## Customer dbt conventions at scaffold time
`python $SK/dbt_scaffold.py --conventions $SK/dbt_conventions_datavault.yml --application <name>` (or `dbt_conventions_gate1.yml` for staging + marts only) scaffolds the standard project, then refits it
(conventions.py resolves the YAML for dbt_refit.py): Data Vault folders, prefixes, schemas, import CTEs, PK tests (GROUP BY / join-input /
procedure-DELETE keys), usage-derived source freshness, incremental stage models for change-tracking columns. Then `sqlfluff fix` and
`bash $SK/lint_dbt.sh dbt/<repo>` (SQLFluff, parse, dbt_project_evaluator, docs, flake8); `python $SK/dbt_docs_upload.py dbt/<repo>/target <ws folder>`.
Test estate with Guidewire ClaimCenter names: `python $SK/simulate/gen_estate.py --domain insurance --servers 3 --out DIR`
(load without S3: `simulate/load_estate_direct.py`).

## Multi-cluster scripts
`merge_manifests.py` (per-server manifests -> one, `source_cluster` everywhere) · `usage.py` (query history -> usage per object) ·
`ingest_metadata.py` (Tableau/Control-M/Cognos -> nodes, edges, CALL harness, discovery summary) · `build_dep_graph.py`
(graph, SCCs, value levers, waves, `graph/dep_graph.html`) · `wave_manifest.py` (per-wave manifests, Lakebridge folders, selectors) ·
`merge_converted.py` (per-server SQL -> one dbt project) · `explain_check.py` (EXPLAIN every converted statement; run per server after the load, `run_wave.sh` step 5a) · `slack_notify.py` · `run_cluster.sh` / `cluster_env.sh`.
Simulate: `simulate/split_estate.py`, `phase1_provision.sh <c>`, `phase2_load_estate.py`, `gen_tableau_metadata.py`,
`gen_controlm_metadata.py`, `gen_cognos_inventory.py`, `run_workload.py`, `phase9_teardown.sh <c>... | --shared`.

## Multi-server readiness package (Gate 1): domain waves, sample proof, footprint
For a first funding gate ("Gate 1"): discover every server, plan the waves by business domain, prove the conversion on a sample, and hand over one package.
1. **Topology.** `metadata/domains.json`: servers (`label`, `database`, `role`: `hub` | `domain` | `user_area`), `domain_waves` and `apps` (schema -> server, domain, wave).
   For a simulation, `simulate/gen_gate1.py <dir> [--topology simulate/example_topology.json]` writes it with the estate, datashares and feeds;
   `simulate/create_datashares.py` creates the datashares between simulated servers.
2. **Graph and waves.** `merge_manifests.py`, `ingest_metadata.py`, `ingest_datashares.py --discovered`, then
   `build_dep_graph.py --domain-waves metadata/domains.json`. Waves follow the domains; dependencies are never moved to a later wave, forward
   dependencies are reported as bridges (interim feeds). UDFs and procedures are never deprecation candidates.
3. **Sample.** `sample_manifest.py --cluster <server> --wave N` picks a dependency-closed sample (procedures, views, UDFs and the tables they read),
   then the normal phases run on `waves/s2/` with the modelling-agnostic conventions (`dbt_conventions_gate1.yml`).
4. **Footprint.** `footprint.py --catalog <c> [--catalog ...]` maps what already exists on Databricks (dbt-built, ingestion-tool tables, hand-built) and its overlap with Redshift.
   Scan only named catalogs: a whole metastore can take hours.
5. **Package.** `report/gate1_animation.py out/gate1_animation.html`, then
   `report/gate1_package.py out --customer <name> --gate-date YYYY-MM-DD [--register register.json]`: one HTML workbook (overview, topology, inventory,
   graph, waves, complexity and value, conversion and reconciliation proof, datashares, column lineage, hash comparison, footprint, cost inputs, decision
   and risk registers) plus `estate_inventory.xlsx` and `cost_model_inputs.xlsx`. Edit the registers in a copy of `report/readiness_register.example.json`.

## Column-level lineage (no data read)
`python $SK/column_lineage.py` parses every discovered view, CTAS, PL/pgSQL procedure body and UDF with sqlglot, and writes `lineage/column_lineage.json`:
column-to-column edges typed `direct`, `derived`, `aggregate`, `filter` (WHERE/JOIN/GROUP BY), `datashare` (a read through `<share>_db.schema.table`
resolved to the producer server), `feed` (table feed without a share, matched by column name) and `dbt` (into the model that replaces the object, from
`dbt/_refit/name_map.json`). `python $SK/report/column_lineage_html.py` builds the explorer. Dynamic SQL (`EXECUTE`) and SQL outside Redshift are not traced
unless the scripts are supplied (`--sql-dir`).

## Hash comparison (in-database; only hashes leave each engine)
`run_cluster.sh <c> [--wave N] -- python $SK/reconcile_hash.py recon/hash.json [--pair rs_schema.obj=catalog.schema.table[@key] ...] --algo sha256 --write-table`
- Each engine renders every column as the same canonical text (NULL marker, decimals as plain DECIMAL(38,10) text, doubles to 12 places, timestamps as
  UTC wall clock to the microsecond without any session time zone, booleans as true/false, strings untouched) and hashes each row itself
  (Redshift `SHA2(x, 256)` / Databricks `sha2(x, 256)`, or MD5). Only counts and hashes come back.
- A mismatch narrows down: table fingerprint -> 256 key-hash groups -> rows -> columns. Each differing column is re-hashed under relaxed rules to name
  the cause (`trailing_blanks`, `empty_vs_null`, `letter_case`, `float_precision`, `timestamp_precision`); anything left is `value_difference`.
  Verdicts: PASS, EXPLAINED (format-only differences), FAIL (real differences, missing or extra rows).
- Prove it can fail first: `simulate/seed_recon_defects.py <tgt_schema.table>` copies a migrated table with 8 planted defects; all 8 must be found and
  named, and the untouched table must PASS. Results land in `<CATALOG>.<RECON_SCHEMA>.hash_recon_results`.
- Known traps the canonical rules avoid: `date_format()` on TIMESTAMP_NTZ goes through the session time zone (DST-gap times move an hour);
  `CAST(decimal AS STRING)` gives `0E-12` for zero; rounding doubles to 9 places hides 1e-10 differences. Doubles above ~1e15 compare to 15 digits only.
- `report/poc_recon_report.py` writes a standalone page for datashares, lineage and hashing; `gate1_package.py` includes the same tabs.

## Delivering through CI to dbt Cloud, instead of a Databricks job
Some customers deploy dbt through their own pipeline (for example Jenkins) to dbt Cloud, which then runs the project against a Databricks SQL
warehouse through its own connection; no Databricks job runs dbt in production (Databricks jobs are still used during the migration, for Lakebridge).
Everything up to the finished, reconciled dbt project is unchanged. Use this instead of `dbt_job.py` / Phase 2d:
1. Copy `deploy.yml.example` to `$MIG_DIR/deploy.yml` and fill in `repo` (provider, clone URL, project/slug, `base_branch`, `keep_from_template`),
   `dbt_cloud` (account/project/environment ids) and, for documentation only, `ci` and `scheduler`.
2. `python $SK/dbt_cloud_job.py generate --project dbt/<name> [--wave N] [--format jobs-as-code|terraform]` writes the job definition into the
   project (`dbt_cloud/jobs.yml` or `.tf`), one job per wave, with every trigger (`github_webhook`, `schedule`, `on_merge`) off: the customer's
   scheduler starts the job through the API, the same way it would have called a Databricks job.
3. `python $SK/git_pr.py --project dbt/<name> --branch migration/wave-N --title "..." [--template <repo>] [--dry-run]` clones the repository,
   creates or reuses the feature branch (never the base branch, never a force-push), copies in the project, and opens the pull request on
   Bitbucket Server, Bitbucket Cloud or GitHub. Files matching `repo.keep_from_template` (the customer's `Jenkinsfile`, `.sqlfluff`, pre-commit
   config) are never overwritten; `--template` seeds a repository that has no dbt project yet. Credentials: `BITBUCKET_TOKEN` / `GITHUB_TOKEN`,
   environment only. Always `--dry-run` first on a new config.
4. The customer's CI runs its own checks on the pull request; a passing pipeline is the merge gate. After merge, dbt Cloud deploys from the base
   branch; nothing is pushed there directly.
5. To test a run, or to pull results back for the report: `dbt_cloud_job.py find --name <job>`, `trigger --job-id N [--wait]`,
   `status --run-id N`, `artifacts --run-id N --path run_results.json` (then `dbt_results.py` on the downloaded file, same as a local run).
   `DBT_CLOUD_TOKEN` (a service token), environment only.
6. `report/examples/dbt_cloud_flow.py <out.html>` writes the branded deployment-flow diagram for this path (same style as `arch_v2.py`): the
   lakebox steps, the pull request and CI, the dbt Cloud job, and the Databricks target, with the "no Databricks job runs dbt" point called out.

## Reports
- With dbt output, include `dbt_results.json` (models succeeded and failed, test pass rate) and link the dbt job.
- `report/inventory.py`: generic inventory of every Redshift object and its Databricks equivalent (HTML, XLSX, CSV, SQL package) from the manifest and result files.
- `report/examples/`: example activity report (PDF) and reference architecture (HTML) generators. Reuse their layout and
  branding (DM Sans; navy `#1B3139`, lava `#FF3621`, oat `#F9F7F4`; straight orthogonal arrows ending on box edges; numbered flow badges) and
  write the text from this run's results. Never carry over run-2 numbers.
- Upload with `databricks workspace import <path> --file <f> --format RAW --overwrite`. Links: `https://<host>/?o=<workspace_id>#workspace<path>`.
- Writing style the user confirmed: active voice, the tone of a Databricks solutions architect, plain labels with no slogan-style language, and an intro that states the problem and then the solution. Never call our agent "Devin"; Devin can appear only as an external comparison.

## Definition of done
Every object in scope ends up in one of two states:
- **Migrated and verified:** Lakebridge OK, cross-check PASS, and schema check clean.
- **Listed as excluded:** with the reason and the user's agreement.

Also:
- The review queue is empty and the rule tests pass.
- AWS and Databricks resources created only for the migration are removed after approval, and each removal is verified.
- Report failed or skipped steps with their output. Never round them up to a pass.
- Save new rules and defects where your team keeps runbook learnings (agent memory, or a notes file next to `$MIG_DIR`).
