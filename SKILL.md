---
name: redshift-databricks-migration
description: Run an autonomous, end-to-end Amazon Redshift → Databricks migration from a lakebox for any Redshift cluster - discover the estate from the catalog, convert DDL, views, materialized views, procedures, UDFs and ETL scripts to Databricks SQL or to a dbt project (dbt-databricks) with a Databricks job that runs it, move the data into Unity Catalog, reconcile every object with the Lakebridge CLI (serverless jobs) plus an independent cross-check, and produce the report, reference architecture and object inventory. Also simulates an estate from a Lakebridge Analyzer report when there is no cluster to migrate.
---

# Redshift → Databricks autonomous migration

The skill works on any Redshift database. Nothing in it assumes particular schemas, tables, keys or object counts.
- The **manifest** (`estate/manifest.json`) drives every phase. `discover.py` builds it from the live catalog.
- **Deterministic rules** (playbook v5, `references/playbook_v5.md`) convert what they cover. Anything they don't cover goes to
  a **review queue**, which you convert by hand to the same standard.
- **Reconciliation** proves the result object by object.

`$SK` = `~/.claude/skills/redshift-databricks-migration/scripts`. Work from `$MIG_DIR` (for example `~/migration-<customer>`).
This skill runs in a **lakebox** (a Databricks-hosted sandbox) orchestrated by **Omnigent**; the agent plans, acts, checks and fixes its own errors, and the user approves the gates below.
Read `references/lakebridge.md` before Phase 7. `references/benchmark_run.md` has the results of the one full run so far (a simulated estate) as a benchmark, not a target.

## Source modes
- **live** (default): migrate an existing cluster. The source stays **read-only**: the skill only runs catalog queries, SELECT and UNLOAD.
  You need: the endpoint, a database user with read access to the schemas in scope and to `svv_table_info`/`stv_mv_info`, an IAM role
  attached to the cluster that can write the unload bucket, and the bucket itself.
- **simulate**: no cluster available. Build one from a Lakebridge Analyzer report with `scripts/simulate/` (provision, generate, load, teardown).
  Simulate only when the user asks for it.

## Approval gates: stop and ask the user
1. **Credentials.** The user writes `~/.migration_env` (`umask 077; cat > ~/.migration_env`, in an Omnigent terminal if the
   auto-mode classifier blocks you). It holds `DATABRICKS_HOST`, `DATABRICKS_TOKEN` and the AWS keys. Redshift credentials go in `$MIG_DIR/state.env`
   (mode 600: `REDSHIFT_HOST`, `RS_DB`, `RS_USER`, `RS_PASS`, `IAM_ROLE`, `BUCKET`). Never print either file.
2. **Network.** Lakebridge reads Redshift from serverless compute. Give the user the egress /32s (`$SK/egress_probe.md`) to add to the
   cluster's security group, or agree PrivateLink or VPC peering. Change a customer security group only with explicit approval.
3. **AWS or Databricks resources** you create: bucket, role, external location, catalog, connection, secret scope, jobs. Say what each one is and get an OK first.
4. **Scope.** Show the discovery summary (schemas, tables, rows, size, code objects, unsupported items) and confirm what is in scope before moving data. Never sample silently.
5. **Tool patches** (the Lakebridge DESCRIBE patch) and **teardown or deletes**: ask first.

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
| 6 | Code objects | raw SQL: `python $SK/phase_etl.py tgt` · dbt: `dbt build` + `dbt run-operation deploy_procedures` + `run_procedure_calls`, or `python $SK/dbt_job.py run` | Every view, MV, UDF and procedure created in dependency order; `etl_calls/<schema>.sql` CALLs run |
| 7 | Lakebridge | see below | Every object OK, 0 exceptions |
| 8 | Cross-check | `python $SK/reconcile_exact.py recon_exact.json` · `python $SK/schema_check.py schema_check.json` | All PASS; 0 type mismatches |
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
  (`system.information_schema`) took 170–255 s per schema on a large metastore and hit UC rate limits.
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

## Reports
- With dbt output, include `dbt_results.json` (models succeeded and failed, test pass rate) and link the dbt job.
- `report/inventory.py`: generic inventory of every Redshift object and its Databricks equivalent (HTML, XLSX, CSV, SQL package) from the manifest and result files.
- `report/examples/`: run-2 activity report (PDF) and reference architecture (HTML) generators. Reuse their layout and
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
- Save new rules and defects to Omnigent memory `/projects/autonomous-migration/redshift-runbook-learnings`.
