# Redshift → dbt on Databricks: migration skill

An agent skill that runs an autonomous, end-to-end migration from **Amazon Redshift** to **dbt on Databricks**: Redshift SQL becomes a dbt project (dbt-databricks) in your conventions, run by a Databricks job (or delivered through your own CI to dbt Cloud, with no Databricks job in production), with the data in Unity Catalog. It works on any Redshift estate, from one database to many servers connected by datashares. It discovers the estate from the catalog, plans the migration in domain-based waves, traces column-level lineage, converts the SQL into a dbt project in your conventions (or plain Databricks SQL if you prefer), moves the data into Unity Catalog, and then proves the result matches the source, object by object, with Lakebridge, an exact cross-check and an in-database hash comparison.

It is designed to run inside a **lakebox**, a Databricks-hosted sandbox, but any Linux machine that can reach Redshift and the workspace works. The agent drives the whole lifecycle against live systems: it reads the source, converts, moves data, reconciles, reports and tears down. Every step is a script; the agent plans each phase, runs the scripts (AWS CLI, `psycopg2`, the Databricks CLI and APIs, `sqlglot`, dbt, the Lakebridge CLI), checks the result, fixes its own errors and stops for approval at each gate.

It follows the [Agent Skills](https://docs.claude.com/en/docs/claude-code/skills) layout (`SKILL.md` plus supporting files), so you can load it into Claude Code, GitHub Copilot agent mode, Codex or any agent that reads `SKILL.md`. The scripts also work standalone.

## What it does

| Area | What the skill provides |
|---|---|
| **Discovery** | Reads the live Redshift catalog and builds a manifest (schemas, tables, rows, keys, code objects, unsupported items, datashares, query usage) that drives every later phase. Several servers merge into one estate. |
| **Dependency graph and waves** | One graph of lineage, query usage, datashares, scheduler order (Control-M) and BI references (Tableau, Cognos). Plans waves by business domain or by size, reports forward dependencies as interim feeds, scores value levers and lists deprecation candidates. |
| **Column-level lineage** | Parses Redshift's own view, CTAS, procedure and UDF definitions into column-to-column dependencies (direct, derived, aggregate, filter), across datashares, and on into the dbt models. Interactive explorer. No data read. |
| **Conversion** | A tested rule playbook (v5, 30 rule families on top of `sqlglot`) converts DDL, views, materialized views, CTAS, procedures, UDFs and ETL scripts to Databricks SQL. A quality gate checks that every counted Redshift construct matched a rule. Anything the rules can't convert goes to a review queue. |
| **dbt output** | Packages the converted SQL as a `dbt-databricks` project (sources, models, tests, macros) and creates a Databricks job that runs it. Models keep the original schema and table names, so reconciliation applies unchanged. |
| **CI / dbt Cloud delivery** | For customers who deploy dbt through their own CI (for example Jenkins) to dbt Cloud: generates a dbt Cloud job definition as code and opens a pull request in the customer's repository instead of creating a Databricks job, leaving the customer's own `Jenkinsfile` and lint config untouched. |
| **Data movement** | `UNLOAD` to Parquet, relay through a Unity Catalog volume, `COPY INTO` Delta tables. |
| **Reconciliation** | Installs and drives the **Lakebridge CLI** unattended, running reconcile as serverless jobs (one `for_each` fan-out). An independent exact reconciler, a schema/type check and column statistics run alongside it. |
| **Hash comparison** | Each engine hashes its own rows (SHA-256 or MD5) over the same canonical text; only counts and hashes leave either system. Differences are narrowed to rows and columns and named as format-only (trailing blanks, empty vs NULL, case, float digits, sub-millisecond) or real. Proven against a table with planted defects. |
| **dbt conventions** | Refits the dbt project to a customer's standard from a YAML file: Data Vault or staging + marts layout, prefixes, schemas, import CTEs, key tests, incremental models, SQLFluff and dbt_project_evaluator. |
| **Readiness package** | One HTML workbook for a funding gate (topology, inventory, graph, waves, complexity and value, conversion and reconciliation proof, datashares, lineage, hashing, existing Databricks footprint, cost inputs, decision and risk registers) plus XLSX inventory and cost-model inputs. |
| **Reporting** | Generators for an object inventory, an activity report (PDF) and a reference architecture (HTML), plus an example interactive reconciliation report. |
| **Simulation** | Builds a synthetic Redshift estate (one server from a Lakebridge Analyzer report, or many servers from a topology file with datashares, Tableau, Control-M and Cognos metadata) when you have no cluster to migrate. |

## Repository layout

```
.
├── SKILL.md                  # Agent instructions: phases, approval gates, definition of done
├── config.env.example        # Copy to $MIG_DIR/config.env and fill in
├── references/
│   ├── playbook_v5.md        # Conversion rules (Redshift semantics vs Databricks)
│   ├── lakebridge.md         # Running Lakebridge reconcile unattended, known issues
│   ├── environment.md        # Environment notes (lakebox, workspace, AWS)
│   └── benchmark_run.md      # Results of one full run, as a benchmark
├── docs/
│   ├── example_reconciliation_report.html   # Example report (synthetic data), open in a browser
│   └── example_reconciliation_report.png    # Screenshot used in this README
└── scripts/
    ├── discover.py           # Phase 1: catalog → manifest
    ├── convert_v5.py         # Phase 2: convert + quality gate + review queue
    ├── tests/                # Rule tests (run on both engines)
    ├── dbt_scaffold.py       # Phase 2c: dbt project generator
    ├── dbt_job.py            # Phase 2d: create/run the Databricks dbt job
    ├── dbt_cloud_job.py      # alternative to dbt_job.py: dbt Cloud job as code, run it, pull results
    ├── git_pr.py             # deliver the project as a branch + pull request instead of a Databricks job
    ├── deploy.yml.example    # config for dbt_cloud_job.py / git_pr.py (repo, CI, scheduler, dbt Cloud)
    ├── dbt_results.py        # dbt run summary for the report
    ├── phase4_unload.py      # Phase 4: Redshift → S3 Parquet
    ├── phase5_load.py        # Phase 5: Parquet → Delta via UC volume
    ├── phase_etl.py          # Phase 6: create views, MVs, UDFs, procedures
    ├── lakebridge_setup.sh   # Phase 7: install Lakebridge, apply workarounds
    ├── lakebridge_describe_patch.diff
    ├── lb_driver.py · lb_config.py · lb_fanout_job.py · lb_results.py
    ├── uc_connection.py      # Secret scope + Unity Catalog connection
    ├── reconcile_exact.py    # Phase 8: independent row-level cross-check
    ├── schema_check.py       # Phase 8: column type check
    ├── reconcile_columns.py  # Phase 8b: column statistics on both engines
    ├── reconcile_hash.py     # Phase 8c: in-database SHA-256 / MD5 hash comparison
    ├── merge_manifests.py · ingest_metadata.py · ingest_datashares.py · usage.py   # multi-server estate
    ├── build_dep_graph.py    # graph, value levers, waves (size- or domain-based)
    ├── column_lineage.py     # column-level lineage from Redshift's own SQL
    ├── sample_manifest.py    # dependency-closed conversion sample
    ├── footprint.py          # what already exists on Databricks
    ├── conventions.py · dbt_refit.py · dbt_conventions_*.yml   # customer dbt conventions
    ├── report/               # inventory, readiness package, lineage explorer, POC page, example generators
    └── simulate/             # Optional: synthetic estates (example_topology.json), datashares, metadata, planted defects
```

## Where it runs

| Component | Role |
|---|---|
| **Agent** | Claude Code, GitHub Copilot agent mode, Codex, or Omnigent orchestrating one of them. It reads `SKILL.md`, runs the scripts and stops at the approval gates. |
| **Lakebox** | The Databricks-hosted sandbox the agent works in (Python 3.12, `uv`, `sqlglot`, `psycopg2`). It has no `ensurepip`, so `lakebridge_setup.sh` shims `python -m venv` to `uv`. |
| **Databricks workspace** | Unity Catalog, serverless jobs and a SQL warehouse. The agent works under the workspace identity and governance. |
| **AWS** | The Redshift source, the unload bucket and the IAM role. |

The scripts are plain Python and shell, so they also run from any machine with the same prerequisites, but the lakebox workarounds (`lakebridge_setup.sh`, `_orgid_header.py`, `env.sh`) are written for the lakebox environment.

## Prerequisites

- A Databricks workspace with Unity Catalog, a SQL warehouse, and serverless jobs, and a lakebox or Linux machine to run the agent in.
- AWS access to the Redshift cluster, an S3 bucket for unloads, and an IAM role on the cluster that can write to it.
- A Redshift database user with read access to the schemas in scope and to `svv_table_info` / `stv_mv_info`.
- Python 3.12 and [`uv`](https://github.com/astral-sh/uv).
- The Databricks CLI, and the AWS CLI for the unload bucket and (in simulate mode) provisioning.

## Install

Clone it into your agent's skills directory:

```bash
git clone https://github.com/pravinva/redshift-databricks-migration-skill.git \
  ~/.claude/skills/redshift-databricks-migration
```

`SKILL.md` refers to the scripts as `$SK`, which is `~/.claude/skills/redshift-databricks-migration/scripts`. If you install somewhere else, set `SK` accordingly.

## Use it with GitHub Copilot or another agent

Open the machine that runs the skill (a lakebox over VS Code Remote-SSH, or a VM inside your network) and point the agent at `SKILL.md` as its instructions (for Copilot, reference it from `.github/copilot-instructions.md`). The agent needs a terminal on that machine; the scripts need network access to Redshift (port 5439) and the workspace (HTTPS). Python packages can come from a PyPI mirror (`UV_INDEX_URL` / `PIP_INDEX_URL`).

## Use it in Omnigent

These steps run the skill from an Omnigent session on a lakebox. The Omnigent commands are the CLI's documented entry points; run `omnigent --help` and `omnigent <command> --help` for the options in your version.

1. **Get Omnigent and sign in.** Install Omnigent, run `omnigent setup` once, then authenticate with your Omnigent server:
   ```bash
   omnigent login <omnigent-server-url>
   ```
   For a Databricks-hosted server this opens a browser sign-in to the workspace.

2. **Put the skill on the machine where the agent runs.** The agent works on the lakebox, so install the skill there, not just on your laptop:
   ```bash
   git clone https://github.com/pravinva/redshift-databricks-migration-skill.git \
     ~/.claude/skills/redshift-databricks-migration
   ```
   The Claude Code harness loads skills from `~/.claude/skills/`. If you use a different harness, copy the skill to the location that harness reads.

3. **Make sure the lakebox is a registered host.** The lakebox must be registered with your Omnigent server so sessions can run on it:
   ```bash
   omnigent host <omnigent-server-url> --background
   ```

4. **Start a session on the lakebox.** From the lakebox, launch the Claude harness against your server:
   ```bash
   omnigent claude --server <omnigent-server-url>
   ```
   Or start a one-shot session with a first prompt:
   ```bash
   omnigent run --harness claude --server <omnigent-server-url> \
     -p "Use the redshift-databricks-migration skill to migrate <cluster> to Databricks"
   ```

5. **Tell the agent what to migrate.** Give it the Redshift endpoint, the schemas in scope, the target catalog, and whether you want raw Databricks SQL or dbt output. For example:
   > Use the redshift-databricks-migration skill. Source: Redshift cluster `<endpoint>`, database `<db>`, schemas `<a,b>`. Target catalog `<catalog>`. Deliver the result as a dbt project and job. Stop at each approval gate.

   With no cluster to migrate, ask it to run in simulate mode from a Lakebridge Analyzer report.

6. **Write your credentials in an Omnigent terminal.** When the agent reaches the credentials gate, create the two files yourself in a terminal resource of the session. The agent never writes or prints them:
   ```bash
   umask 077; cat > ~/.migration_env     # DATABRICKS_HOST, DATABRICKS_TOKEN, AWS keys
   ```
   Redshift credentials go in `$MIG_DIR/state.env` (`REDSHIFT_HOST`, `RS_DB`, `RS_USER`, `RS_PASS`, `IAM_ROLE`, `BUCKET`), also mode 600.

7. **Approve the gates as the agent reaches them.** It stops and asks before it uses credentials, changes network access (it gives you the serverless egress `/32` addresses to allow), creates AWS or Databricks resources, moves data (after you confirm scope), applies the Lakebridge `DESCRIBE` patch, or deletes anything.

8. **Resume if the session ends.** Long runs can span sessions. Pick up where you left off:
   ```bash
   omnigent claude --resume            # interactive picker
   omnigent claude --resume <conv_id>  # a specific conversation
   ```

9. **Review the outputs and save the learnings.** The agent produces the inventory, activity report and reference architecture, and writes new rules and defects to the session's memory so the next run starts with them.

## Quick start

```bash
export MIG_DIR=~/migration-<name> SK=~/.claude/skills/redshift-databricks-migration/scripts
mkdir -p $MIG_DIR && cp $SK/../config.env.example $MIG_DIR/config.env   # fill in

uv venv ~/mig-venv && uv pip install --python ~/mig-venv/bin/python \
  psycopg2-binary sqlglot requests pyyaml pexpect pytest openpyxl weasyprint
uv venv ~/dbt-venv && uv pip install --python ~/dbt-venv/bin/python "dbt-databricks>=1.9"   # dbt output only

cd $MIG_DIR && source $SK/env.sh
python $SK/discover.py          # Phase 1: discover the estate and write the manifest
python $SK/convert_v5.py        # Phase 2: convert, then check the gate and review queue
pytest -q $SK/tests/test_v5_rules.py
```

Credentials never go in this repo or in `config.env`. Put them in `~/.migration_env` (`DATABRICKS_HOST`, `DATABRICKS_TOKEN`, AWS keys) and `$MIG_DIR/state.env` (Redshift connection), both mode 600.

## The phases

| # | Phase | Command | Done when |
|---|---|---|---|
| 1 | Discover | `discover.py` | Manifest written; scope confirmed |
| 2 | Convert | `convert_v5.py` | 0 parse failures, gate clean, review queue empty |
| 2b | Rule tests | `pytest tests/test_v5_rules.py` | Pass on both engines |
| 2c–2d | dbt (optional) | `dbt_scaffold.py`, `dbt_job.py create` | Project parses; job exists |
| 3 | Target setup | catalog, util schema, volume, UDFs | Exists |
| 4 | Unload | `phase4_unload.py` | Every table unloaded |
| 5 | Load | `phase5_load.py` | 0 row-count mismatches |
| 6 | Code objects | `phase_etl.py tgt` or `dbt build` | All views, UDFs, procedures created |
| 7 | Lakebridge | `lakebridge_setup.sh`, `lb_*.py` | Every object OK |
| 8 | Cross-check | `reconcile_exact.py`, `schema_check.py` | All PASS |
| 8b | Column recon | `reconcile_columns.py` | No unexplained FAIL |
| 8c | Hash comparison | `reconcile_hash.py --algo sha256` | PASS or EXPLAINED; planted-defect test finds all 8 |
| – | Multi-server planning | `merge_manifests.py`, `ingest_*.py`, `build_dep_graph.py --domain-waves`, `column_lineage.py` | Waves approved; lineage parsed |
| 9 | Report | `report/inventory.py` plus write-ups | Uploaded and linked |

`SKILL.md` has the full detail for each phase, including the review-queue workflow and the dbt output design.

## Example reconciliation report

Phase 8 and the report phase produce a reconciliation report like the one below. This is an example built from synthetic data: the applications, object names and counts are made up, and a real run fills them in from its own result files.

![Example reconciliation report: all objects reconcile, with Lakebridge, exact cross-check, column type and dbt parity results per application](docs/example_reconciliation_report.png)

The report shows the result at the top (every object reconciled, the dbt job's nodes passing, dbt outputs identical to the reconciled objects), the pipeline from Redshift to reconcile, and a step view you can switch through:

| Step | What it shows |
|---|---|
| 1. Source | The Redshift applications in scope: schemas, tables, rows, ETL objects, procedures |
| 2. Convert | Playbook rules, quality gate, parse failures and rule tests |
| 3. Load | Tables and rows loaded into Unity Catalog, and the dbt sources |
| 4. dbt job | The dbt project and Databricks job: result, nodes passed, models, tests, job definition, issues fixed |
| 5. Lakebridge | Per-application Lakebridge reconcile results |
| 6. Cross-check | Exact cross-check, column type check and dbt parity, per application |
| 7. Objects | Every object with its result in each check, searchable and filterable |
| 8. Method | Defects found and fixed, and the limits of the checks |

Open [`docs/example_reconciliation_report.html`](docs/example_reconciliation_report.html) in a browser (download it first; GitHub shows HTML as source) to click through the steps. It is a single self-contained file: the page renders itself from a JSON block of results at the top, so a real run can reuse the same layout by swapping in its own data. The generators in `scripts/report/examples/` show how the other reports are built.

## Safety model

The skill is built to stop and ask before anything consequential. The agent must get approval for:

1. **Credentials.** The user supplies them; the agent never prints them.
2. **Network changes.** Lakebridge reads Redshift from serverless compute. The agent gives you the egress `/32` addresses to allow (or you agree PrivateLink / VPC peering). It never edits a security group without approval.
3. **Resources it creates.** Bucket, role, catalog, connection, secret scope, jobs.
4. **Scope.** It shows the discovery summary and confirms what is in scope before moving data.
5. **Tool patches and teardown.** Including the Lakebridge `DESCRIBE` patch and any deletion.

The source Redshift cluster is treated as read-only: catalog queries, `SELECT` and `UNLOAD` only.

## Definition of done

Every object in scope is either **migrated and verified** (Lakebridge OK, cross-check PASS, schema check clean) or **listed as excluded** with a reason and the user's agreement. Failed or skipped steps are reported with their output, never rounded up to a pass.

## Known issues the skill works around

- **Lakebridge schema lookup is slow on large metastores.** It reads `information_schema`, which can take minutes per table. `lakebridge_describe_patch.diff` switches that path to `DESCRIBE TABLE` and cut the median from minutes to seconds in testing. Apply it only with approval, and consider proposing it upstream.
- **Lakebridge's schema check doesn't accept `TIMESTAMP_NTZ` targets.** Run reconcile in data mode and validate types with `schema_check.py`.
- **`dbt-databricks` lists tables through `information_schema`,** which is slow at scale. The generated dbt project overrides the listing to avoid it.
- **Redshift-specific behaviour** (`LISTAGG`, `ADD_MONTHS`, DST hours, window `SUM` result types, `INITCAP`) is covered by playbook rules and verified by tests that run the same inputs on both engines. See `references/playbook_v5.md`.

## Benchmark

`references/benchmark_run.md` records test runs on synthetic estates. One full run on a simulated 43-application estate (1,007 tables, 220 ETL objects): 1,227 of 1,227 objects reconciled, 1,784,716 rows matched, 0 type mismatches across 26,389 columns, and 398 rule tests passing on both engines. Treat it as a benchmark, not a target.

## Notes

- The files under `scripts/report/examples/` are example report generators from that benchmark run. They show the layout and branding to reuse and read their numbers from a run's result files. Write the text from your own run's results.
- `scripts/simulate/` is only for when there is no cluster to migrate. It provisions real AWS resources, so run `phase9_teardown.sh` when you finish.
