# Multi-cluster estates, BI/scheduler metadata, dependency waves and Slack

Use this when the estate spans several Redshift servers, when Tableau, Control-M or Cognos metadata should shape the plan,
or when the user wants status updates in Slack. Every single-cluster script runs unchanged, once per server, through
`run_cluster.sh`, which selects that server's state and optionally one wave's objects.

## Layout ($MIG_DIR)
```
config.env                 shared target settings (CATALOG, WAREHOUSE_ID, TGT_PREFIX, ...)
shared.env                 simulate: shared BUCKET, IAM_ROLE, SG_ID (mode 600)
clusters/<c>/state.env     REDSHIFT_HOST, RS_DB, RS_USER, RS_PASS, BUCKET, IAM_ROLE, UNLOAD_PREFIX (mode 600)
clusters/<c>/estate/       discover.py output for that server;  clusters/<c>/usage.json (usage.py)
clusters/<c>/sql/          convert_v5.py output for that server; clusters/<c>/etl_calls/ (from Control-M)
metadata/                  tableau.json, controlm.json, cognos.json (+ cognos.csv)
estate/manifest.json       merged manifest (source_cluster on every app/object) + nodes/edges from metadata
wave_plan.json, graph/     dependency graph, scores, waves; graph/dep_graph.html
waves/<N>/<c>.json         objects first migrated in wave N;  <c>.cum.json waves 1..N;  all.cum.json all servers
sql/, etl_calls/, dbt/     merged conversion output and ONE dbt project covering every server (tags wave_N, server_<c>)
slack_log.jsonl            every Slack post (payload, status)
```
Per-server Databricks objects: UC connection `${TGT_PREFIX}redshift_<c>` and secret scope `${TGT_PREFIX}migration_<c>`
(set by `cluster_env.sh`). Target schemas must be unique across servers; `merge_manifests.py` writes
`clusters/<c>/schema_map.json` when two servers share a schema name.

## Commands
```bash
export MIG_DIR=~/migration-<name> SK=~/.claude/skills/redshift-databricks-migration/scripts
RC=$SK/run_cluster.sh                                   # RC <c> [--wave N | --upto N] -- <cmd>
# Phase 0: connectivity
for c in insurance finance pop; do $RC $c -- python -c "import rs; rs.connect().cursor().execute('select 1'); print('$c ok')"; done
# Phase 1: discovery (read-only), usage, merge, metadata
for c in insurance finance pop; do $RC $c -- python $SK/discover.py --sql-dir <scheduler sql repo for c>; $RC $c -- python $SK/usage.py --days 30; done
python $SK/merge_manifests.py && python $SK/ingest_metadata.py        # -> estate/discovery_summary.json
# Phase 2: graph + waves
python $SK/build_dep_graph.py [--targets 58,30,12] [--regulated REGEX] [--keep-unused]
python $SK/wave_manifest.py write
# Phases 3-8 per wave N (strict order 1 -> 2 -> 3; servers in parallel inside a wave)
for c in ...; do $RC $c --upto N -- python $SK/convert_v5.py; done
python $SK/merge_converted.py
MANIFEST=waves/N/all.cum.json python $SK/dbt_scaffold.py --name <project>
(cd dbt/<project> && dbt deps && dbt parse --profiles-dir .)
for c in ...; do $RC $c --wave N -- python $SK/phase4_unload.py; $RC $c --wave N -- python $SK/phase5_load.py; done
for c in ...; do $RC $c --upto N -- python $SK/explain_check.py; done   # 5a: EXPLAIN every converted statement (no execution); 0 FAIL
(cd dbt/<project> && dbt build --select "tag:wave_N,tag:staging" "source:*,tag:wave_N" --profiles-dir .)   # 5b: loaded sources' tests + staging views
python $SK/dbt_job.py run --wave N                       # 6: dbt build tag:wave_N + that wave's procedures (or run dbt locally)
for c in ...; do $RC $c --wave N -- env REPORT_TYPE=data python $SK/lb_config.py; done
python $SK/wave_manifest.py folders N && (cd waves/N && WHEEL=$WHEEL python $SK/lb_fanout_job.py run)
for c in ...; do $RC $c --wave N -- python $SK/reconcile_exact.py recon_exact_wN.json; $RC $c --wave N -- python $SK/schema_check.py schema_check_wN.json; done
```
`lb_driver.py configure-reconcile` runs once (any server); `lb_config.py` points each folder at its own server's
connection and database. `uc_connection.py create` runs once per server (`$RC <c> -- python $SK/uc_connection.py create`).

## Metadata formats (ingest_metadata.py)
- **Tableau**: Metadata API (GraphQL) response. `data.workbooks[].embeddedDatasources[]` (`.datasources[]` accepted)
  `.upstreamTables[] {name, schema, database {name, hostName}}`, `.customSQLTables[] {query, tables[]}`, `.upstreamDatasources[]`;
  `data.publishedDatasources[]`. Export with the Metadata API GraphQL endpoint; tables map to servers by database name or host.
- **Control-M**: Automation API jobs-as-code (`ctm deploy jobs::get`): ConnectionProfile (DatabaseName maps to a server),
  Folder -> jobs `Job:Database:SQLScript | StoredProcedure | EmbeddedQuery`, `Job:Command`, `Flow.Sequence`, `eventsToWaitFor/eventsToAdd`.
  SQLScript files are parsed for the tables they create and read (`--scripts-dir`). StoredProcedure jobs become the CALL harness
  (`x-ParameterSets` for one run per parameter set, else `Parameters`).
- **Cognos**: `datasources`, `fm_models[].query_subjects[]`, `data_modules[].tables[]`, `powercubes[]`, `reports[]`; all manual.

## Wave rules (build_dep_graph.py)
- Edge A -> B means A depends on B. Hard edges: SQL lineage, procedure writes/maintains, report/datasource/package -> table,
  job -> table/procedure, cube -> table/job. Soft edges: Control-M flow order and cross-folder events (Control-M can trigger
  Databricks jobs, so a flow can straddle waves); they are kept in the graph and reported, not enforced.
- SCCs (Tarjan) migrate together (procedure + the table it maintains is the common cycle). Weakly connected components are
  migration units.
- Wave 3 (target ~12%): procedures and their cycles, non-simple objects in regulated domains (`--regulated`), Cognos, then
  the highest risk-removal scores. Wave 1 (~58%): simplest, highest value, chosen so the share after propagation meets the
  target. Wave 2: the rest. Consumers are pushed later (wave = max(own, dependencies)); reports and jobs move with their last table.
- Deprecation candidates: usage UNOBSERVED_IN_WINDOW with no direct or indirect consumer. Excluded from waves until the
  user decides (ASK gate). Usage windows are short on Serverless (SYS_QUERY_HISTORY keeps ~7 days): for a live estate use
  audit logs (`usage.py --log`) covering at least a month-end, or treat the list as "review", not "drop".

## Slack (slack_notify.py)
`python $SK/slack_notify.py "<phase>" "<details>" [--from discovery|waves|wave N|convert|load|dbt|lakebridge|crosscheck FILE] [--ask "<what>"] [--link URL]`.
Block Kit: header, details, optional "⏸️ Waiting for approval", context "Migration demo | <UTC time>". Webhook from
`SLACK_WEBHOOK_URL` in `~/.migration_env` (never printed); `SLACK_DRY_RUN=1` prints instead. Slack failures never stop the run.
Post before and after each phase and at every ASK gate. An ASK gate still needs the user's reply in this session: Slack is a
notification channel, not an approval channel.

## Simulate mode (no real servers)
```bash
python $SK/simulate/split_estate.py <gen_estate dir> <gen_estate dir>/clusters.json     # apps -> servers (gen_gate1.py writes it)
for c in insurance finance pop; do bash $SK/simulate/phase1_provision.sh $c; done            # APPROVAL: AWS resources
aws s3 sync <gen_estate dir>/data s3://$BUCKET/estate/                                     # once, shared bucket
for c in ...; do $RC $c -- python $SK/simulate/phase2_load_estate.py --manifest sim_manifest.json --estate <gen_estate dir>
              $RC $c -- bash -c "cd seed && MANIFEST=../sim_manifest.json python $SK/phase_etl.py src"; done   # views, CTAS, procs on the source
for c in ...; do $RC $c -- python $SK/discover.py --sql-dir seed/scripts; done && python $SK/merge_manifests.py
python $SK/simulate/gen_tableau_metadata.py && python $SK/simulate/gen_controlm_metadata.py && python $SK/simulate/gen_cognos_inventory.py
for c in ...; do python $SK/simulate/run_workload.py setup $c && python $SK/simulate/run_workload.py run $c; done   # query history
for c in ...; do $RC $c -- python $SK/usage.py --days 7; done && python $SK/merge_manifests.py && python $SK/ingest_metadata.py
...
bash $SK/simulate/phase9_teardown.sh insurance finance pop && bash $SK/simulate/phase9_teardown.sh --shared   # APPROVAL
```
Offline tests (no AWS): `pytest -q $SK/tests/test_multicluster.py` (split, metadata, usage prediction, merge, ingest, graph, waves, Slack dry run).
