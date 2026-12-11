# Lakebridge CLI in a lakebox (tested on 0.16.0)

## Install workarounds (lakebridge_setup.sh)
- `python -m venv` fails because the lakebox has no ensurepip. The `~/pyshim` python delegates `-m venv` to `uv venv --clear --seed`. Put it on PATH for `databricks labs` commands only.
- The zipball has no README.md, so the hatchling build fails. Create a stub `lib/README.md`.
- The Python SDK doesn't send `X-Databricks-Org-Id`, which some workspaces need on PAT calls. A `.pth` hook (`_orgid_header.py`) injects it from `DATABRICKS_WORKSPACE_ID`. Also set `DATABRICKS_AUTH_TYPE=pat` and unset `DATABRICKS_CONFIG_FILE`.

## Reconcile design
- The source is read through a UC connection plus `remote_query()`. The connection options use `secret(scope,key)`, so credentials never appear in config or logs.
- Reconcile jobs run on serverless (environment v3), so Redshift must allowlist the serverless egress /32s. Probe them; don't guess. Never open 0.0.0.0/0.
- Each run spends about 5 minutes on environment build and init. Parallelise by app: one install folder per app (`$USER_HOME/.lakebridge/apps/<app>` with reconcile.yml, version.json, state.json and the table config), plus a `for_each` job that passes the folder as the wheel entry point's second parameter. A test run used concurrency 20.
- **DESCRIBE patch.** `DatabricksDataSource.get_schema` uses `information_schema.columns`, which took 300–960 s per table on a busy metastore. Switching it to the existing `_get_describe_query` (with lower(col_name) and filtering of '#' and blank rows) cut it to 0.5 s and brought the median per table to 18 s; 1,227 objects took 70 min. Bump `__about__` so serverless installs the new wheel. Recommend the fix upstream.
- **Normalisation.** Lakebridge's default COALESCE+TRIM hides whitespace differences, which is why the exact cross-check exists. A user transformation replaces the defaults for that column on both sides. lb_config.py adds these:
  - TIMESTAMP_NTZ: Redshift `TO_CHAR(...,'YYYY-MM-DD HH24:MI:SS.US')` vs a padded cast.
  - TIMESTAMPTZ: UTC epoch micros on the Databricks side. Redshift has no 2-arg CONVERT_TIMEZONE for timestamptz.
  - DOUBLE/REAL: compared as DECIMAL(38,8).
  - BOOLEAN: compared as 'true'/'false'.
- **Schema check.** Lakebridge does a sqlglot string round-trip, so `timestamp without time zone` vs `timestamp_ntz` is flagged as invalid. Use `report_type: data` and run schema_check.py.
- **Join keys.** Tables use `id`, aggregates use `category, event_month`, and procedure outputs use `category`. Drop volatile columns such as `refreshed_at`.

## Prompt automation (lb_driver.py)
pexpect waits for a prompt-shaped line, answers by matching the prompt text (and picks numbered choices by their label), and aborts on any prompt it doesn't recognise. Logs go to `lakebridge_logs/`.

## Keys and report types for an arbitrary estate
- `data` and `all` reports need `join_columns`. lb_config.py puts objects without a key in a separate `<app>__row` install folder with `report_type: row`, which compares whole-row hashes. The fan-out job runs every folder in `lakebridge_folders.json`.
- Key source, in order: a primary key or unique constraint, then a uniqueness probe at discovery (NOT NULL `id`, `<table>_id`, `*_id|_key|_sk|_no|_number|_code`, on tables up to KEY_PROBE_MAX_ROWS). Views are probed the same way.
- Tables with 5 M rows or more and a single numeric key get `jdbc_reader_options` (partition_column, num_partitions = rows/2M capped at 64, and the key's min/max as bounds). Lakebridge passes these to remote_query; check the first large table's run time before rolling out.
