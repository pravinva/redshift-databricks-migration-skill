"""Create a stand-in for an existing Databricks footprint in one catalog (simulate mode, Phase 7 of the Gate 1 accelerator).

usage: create_footprint.py [--catalog gate1_demo_existing] [--dbt-dir existing_dbt]
Schemas (deterministic, small):
  fivetran_guidewire   Fivetran-style replicas of ClaimCenter tables (cc_claim, cc_policy, cc_contact, cc_exposure) with
                       _fivetran_synced / _fivetran_deleted columns -> overlap with insurance-dw and hub-prod
  fivetran_salesforce  account, opportunity, case_ (Fivetran columns; no Redshift overlap)
  analytics_dbt        built by a real dbt run (dbt-databricks) so dbt's query comment is in system.query.history:
                       stg_web_session, dim_customer, fct_web_session, customer_segment -> overlap with Customer & Marketing objects
  finance_lakehouse    hand-built Delta tables gl_balance, fin_journal_line, ref_cost_centre -> overlap with finance / the hub
  pricing_sandbox      pr_model_extract, pricing_elasticity -> overlap with the pricing sandbox and pricing analytics
Writes metadata/footprint_created.json. Needs the warehouse env (dbsql.py) and dbt in the venv for analytics_dbt."""
import os, sys, json, argparse, subprocess, textwrap
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import dbsql
ap = argparse.ArgumentParser(); ap.add_argument("--catalog", default="gate1_demo_existing"); ap.add_argument("--dbt-dir", default="existing_dbt"); a = ap.parse_args()
C = a.catalog
dbsql.sql(f"CREATE CATALOG IF NOT EXISTS {C} COMMENT 'Stand-in for the existing Databricks footprint (Gate 1 accelerator, synthetic)'")
FIV = "current_timestamp() - make_interval(0, 0, 0, 0, id % 48) AS _fivetran_synced, (id % 97 = 0) AS _fivetran_deleted"
T = {
 "fivetran_guidewire": {
   "cc_claim": f"SELECT id AS claim_id, concat('CL', lpad(id, 8, '0')) AS claim_number, id % 500 AS policy_id, element_at(array('open','closed','reopened'), cast(id % 3 + 1 AS INT)) AS claim_status, date_add('2024-01-01', cast(id % 700 AS INT)) AS loss_date, {FIV} FROM range(1, 4001)",
   "cc_policy": f"SELECT id AS policy_id, concat('P', lpad(id, 9, '0')) AS policy_number, element_at(array('Brand A','Brand B','Brand C','Brand D'), cast(id % 4 + 1 AS INT)) AS brand_code, {FIV} FROM range(1, 1501)",
   "cc_contact": f"SELECT id AS contact_id, id % 4000 AS claim_id, element_at(array('claimant','insured','witness'), cast(id % 3 + 1 AS INT)) AS contact_role, {FIV} FROM range(1, 6001)",
   "cc_exposure": f"SELECT id AS exposure_id, id % 4000 AS claim_id, element_at(array('vehicle','property','injury'), cast(id % 3 + 1 AS INT)) AS exposure_type, {FIV} FROM range(1, 5001)"},
 "fivetran_salesforce": {
   "account": f"SELECT id AS account_id, concat('Broker ', id) AS name, {FIV} FROM range(1, 801)",
   "opportunity": f"SELECT id AS opportunity_id, id % 800 AS account_id, cast(id * 13.5 AS DECIMAL(18,2)) AS amount, {FIV} FROM range(1, 2001)",
   "case_": f"SELECT id AS case_id, id % 800 AS account_id, element_at(array('New','Working','Closed'), cast(id % 3 + 1 AS INT)) AS status, {FIV} FROM range(1, 1201)"},
 "finance_lakehouse": {
   "gl_balance": "SELECT id AS gl_account_id, date_add('2025-07-01', cast(id % 12 * 30 AS INT)) AS period_start, cast(id * 101.25 AS DECIMAL(18,2)) AS balance FROM range(1, 3001)",
   "fin_journal_line": "SELECT id AS journal_line_id, id % 3000 AS gl_account_id, cast((id % 200 - 100) * 7.5 AS DECIMAL(18,2)) AS amount FROM range(1, 10001)",
   "ref_cost_centre": "SELECT id AS cost_centre_id, concat('CC', lpad(id, 5, '0')) AS cost_centre_code FROM range(1, 401)"},
 "pricing_sandbox": {
   "pr_model_extract": "SELECT id AS quote_id, cast(id % 2000 AS DOUBLE) / 10 AS predicted_premium FROM range(1, 2501)",
   "pricing_elasticity": "SELECT id AS segment_id, cast(id % 50 AS DOUBLE) / 100 AS elasticity FROM range(1, 301)"}}
made = []
for s, tabs in T.items():
    dbsql.sql(f"CREATE SCHEMA IF NOT EXISTS {C}.{s}")
    for t, q in tabs.items():
        dbsql.sql(f"CREATE OR REPLACE TABLE {C}.{s}.{t} AS {q}"); made.append(f"{s}.{t}"); print(f"[FOOTPRINT] {C}.{s}.{t}", flush=True)
# ---------------- a real dbt project (analytics_dbt) ----------------
d = a.dbt_dir; os.makedirs(f"{d}/models", exist_ok=True)
host = os.environ["DATABRICKS_HOST"].replace("https://", "").rstrip("/"); wh = os.environ["WAREHOUSE_ID"]; org = os.environ.get("DATABRICKS_WORKSPACE_ID", "")
open(f"{d}/dbt_project.yml", "w").write("name: analytics_existing\nversion: '1.0'\nprofile: analytics_existing\nmodels:\n  analytics_existing:\n    +materialized: table\n")
open(f"{d}/profiles.yml", "w").write(textwrap.dedent(f"""\
    analytics_existing:
      target: prod
      outputs:
        prod:
          type: databricks
          catalog: {C}
          schema: analytics_dbt
          host: {host}
          http_path: /sql/1.0/warehouses/{wh}{'?o=' + org if org else ''}
          token: "{{{{ env_var('DATABRICKS_TOKEN') }}}}"
          threads: 4
    """))
M = {"stg_web_session": "select id as session_id, id % 900 as customer_id, date_add('2025-01-01', cast(id % 300 as int)) as session_date from range(1, 5001)",
     "dim_customer": "select distinct customer_id, concat('CUST', customer_id) as customer_key from {{ ref('stg_web_session') }}",
     "fct_web_session": "select customer_id, session_date, count(*) as sessions from {{ ref('stg_web_session') }} group by 1, 2",
     "customer_segment": "select customer_id, case when customer_id % 3 = 0 then 'Gold' else 'Standard' end as segment from {{ ref('dim_customer') }}"}
for m, q in M.items(): open(f"{d}/models/{m}.sql", "w").write(q + "\n")
dbt = os.path.join(os.path.dirname(sys.executable), "dbt")
# dbt's plugin manager imports every importable "dbt_*" module: keep the skill's scripts (dbt_job.py ...) off PYTHONPATH
r = subprocess.run([dbt, "run", "--project-dir", d, "--profiles-dir", d], capture_output=True, text=True,
                   env={k: v for k, v in os.environ.items() if k != "PYTHONPATH"})
print(r.stdout[-800:]); ok = r.returncode == 0
made += [f"analytics_dbt.{m}" for m in M] if ok else []
os.makedirs("metadata", exist_ok=True)
json.dump({"catalog": C, "objects": made, "dbt_run_ok": ok, "schemas": list(T) + ["analytics_dbt"]}, open("metadata/footprint_created.json", "w"), indent=1)
print(f"[FOOTPRINT] created {len(made)} objects in {C} (dbt run {'ok' if ok else 'FAILED'})")
