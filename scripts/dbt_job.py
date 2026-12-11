"""Phase 3.6: publish the dbt project to the workspace and create (or reset) a Databricks job that runs it.

usage: dbt_job.py create|run [--project dbt/<name>] [--vars '{schema_suffix: _dbt}'] [--wave N]
  --wave N  multi-cluster waves: dbt build --select tag:wave_N, then deploy_procedures_wave_N / run_procedure_calls_wave_N
            (the job is reset to this wave's commands; earlier waves' models already exist)
Job: one dbt task on serverless compute using the SQL warehouse WAREHOUSE_ID:
  dbt deps -> dbt build -> dbt run-operation deploy_procedures -> dbt run-operation run_procedure_calls
Databricks generates the dbt profile for the task (warehouse, catalog, schema), so no token is stored in the project.
Files are uploaded as workspace FILES (not notebooks); target/, logs/ and dbt_packages/ are skipped."""
import os, sys, json, glob, base64, argparse, dbsql
ap = argparse.ArgumentParser(); ap.add_argument("op", choices=["create", "run"])
ap.add_argument("--project"); ap.add_argument("--vars", default=os.environ.get("DBT_VARS", "")); ap.add_argument("--wave", type=int)
a = ap.parse_args()
P = a.project or json.load(open("dbt_scaffold.json"))["project"]; name = os.path.basename(P.rstrip("/"))
ME = os.environ["USER_HOME"]; WS = f"{ME}/dbt/{name}"; WH = os.environ["WAREHOUSE_ID"]; CAT = os.environ["CATALOG"]
SKIP = ("target/", "logs/", "dbt_packages/", "profiles.yml")
files = [f for f in glob.glob(f"{P}/**/*", recursive=True) if os.path.isfile(f) and not os.path.relpath(f, P).startswith(SKIP)]
dirs = sorted({os.path.dirname(os.path.relpath(f, P)) for f in files})
for d in dirs: dbsql.api("POST", "/api/2.0/workspace/mkdirs", json={"path": f"{WS}/{d}".rstrip("/")})
import concurrent.futures as cf
def up(f):
    rel = os.path.relpath(f, P)
    dbsql.api("POST", "/api/2.0/workspace/import", json={"path": f"{WS}/{rel}", "format": "AUTO", "overwrite": True,
              "content": base64.b64encode(open(f, "rb").read()).decode()})
    return rel
with cf.ThreadPoolExecutor(6) as ex: n = len(list(ex.map(up, files)))
probe = next(f for f in files if f.endswith(".sql"))
st = dbsql.api("GET", "/api/2.0/workspace/get-status", params={"path": f"{WS}/{os.path.relpath(probe, P)}"})
if st.get("object_type") != "FILE": sys.exit(f"upload produced {st.get('object_type')} for .sql files; dbt needs workspace FILES")
v = f" --vars '{a.vars}'" if a.vars else ""
if a.wave:
    allm = open(f"{P}/macros/procedures/_all.sql").read(); has = f"deploy_procedures_wave_{a.wave}()" in allm
    cmds = ["dbt deps", f"dbt build --select tag:wave_{a.wave}{v}"] + ([f"dbt run-operation deploy_procedures_wave_{a.wave}{v}", f"dbt run-operation run_procedure_calls_wave_{a.wave}{v}"] if has else [])
else:
    cmds = ["dbt deps", f"dbt build{v}", f"dbt run-operation deploy_procedures{v}", f"dbt run-operation run_procedure_calls{v}"]
JOB = f"{os.environ.get('PROJECT', name)}_dbt_build"
spec = {"name": JOB, "max_concurrent_runs": 1, "tags": {"dbt": name, "migration_project": os.environ.get("PROJECT", name)},
        "environments": [{"environment_key": "dbt", "spec": {"environment_version": "3", "dependencies": ["dbt-databricks>=1.9.0,<2.0.0"]}}],
        "tasks": [{"task_key": "dbt_build", "environment_key": "dbt",
                   "dbt_task": {"project_directory": f"/Workspace{WS}", "commands": cmds, "warehouse_id": WH, "catalog": CAT,
                                "schema": os.environ.get("UTIL_SCHEMA", "default"), "source": "WORKSPACE"}}]}
jobs = dbsql.api("GET", "/api/2.2/jobs/list", params={"name": JOB}).get("jobs", [])
if jobs: jid = jobs[0]["job_id"]; dbsql.api("POST", "/api/2.2/jobs/reset", json={"job_id": jid, "new_settings": spec})
else: jid = dbsql.api("POST", "/api/2.2/jobs/create", json=spec)["job_id"]
open("dbt_job_id", "w").write(str(jid))
host = os.environ["DATABRICKS_HOST"].rstrip("/"); o = os.environ.get("DATABRICKS_WORKSPACE_ID")
print(f"[DBT JOB] files={n} project=/Workspace{WS} job={jid} {host}/{'?o=' + o if o else ''}#job/{jid}")
if a.op == "run":
    rid = dbsql.api("POST", "/api/2.2/jobs/run-now", json={"job_id": jid})["run_id"]; open("dbt_run_id", "w").write(str(rid)); print("run", rid)
