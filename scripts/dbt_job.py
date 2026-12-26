"""Phase 3.6: publish the dbt project to the workspace and create (or reset) a Databricks job that runs it.

usage: dbt_job.py create|run|results [--project dbt/<name>] [--vars '{schema_suffix: _dbt}'] [--wave N]
  --wave N  multi-cluster waves: dbt build --select tag:wave_N, then deploy_procedures_wave_N / run_procedure_calls_wave_N
            (the job is reset to this wave's commands; earlier waves' models already exist)
Job: one dbt task on serverless compute using the SQL warehouse WAREHOUSE_ID:
  dbt deps -> dbt build -> dbt run-operation deploy_procedures -> dbt run-operation run_procedure_calls
  results   wait for the last run (or --run-id N), save its test and model results as dbt_runs/<run id>.json and print the path;
            exits 1 if the run failed (the results are still saved). Pass the file to dbt_results.py.
  The run-operation steps write to target_ops/: they would otherwise overwrite the build's target/run_results.json.
Databricks generates the dbt profile for the task (warehouse, catalog, schema), so no token is stored in the project.
Files are uploaded as workspace FILES (not notebooks); target/, target_ops/, logs/ and dbt_packages/ are skipped."""
import os, sys, io, json, glob, time, base64, tarfile, argparse, requests, dbsql
ap = argparse.ArgumentParser(); ap.add_argument("op", choices=["create", "run", "results"])
ap.add_argument("--project"); ap.add_argument("--vars", default=os.environ.get("DBT_VARS", "")); ap.add_argument("--wave", type=int); ap.add_argument("--run-id")
a = ap.parse_args()
def build_results(tgz: bytes):
    """run_results.json of the build from a run's artifacts archive, or None if the build wrote none."""
    with tarfile.open(fileobj=io.BytesIO(tgz)) as tf:
        for m in tf.getmembers():
            if m.isfile() and m.name.endswith("target/run_results.json"):
                rr = json.load(tf.extractfile(m))
                if rr.get("args", {}).get("which") != "run-operation": return rr
    return None
if a.op == "results":
    rid = a.run_id or open("dbt_run_id").read().strip()
    while True:
        run = dbsql.api("GET", "/api/2.2/jobs/runs/get", params={"run_id": rid}); st = run["state"]
        if st["life_cycle_state"] in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"): break
        time.sleep(20)
    task = next(t for t in reversed(run["tasks"]) if t["task_key"] == "dbt_build")
    o = dbsql.api("GET", "/api/2.2/jobs/runs/get-output", params={"run_id": task["run_id"]}).get("dbt_output") or {}
    rr = None
    if o.get("artifacts_link"):
        r = requests.get(o["artifacts_link"], headers=o.get("artifacts_headers") or {}, timeout=300); r.raise_for_status(); rr = build_results(r.content)
    print(f"[DBT JOB] run {rid}: {st.get('result_state') or st['life_cycle_state']} {st.get('state_message', '')}".rstrip())
    if rr is None: sys.exit("no build results in this run: the build did not start, or a later step overwrote them (jobs created before target_ops/)")
    os.makedirs("dbt_runs", exist_ok=True); p = f"dbt_runs/{rid}.json"; json.dump(rr, open(p, "w")); print(p)
    sys.exit(0 if st.get("result_state") == "SUCCESS" else 1)
P = a.project or json.load(open("dbt_scaffold.json"))["project"]; name = os.path.basename(P.rstrip("/"))
ME = os.environ["USER_HOME"]; WS = f"{ME}/dbt/{name}"; WH = os.environ["WAREHOUSE_ID"]; CAT = os.environ["CATALOG"]
SKIP = ("target/", "target_ops/", "logs/", "dbt_packages/", "profiles.yml")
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
OPS = " --target-path target_ops"
v = f" --vars '{a.vars}'" if a.vars else ""
if a.wave:
    allm = open(f"{P}/macros/procedures/_all.sql").read(); has = f"deploy_procedures_wave_{a.wave}()" in allm
    cmds = ["dbt deps", f"dbt build --select tag:wave_{a.wave}{v}"] + ([f"dbt run-operation deploy_procedures_wave_{a.wave}{v}{OPS}", f"dbt run-operation run_procedure_calls_wave_{a.wave}{v}{OPS}"] if has else [])
else:
    cmds = ["dbt deps", f"dbt build{v}", f"dbt run-operation deploy_procedures{v}{OPS}", f"dbt run-operation run_procedure_calls{v}{OPS}"]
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
