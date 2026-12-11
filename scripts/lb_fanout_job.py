"""Create (or reset) the for_each reconcile fan-out job over per-app install folders, then optionally run it.
usage: lb_fanout_job.py create|run   (needs WHEEL from lakebridge_wheel.env)"""
import os, sys, json, dbsql
ME, NAME = os.environ["USER_HOME"], f"{os.environ['PROJECT']}_lakebridge_reconcile_all_apps"
folders = json.load(open("lakebridge_folders.json"))          # written by lb_config.py (keyed + __row folders)
spec = {"name": NAME, "max_concurrent_runs": 1, "tags": {"lakebridge": "reconcile", "migration_project": os.environ["PROJECT"]},
  "parameters": [{"name": "operation_name", "default": "reconcile"}],
  "environments": [{"environment_key": "reconcile_serverless", "spec": {"environment_version": "3", "dependencies": [os.environ["WHEEL"]]}}],
  "tasks": [{"task_key": "reconcile_apps", "for_each_task": {"inputs": json.dumps(folders), "concurrency": int(os.environ.get("LB_CONCURRENCY", "20")),
     "task": {"task_key": "reconcile_app", "environment_key": "reconcile_serverless", "max_retries": 1, "min_retry_interval_millis": 60000,
              "python_wheel_task": {"package_name": "databricks_labs_lakebridge", "entry_point": "reconcile",
                                    "parameters": ["{{job.parameters.operation_name}}", "{{input}}"]}}}}]}
jobs = [j for j in dbsql.api("GET", "/api/2.2/jobs/list", params={"name": NAME}).get("jobs", [])]
if jobs: jid = jobs[0]["job_id"]; dbsql.api("POST", "/api/2.2/jobs/reset", json={"job_id": jid, "new_settings": spec})
else: jid = dbsql.api("POST", "/api/2.2/jobs/create", json=spec)["job_id"]
open("fanout_job_id", "w").write(str(jid)); print("job", jid)
if sys.argv[1:] == ["run"]:
    rid = dbsql.api("POST", "/api/2.2/jobs/run-now", json={"job_id": jid})["run_id"]; open("fanout_run_id", "w").write(str(rid)); print("run", rid)
