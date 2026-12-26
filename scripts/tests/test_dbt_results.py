"""The build's test results must survive the procedure steps and later runs."""
import io, json, os, subprocess, sys, tarfile

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def rr(which, tests=("pass",)):
    return {"metadata": {"generated_at": "2026-01-01T00:00:00Z"}, "args": {"which": which}, "elapsed_time": 1,
            "results": [{"unique_id": f"test.p.not_null_{i}.x", "status": s} for i, s in enumerate(tests)]}


def summarise(d, body):
    (d / "in.json").write_text(json.dumps(body))
    return subprocess.run([sys.executable, f"{HERE}/dbt_results.py", "in.json", "dbt_results.json"], cwd=d, capture_output=True, text=True)


def test_first_run_is_kept(tmp_path):
    assert summarise(tmp_path, rr("build", ("pass", "fail"))).returncode == 0
    assert summarise(tmp_path, rr("build", ("pass", "pass"))).returncode == 0
    assert json.load(open(tmp_path / "dbt_results_first.json"))["test_pass_rate"] == 50
    assert json.load(open(tmp_path / "dbt_results.json"))["test_pass_rate"] == 100


def test_run_operation_is_not_a_build(tmp_path):
    r = summarise(tmp_path, rr("run-operation"))
    assert r.returncode == 1 and "overwrote" in r.stderr and not (tmp_path / "dbt_results.json").exists()


STUB = '''
import json, os
def api(method, path, **kw):
    if method != "GET": open("posts.jsonl", "a").write(json.dumps([path, kw.get("json")]) + "\\n")
    if path.endswith("runs/get"): return {"state": {"life_cycle_state": "TERMINATED", "result_state": os.environ["RESULT"]}, "tasks": [{"task_key": "dbt_build", "run_id": 2}]}
    if path.endswith("get-output"): return {"dbt_output": {"artifacts_link": "stub"}}
    if path.endswith("get-status"): return {"object_type": "FILE"}
    return {"job_id": 1, "run_id": 7}
'''
REQ = '''
class R:
    content = open("a.tgz", "rb").read()
    def raise_for_status(self): pass
def get(*a, **k): return R()
'''


def job(d, *args, result="SUCCESS"):
    s = d / "stub"; s.mkdir(exist_ok=True); (s / "dbsql.py").write_text(STUB); (s / "requests.py").write_text(REQ)
    code = f"import sys,runpy; sys.path.insert(0,'stub'); [sys.modules.pop(m) for m in list(sys.modules) if m.split('.')[0]=='requests']; sys.argv=['x']+{list(args)!r}; runpy.run_path({HERE + '/dbt_job.py'!r}, run_name='__main__')"
    env = {**os.environ, "RESULT": result, "USER_HOME": "/Users/x", "WAREHOUSE_ID": "w", "CATALOG": "c", "DATABRICKS_HOST": "https://h"}
    return subprocess.run([sys.executable, "-c", code], cwd=d, env=env, capture_output=True, text=True)


def archive(d, body):
    b = json.dumps(body).encode()
    with tarfile.open(d / "a.tgz", "w:gz") as t:
        i = tarfile.TarInfo("target/run_results.json"); i.size = len(b); t.addfile(i, io.BytesIO(b))


def test_results_are_saved_even_when_the_run_failed(tmp_path):
    archive(tmp_path, rr("build", ("fail",)))
    r = job(tmp_path, "results", "--run-id", "9", result="FAILED")
    assert r.returncode == 1 and (tmp_path / "dbt_runs/9.json").exists(), r.stderr
    assert job(tmp_path, "results", "--run-id", "9").returncode == 0


def test_overwritten_results_are_refused(tmp_path):
    archive(tmp_path, rr("run-operation"))
    r = job(tmp_path, "results", "--run-id", "9")
    assert r.returncode == 1 and "no build results" in r.stderr and not (tmp_path / "dbt_runs").exists()


def test_procedure_steps_do_not_overwrite_the_build(tmp_path):
    archive(tmp_path, rr("build")); p = tmp_path / "dbt/p/models"; p.mkdir(parents=True); (p / "m.sql").write_text("select 1")
    r = job(tmp_path, "create", "--project", "dbt/p"); assert r.returncode == 0, r.stderr
    spec = [json.loads(l) for l in open(tmp_path / "posts.jsonl")][-1]; cmds = spec[1]["tasks"][0]["dbt_task"]["commands"]
    assert [c for c in cmds if "run-operation" in c] and all("--target-path target_ops" in c for c in cmds if "run-operation" in c)
    assert "--target-path" not in next(c for c in cmds if c.startswith("dbt build"))
