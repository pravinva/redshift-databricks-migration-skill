"""Summarise a dbt run for the report: models and tests by status, failures, timings.
usage: dbt_results.py <project_dir or run_results.json> <out.json>   (a job run: download target/run_results.json from the run output)"""
import os, sys, json, collections
src = sys.argv[1]; src = os.path.join(src, "target", "run_results.json") if os.path.isdir(src) else src
rr = json.load(open(src)); by = collections.Counter(); fails = []
for r in rr["results"]:
    kind = r["unique_id"].split(".")[0]; by[(kind, r["status"])] += 1
    if r["status"] not in ("success", "pass"): fails.append({"node": r["unique_id"], "status": r["status"], "message": (r.get("message") or "")[:300]})
models = {k[1]: v for k, v in by.items() if k[0] == "model"}; tests = {k[1]: v for k, v in by.items() if k[0] == "test"}
nt = sum(tests.values()); out = {"command": rr.get("args", {}).get("which"), "elapsed_s": round(rr.get("elapsed_time", 0)), "models": models, "tests": tests,
       "test_pass_rate": round(100 * tests.get("pass", 0) / nt, 2) if nt else None, "failures": fails,
       "slowest": sorted(({"node": r["unique_id"], "s": round(r.get("execution_time", 0), 1)} for r in rr["results"]), key=lambda x: -x["s"])[:10]}
json.dump(out, open(sys.argv[2], "w"), indent=1)
print(f"[DBT] models={models} tests={tests} pass_rate={out['test_pass_rate']}% failures={len(fails)} elapsed={out['elapsed_s']}s")
