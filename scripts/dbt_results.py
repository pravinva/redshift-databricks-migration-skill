"""Summarise a dbt run for the report: models and tests by status, failures, timings.
The first summary that contains tests is also kept as <out>_first.json and never overwritten, so the first pass rate stays on record.
usage: dbt_results.py <project_dir or run_results.json> <out.json>   (a job run: use the file that "dbt_job.py results" saved)"""
import os, sys, json, collections
src = sys.argv[1]; src = os.path.join(src, "target", "run_results.json") if os.path.isdir(src) else src
rr = json.load(open(src))
if rr.get("args", {}).get("which") == "run-operation": sys.exit(f"{src} holds a run-operation, not a build: a later dbt command overwrote the results")
by = collections.Counter(); fails = []
for r in rr["results"]:
    kind = r["unique_id"].split(".")[0]; by[(kind, r["status"])] += 1
    if r["status"] not in ("success", "pass"): fails.append({"node": r["unique_id"], "status": r["status"], "message": (r.get("message") or "")[:300]})
models = {k[1]: v for k, v in by.items() if k[0] == "model"}; tests = {k[1]: v for k, v in by.items() if k[0] == "test"}
types = collections.Counter(next((p for p in ("not_null", "unique", "relationships", "accepted_values", "source_freshness") if r["unique_id"].split(".")[2].startswith(p)), "custom")
                            for r in rr["results"] if r["unique_id"].startswith("test."))
nt = sum(tests.values()); out = {"generated": rr.get("metadata", {}).get("generated_at"), "test_types": dict(types), "command": rr.get("args", {}).get("which"), "elapsed_s": round(rr.get("elapsed_time", 0)), "models": models, "tests": tests,
       "test_pass_rate": round(100 * tests.get("pass", 0) / nt, 2) if nt else None, "failures": fails,
       "slowest": sorted(({"node": r["unique_id"], "s": round(r.get("execution_time", 0), 1)} for r in rr["results"]), key=lambda x: -x["s"])[:10]}
json.dump(out, open(sys.argv[2], "w"), indent=1)
first = os.path.splitext(sys.argv[2])[0] + "_first.json"
if nt and not os.path.exists(first): json.dump(out, open(first, "w"), indent=1); print(f"[DBT] first test run kept in {first}")
print(f"[DBT] models={models} tests={tests} pass_rate={out['test_pass_rate']}% failures={len(fails)} elapsed={out['elapsed_s']}s")
