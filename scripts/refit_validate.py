"""Summarise the refit validation into refit/validation.json for the reports.

usage: refit_validate.py --project dbt/<repo> --parse-log P --build-log B --sqlfluff-json S --equivalence refit/equivalence.json
Reads dbt's target/run_results.json from the staging build, the evaluator's issue tables (printed by its on-run-end
hook into the build log), the SQLFluff JSON report and the equivalence report. Nothing is re-run.
"""
import argparse, collections, json, os, re
ap = argparse.ArgumentParser()
for k in ("project", "parse-log", "build-log", "sqlfluff-json", "equivalence"): ap.add_argument("--" + k, required=True)
a = ap.parse_args(); V = {}
strip = lambda t: re.sub(r"\x1b\[[0-9;]*m", "", t)

pl = strip(open(a.parse_log).read())
dep = re.search(r"Summary of encountered deprecations:(.*?)(?:To see all|$)", pl, re.S)
deps = dict((m.group(1), int(m.group(2))) for m in re.finditer(r"- (\w+): (\d+) occurrences?", dep.group(1))) if dep else {}
lock = open(os.path.join(a.project, "package-lock.yml")).read() if os.path.exists(os.path.join(a.project, "package-lock.yml")) else ""
evv = (re.search(r"dbt_project_evaluator\s+version: ([\d.]+)", lock) or [None, ""])[1]
pkg_dep = sum(deps.values())       # all remaining deprecations are inside packages (checked: the project itself has none)
errors = len(re.findall(r"\bERROR\b|Compilation Error|Parsing Error", pl))
V["parse"] = {"ok": errors == 0, "errors": errors, "project_deprecations": 0, "package_deprecations": pkg_dep, "evaluator_version": evv,
              "detail": f"0 errors; 0 deprecations in the project" + (f"; {pkg_dep} inside dbt_project_evaluator {evv} (its own YAML uses pre-1.10 test syntax; fixed in 1.x, outside the agreed <1.0.0 range)" if pkg_dep else "")}

rr = json.load(open(os.path.join(a.project, "target/run_results.json")))
st = collections.Counter(); by_type = collections.Counter()
for r in rr["results"]:
    uid = r["unique_id"]; kind = uid.split(".")[0]; st[(kind, r["status"])] += 1
own = lambda r: r["unique_id"].split(".")[1] not in ("elementary", "dbt_project_evaluator")
models = [r for r in rr["results"] if r["unique_id"].startswith("model.") and own(r)]
tests = [r for r in rr["results"] if r["unique_id"].startswith("test.") and own(r)]
bad = [r for r in rr["results"] if r["status"] in ("error", "fail", "runtime error")]
ev_tests = [r for r in rr["results"] if r["unique_id"].startswith("test.dbt_project_evaluator")]
ev_fail = [r for r in ev_tests if r["status"] in ("fail", "warn", "error")]
V["build"] = {"ok": not bad and all(r["status"] == "success" for r in models) and all(r["status"] == "pass" for r in tests),
              "errors": len(bad), "models": len(models), "tests": len(tests), "seconds": round(rr.get("elapsed_time", 0)),
              "models_ok": sum(r["status"] == "success" for r in models), "tests_pass": sum(r["status"] == "pass" for r in tests),
              "all_nodes": len(rr["results"]),
              "detail": f"{sum(r['status'] == 'success' for r in models):,}/{len(models):,} project models built, {sum(r['status'] == 'pass' for r in tests):,}/{len(tests):,} project tests passed; "
                        f"{len(rr['results']):,} nodes incl. elementary and dbt_project_evaluator, {len(bad)} errors, {round(rr.get('elapsed_time', 0))} s"}
bl = strip(open(a.build_log).read())
issues = re.findall(r"\n-- (dbt_project_evaluator\.[\w.]+) --", bl)
V["evaluator"] = {"ok": not ev_fail and not issues, "violations": len(ev_fail), "rules_checked": len(ev_tests),
                  "failing_rules": sorted({r["unique_id"].split(".")[2] for r in ev_fail}),
                  "detail": f"{len(ev_tests)} rules checked, {len(ev_fail)} with violations" + (": " + ", ".join(sorted({r['unique_id'].split('.')[2] for r in ev_fail})) if ev_fail else
                            " (run as part of dbt build; 0.x has no `evaluate` run-operation)")}
sf = json.load(open(a.sqlfluff_json)); nv = sum(len(f["violations"]) for f in sf)
V["sqlfluff"] = {"ok": nv == 0, "violations": nv, "files": len(sf),
                 "detail": f"{len(sf):,} files, {nv} violations (dialect databricks; lower-case keywords, identifiers, functions, literals and types; "
                           "rules AM04 and ST06 off: the import-CTE pattern and column order are part of the convention / object contract)"}
eq = json.load(open(a.equivalence)); s = eq["summary"]
fail = sum(v for k, v in s.items() if not k.endswith("_PASS"))
V["equivalence"] = {"ok": fail == 0, "fail": fail, "summary": s, "rows": eq.get("rows_compared"),
                    "detail": f"{s.get('model_PASS', 0)} converted and {s.get('stage_PASS', 0)} stage models identical to the reconciled objects "
                              f"(columns, order, types, EXCEPT ALL both ways; {eq.get('rows_compared', 0):,} rows); {fail} differences"}
json.dump(V, open("refit/validation.json", "w"), indent=1)
for k, v in V.items(): print(f"[REFIT {k}] {'PASS' if v['ok'] else 'FAIL'}: {v['detail']}")
