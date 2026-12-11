#!/bin/bash
# All the dbt checks in one command: SQLFluff, dbt parse, dbt_project_evaluator, dbt docs generate, flake8.
# usage: lint_dbt.sh <dbt project dir>      env: DBT (dbt CLI, default ~/dbt-venv/bin/dbt or dbt), DBT_TARGET (default: profile default),
#        SQLFLUFF / FLAKE8 (CLIs). Exits non-zero on the first failing check.
set -euo pipefail
cd "$1"
DBT=${DBT:-$( [ -x "$HOME/dbt-venv/bin/dbt" ] && echo "$HOME/dbt-venv/bin/dbt" || echo dbt )}
SQLFLUFF=${SQLFLUFF:-$( [ -x "$HOME/mig-venv/bin/sqlfluff" ] && echo "$HOME/mig-venv/bin/sqlfluff" || echo sqlfluff )}
FLAKE8=${FLAKE8:-$( [ -x "$HOME/mig-venv/bin/flake8" ] && echo "$HOME/mig-venv/bin/flake8" || echo flake8 )}
TGT=${DBT_TARGET:+--target $DBT_TARGET}
dbt_() { env -u PYTHONPATH "$DBT" "$@" --profiles-dir . $TGT; }     # PYTHONPATH can shadow dbt's own modules
echo "=== SQLFluff ==="
"$SQLFLUFF" lint models/ --dialect databricks
echo "=== dbt parse ==="
dbt_ deps >/dev/null
dbt_ parse | tee /tmp/lint_dbt_parse.$$ | tail -3
if grep -q "Summary of encountered deprecations" /tmp/lint_dbt_parse.$$; then echo "(deprecations listed above: check whether they come from this project or from packages)"; fi
echo "=== dbt_project_evaluator ==="
# 0.x has no `run-operation evaluate`: its rules are tests run with the package's models; violations are WARN results.
dbt_ build --select package:dbt_project_evaluator | tee /tmp/lint_dbt_eval.$$ | grep -E "Done\.|List of issues|^-- dbt_project_evaluator" || true
grep -q "ERROR=0" /tmp/lint_dbt_eval.$$ && grep -q "WARN=0" /tmp/lint_dbt_eval.$$ || { echo "dbt_project_evaluator: violations (see above)"; exit 1; }
echo "=== dbt docs generate ==="
dbt_ docs generate | tail -2
PY=$(find . -name '*.py' -not -path './dbt_packages/*' -not -path './target/*' -not -path './logs/*')
if [ -n "$PY" ]; then echo "=== flake8 ==="; "$FLAKE8" --max-line-length 120 $PY; fi
rm -f /tmp/lint_dbt_parse.$$ /tmp/lint_dbt_eval.$$
echo "All checks passed."
