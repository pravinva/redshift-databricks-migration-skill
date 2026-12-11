#!/bin/bash
# Run Phases 3-8 for one wave across every server (multi-cluster). Stops at the first failing step; reruns are safe.
# usage: run_wave.sh <N> [project=migration_project]       (cwd = $MIG_DIR; config.env, clusters/*/state.env, waves/N/ in place)
# Logs: waves/N/logs/*.log ; progress lines "[WAVE N] ..." on stdout (status updates / Slack text).
set -uo pipefail
N=$1; PRJ=${2:-migration_project}; SK="$(cd "$(dirname "$0")" && pwd)"; RC=$SK/run_cluster.sh
: "${MIG_DIR:?set MIG_DIR}"; cd "$MIG_DIR"; L=waves/$N/logs; mkdir -p $L
CL=$(python3 -c "import json;print(' '.join(json.load(open('estate/manifest.json'))['clusters']))")
PY=${PY:-$HOME/mig-venv/bin/python}; DBT=${DBT:-$HOME/dbt-venv/bin/dbt}
say(){ echo "[WAVE $N] $(date -u +%H:%M) $*"; }
par(){ local name=$1; shift; local pids=() c; for c in $CL; do ( "$@" "$c" ) > $L/${name}_$c.log 2>&1 & pids+=($!); done
       local rc=0; for p in "${pids[@]}"; do wait $p || rc=1; done; return $rc; }
fail(){ say "FAILED at $1 (see $L)"; exit 1; }
source $SK/env.sh >/dev/null
say "start: $(python3 -c "import json;s=json.load(open('waves/$N/summary.json'));print(', '.join(f'{c} {v[\"tables\"]} tables + {sum(v[\"code\"].values())} code' for c,v in s.items()))")"
# 3 convert (waves 1..N so earlier objects resolve) -> merge -> one dbt project -> parse
for c in $CL; do $RC $c --upto $N -- $PY $SK/convert_v5.py > $L/convert_$c.log 2>&1 & done; wait
grep -h "PHASE 3" $L/convert_*.log | sed "s/^/[WAVE $N]   /"
grep -q "needs_review=[1-9]" $L/convert_*.log && fail "convert: review queue not empty (sql/review/)"
grep -q "gate_fail={}" $L/convert_*.log && ! grep -L "gate_fail={}" $L/convert_*.log | grep -q . || fail "convert: quality gate (rule fired != source occurrences)"
grep -q "unverified_functions=[1-9]" $L/convert_*.log && fail "convert: unverified functions (add a rule + both-engine test)"
$PY $SK/merge_converted.py > $L/merge_sql.log 2>&1 || fail merge_converted
MANIFEST=waves/$N/all.cum.json $PY $SK/dbt_scaffold.py --name $PRJ > $L/scaffold.log 2>&1 || fail scaffold
( cd dbt/$PRJ && env -u PYTHONPATH $DBT deps --profiles-dir . && env -u PYTHONPATH $DBT parse --profiles-dir . ) > $L/dbt_parse.log 2>&1 || fail "dbt parse"
say "3 convert ok: $(tail -1 $L/scaffold.log)"
# 4-5 unload + load (this wave's tables only); SKIP_LOAD=1 on a rerun after a successful load
[ "${SKIP_LOAD:-0}" = 1 ] && say "4-5 load skipped (SKIP_LOAD=1)" || par load bash -c 'c=$0; '"$RC"' $c --wave '"$N"' -- '"$PY $SK"'/phase4_unload.py && '"$RC"' $c --wave '"$N"' -- '"$PY $SK"'/phase5_load.py' || fail "unload/load"
grep -h "PHASE 5\|MISMATCH" $L/load_*.log 2>/dev/null | sed "s/^/[WAVE $N]   /"
grep -q "MISMATCH" $L/load_*.log 2>/dev/null && fail "load mismatches"
# 5a EXPLAIN validation: compile + plan every converted statement on the warehouse (no execution) before building
par explain bash -c 'c=$0; '"$RC"' $c --upto '"$N"' -- '"$PY $SK"'/explain_check.py'; ERC=$?
grep -h "\[EXPLAIN\]\|   FAIL" $L/explain_*.log | sed "s/^/[WAVE $N]   /"; [ $ERC = 0 ] || fail "EXPLAIN validation (sql/explain_report.json)"
# 5b staging validation: this wave's source tests + staging views
( cd dbt/$PRJ && env -u PYTHONPATH $DBT build --profiles-dir . --threads 16 --select "tag:wave_$N,tag:staging" "source:*,tag:wave_$N" ) > $L/dbt_staging.log 2>&1
say "5b staging: $(grep -h 'Done\.' $L/dbt_staging.log | sed 's/.*Done\. //')"; grep -q "ERROR=0" $L/dbt_staging.log || fail "staging validation"
# 6 code objects: Databricks dbt job for this wave (models + procedures + CALL harness)
$PY $SK/dbt_job.py run --project dbt/$PRJ --wave $N > $L/dbt_job.log 2>&1 || fail "dbt job submit"
R=$($PY -c "
import dbsql,time
rid=open('dbt_run_id').read().strip()
while True:
    s=dbsql.api('GET','/api/2.2/jobs/runs/get',params={'run_id':rid})
    if s['state']['life_cycle_state'] in ('TERMINATED','INTERNAL_ERROR','SKIPPED'): break
    time.sleep(15)
print(s['state'].get('result_state'), int((s['end_time']-s['start_time'])/1000), 's run', rid)")
say "6 dbt job: $R"; [[ $R == SUCCESS* ]] || fail "dbt job"
# 8 cross-check runs in the background while Lakebridge runs
par xcheck bash -c 'c=$0; '"$RC"' $c --wave '"$N"' -- '"$PY $SK"'/reconcile_exact.py recon_exact_w'"$N"'.json; '"$RC"' $c --wave '"$N"' -- '"$PY $SK"'/schema_check.py schema_check_w'"$N"'.json' &
XP=$!
# 7 Lakebridge: per-server configs -> one fan-out job
for c in $CL; do rm -f clusters/$c/lakebridge_folders.json; done
par lbconf bash -c 'c=$0; '"$RC"' $c --wave '"$N"' -- env REPORT_TYPE=data '"$PY $SK"'/lb_config.py' || fail "lb_config"
python3 $SK/wave_manifest.py folders $N | sed "s/^/  /"
source lakebridge_wheel.env
( cd waves/$N && WHEEL=$WHEEL $PY $SK/lb_fanout_job.py run ) > $L/lb_job.log 2>&1 || fail "lakebridge job submit"
say "7 lakebridge started: $(tr '\n' ' ' < $L/lb_job.log)"
R=$($PY -c "
import dbsql,time
rid=open('waves/$N/fanout_run_id').read().strip()
while True:
    s=dbsql.api('GET','/api/2.2/jobs/runs/get',params={'run_id':rid})
    if s['state']['life_cycle_state'] in ('TERMINATED','INTERNAL_ERROR','SKIPPED'): break
    time.sleep(30)
print(s['state'].get('result_state'), int((s['end_time']-s['start_time'])/1000), 's')")
for rt in data row; do REPORT_TYPE=$rt $PY $SK/lb_results.py waves/$N/lb_results_$rt.json; done > $L/lb_results.log 2>&1
say "7 lakebridge: $R | cumulative (all waves so far): $(tr '\n' ' ' < $L/lb_results.log)"
wait $XP
for c in $CL; do $PY -c "
import json
r=json.load(open('clusters/$c/recon_exact_w$N.json')); s=json.load(open('clusters/$c/schema_check_w$N.json'))
print('[WAVE $N]   8 $c', r['summary'], 'rows', r['rows_source'], '=', r['rows_matched'], '| schema mismatched', s['mismatched_objects'], 'of', s['objects'])
bad=[x['object'] for x in r['results'] if x.get('status')!='PASS']
print('[WAVE $N]     not PASS:', bad) if bad else None"; done
say "done"
