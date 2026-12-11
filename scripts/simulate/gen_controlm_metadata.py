"""Synthetic Control-M job definitions for a simulated estate, in Control-M Automation API "jobs as code" JSON.

usage: gen_controlm_metadata.py [out=metadata/controlm.json] [--jobs 40] [--sql-root /ctm/sql]
Shape (as returned by `ctm deploy jobs::get` / accepted by `ctm build`):
  {"<ConnectionProfile>": {"Type": "ConnectionProfile:Database:JDBC", "DatabaseName", "Host", "Port", "DriverName"},
   "<FOLDER>": {"Type": "Folder", "ControlmServer", "Application", "SubApplication", "When" {...calendars...},
                "<JOB>": {"Type": "Job:Database:SQLScript" | "Job:Database:StoredProcedure" | "Job:Database:EmbeddedQuery" | "Job:Command",
                          "ConnectionProfile", "SQLScript" | "StoredProcedure"+"Schema"+"Parameters" | "Query" | "Command",
                          "RunAs", "When" {WeekDays|MonthDays, FromTime, Calendars}, "eventsToWaitFor", "eventsToAdd"},
                "Flow": {"Type": "Flow", "Sequence": [job, ...]}}}
SQLScript jobs run the CTAS scripts from clusters/<c>/seed/scripts (the scheduler's SQL repository), StoredProcedure
jobs run every procedure with the parameters of its CALLs, EmbeddedQuery jobs run data-quality checks, and Command jobs
refresh Cognos PowerCubes after the database folders finish. Folders wait on each other's events across servers. Run from $MIG_DIR."""
import os, re, json, argparse, collections
from meta_common import estate, by_cluster, rng
ap = argparse.ArgumentParser(); ap.add_argument("out", nargs="?", default="metadata/controlm.json")
ap.add_argument("--jobs", type=int, default=40); ap.add_argument("--sql-root", default="/ctm/sql"); a = ap.parse_args()
man, objs = estate(); R = rng("controlm")
CTAS = by_cluster(objs, lambda o: o["kind"] == "CTAS"); PROC = by_cluster(objs, lambda o: o["kind"] == "PROC")
VIEWS = by_cluster(objs, lambda o: o["kind"] == "VIEW")
clusters = list(man["clusters"]); out = {}
SHORT = {c: c[:3].upper() for c in clusters}
for c in clusters:
    v = man["clusters"][c]
    out[f"RS_{c.upper()}"] = {"Type": "ConnectionProfile:Database:JDBC", "TargetAgent": "ctm-agent-01", "Host": v.get("host") or f"{v['database']}.redshift.example",
                              "Port": "5439", "DatabaseName": v["database"], "DriverName": "Redshift", "User": "svc_controlm", "Password": "*****"}
def script_path(o):
    seed = f"clusters/{o['cluster']}/seed/scripts/{o['schema']}"
    f = next((x for x in sorted(os.listdir(seed)) if x.endswith(f"_{o['name']}.sql")), None) if os.path.isdir(seed) else None
    return f"{a.sql_root}/{o['cluster']}/{o['schema']}/{f or o['name'] + '.sql'}"
n_proc = sum(len(v) for v in PROC.values()); n_dq = len(clusters); n_cube = 4
n_sql = max(0, a.jobs - n_proc - n_dq - n_cube); per_c = {c: n_sql // len(clusters) + (1 if i < n_sql % len(clusters) else 0) for i, c in enumerate(clusters)}
cubes = []
for i, c in enumerate(clusters):
    F = f"MIG_{SHORT[c]}_DAILY"
    fol = {"Type": "Folder", "ControlmServer": "ctm-prod", "Application": "claims", "SubApplication": c.upper(), "OrderMethod": "Automatic",
           "When": {"WeekDays": ["MON", "TUE", "WED", "THU", "FRI"], "FromTime": f"0{1 + i}00", "Calendars": {"Included": ["AU_BUSINESS_DAYS"]}}}
    seq = []
    for o in sorted(R.sample(CTAS[c], min(per_c[c], len(CTAS[c]))), key=lambda o: o["name"]):
        j = f"{SHORT[c]}_CTAS_{o['name'][:40].upper()}"
        fol[j] = {"Type": "Job:Database:SQLScript", "ConnectionProfile": f"RS_{c.upper()}", "SQLScript": script_path(o), "RunAs": "svc_controlm",
                  "Description": f"Rebuild {o['schema']}.{o['name']}"}
        seq.append(j)
    for o in PROC[c]:
        j = f"{SHORT[c]}_SP_{re.sub('^sp_', '', o['name'])[:40].upper()}"
        params = [re.findall(r"'([^']*)'", x) for x in o["calls"]] or [[]]
        if params == [[]] and re.search(r"\(\s*p_\w+", o.get("text") or ""):   # discovered body has no CALL lines: one run per main category
            params = [["Motor"], ["Home"], ["Liability"]]
        fol[j] = {"Type": "Job:Database:StoredProcedure", "ConnectionProfile": f"RS_{c.upper()}", "StoredProcedure": o["name"], "Schema": o["schema"],
                  "Parameters": [{"Name": "p_category", "Value": params[0][0] if params[0] else None}], "RunAs": "svc_controlm",
                  "x-ParameterSets": params,          # one run per set (cyclic job); ingest_metadata.py writes them as the CALL harness
                  "Description": f"CALL {o['schema']}.{o['name']} once per category"}
        seq.append(j)
    dq = R.sample(VIEWS[c], min(2, len(VIEWS[c])))
    j = f"{SHORT[c]}_DQ_ROWCOUNTS"
    fol[j] = {"Type": "Job:Database:EmbeddedQuery", "ConnectionProfile": f"RS_{c.upper()}", "RunAs": "svc_controlm",
              "Query": ";\n".join(f"SELECT COUNT(*) FROM {o['schema']}.{o['name']}" for o in dq), "Description": "Row-count checks before downstream folders"}
    seq.append(j)
    fol[seq[-1]]["eventsToAdd"] = {"Type": "AddEvents", "Events": [{"Event": f"{F}-OK"}]}
    if i > 0:   # cross-server ordering: each server's daily folder waits for the previous server's daily folder
        fol[seq[0]]["eventsToWaitFor"] = {"Type": "WaitForEvents", "Events": [{"Event": f"MIG_{SHORT[clusters[i - 1]]}_DAILY-OK"}]}
    fol["Flow"] = {"Type": "Flow", "Sequence": seq}
    out[F] = fol
    cubes += [o for o in CTAS[c] if any(o["name"].endswith(x) for x in ("_summary", "_agg", "_hist"))][:2]
C = {"Type": "Folder", "ControlmServer": "ctm-prod", "Application": "claims", "SubApplication": "COGNOS",
     "When": {"WeekDays": ["MON", "TUE", "WED", "THU", "FRI"], "FromTime": "0600", "Calendars": {"Included": ["AU_BUSINESS_DAYS"]}}}
seq = []
for k, o in enumerate(cubes[:n_cube]):
    j = f"COG_CUBE_{o['name'][:36].upper()}"
    C[j] = {"Type": "Job:Command", "Command": f"/opt/cognos/bin/cogtr -c -m /cubes/{o['name']}.mdl", "RunAs": "svc_cognos",
            "Description": f"Rebuild PowerCube {o['name']} from {o['cluster']}:{o['schema']}.{o['name']}"}
    seq.append(j)
if seq:
    C[seq[0]]["eventsToWaitFor"] = {"Type": "WaitForEvents", "Events": [{"Event": f"MIG_{SHORT[c]}_DAILY-OK"} for c in clusters]}
    C["Flow"] = {"Type": "Flow", "Sequence": seq}; out["MIG_COGNOS_REFRESH"] = C
out["_generated"] = {"by": "gen_controlm_metadata.py", "note": "synthetic; Control-M Automation API jobs-as-code field names",
                     "calendars": {"AU_BUSINESS_DAYS": "Mon-Fri excluding national public holidays"}}
os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True); json.dump(out, open(a.out, "w"), indent=1)
jobs = [(f, j, d["Type"]) for f, F in out.items() if isinstance(F, dict) and F.get("Type") == "Folder" for j, d in F.items() if isinstance(d, dict) and d.get("Type", "").startswith("Job")]
print(f"[CONTROL-M] folders={sum(1 for F in out.values() if isinstance(F, dict) and F.get('Type') == 'Folder')} jobs={len(jobs)} "
      f"by_type={dict(collections.Counter(t for _, _, t in jobs))} -> {a.out}")
