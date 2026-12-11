"""Add BI and scheduler metadata (Tableau, Control-M, Cognos) to the merged manifest as nodes and dependency edges.

usage: ingest_metadata.py [--tableau metadata/tableau.json] [--controlm metadata/controlm.json] [--cognos metadata/cognos.json]
                          [--scripts-dir DIR]   where Control-M SQLScript files live (default: clusters/<c>/seed/scripts)
Run from $MIG_DIR after merge_manifests.py. Missing files are skipped.
Inputs
  Tableau   Metadata API shape: data.workbooks[].embeddedDatasources[].upstreamTables[] (also accepts .datasources[]),
            customSQLTables[], data.publishedDatasources[]. Tables map to servers by database name (or hostName).
  Control-M Automation API jobs-as-code: folders with Job:Database:SQLScript | StoredProcedure | EmbeddedQuery and
            Job:Command, Flow sequences, eventsToWaitFor/eventsToAdd. ConnectionProfile DatabaseName maps a job to a server.
  Cognos    FM models (query subjects), data modules, PowerCubes, reports (manual_translation_required=true).
Writes
  estate/manifest.json      + "nodes" (non-database nodes), "edges" [{from, to, type}], "unresolved", "cognos_manual"
  estate/discovery_summary.json   per-server counts, BI/scheduler totals, complexity tiers, unsupported items (Slack + ASK gate)
  clusters/<c>/etl_calls/<schema>.sql   CALL harness from the Control-M procedure jobs (Phase 6 and the dbt run_procedure_calls)
Edge types: report_to_datasource, datasource_to_table, report_to_table, job_to_table, job_to_proc, flow_order, event_wait,
            cognos_report_to_package, cognos_package_to_table, cube_to_table, cube_to_job."""
import os, re, sys, json, argparse, collections
import multicluster as MC
ap = argparse.ArgumentParser()
ap.add_argument("--tableau", default="metadata/tableau.json"); ap.add_argument("--controlm", default="metadata/controlm.json")
ap.add_argument("--cognos", default="metadata/cognos.json"); ap.add_argument("--scripts-dir"); a = ap.parse_args()
man = json.load(open("estate/manifest.json"))
DBC = {v["database"].lower(): c for c, v in man["clusters"].items() if v.get("database")}
HOSTC = {(v.get("host") or "").lower(): c for c, v in man["clusters"].items() if v.get("host")}
objs, known, text = {}, collections.defaultdict(set), {}
for app, A in man["apps"].items():
    c, s = A["source_cluster"], A["schema"].lower()
    for t in A["tables"]: objs[MC.db_id(c, s, t["table"])] = ("TABLE", app); known[c].add((s, t["table"].lower()))
    for e in A["etl"]:
        for o in {e["object"], e.get("output") or e["object"]}:
            objs[MC.db_id(c, s, o)] = (e["kind"], app); known[c].add((s, o.lower()))
nodes, edges, unresolved = {}, [], []
def edge(f, t, ty):
    if f and t: edges.append({"from": f, "to": t, "type": ty})
def resolve(cluster, schema, name, source):
    i = MC.db_id(cluster, schema, name) if cluster else None
    if i and i in objs: return i
    unresolved.append({"source": source, "cluster": cluster, "object": f"{schema}.{name}"}); return None
_DBN = collections.Counter(v["database"].lower() for v in man["clusters"].values() if v.get("database"))
def cluster_of(db=None, host=None):
    # host first: several servers can share a database name (e.g. "prod"); a database name maps only when it is unique
    c = HOSTC.get((host or "").lower())
    if c: return c
    d = (db or "").lower()
    if "/" in d: c_, _, d = d.partition("/"); return c_ if c_ in man["clusters"] else None   # "<server>/<database>" form
    return DBC.get(d) if _DBN.get(d, 0) == 1 else None

# ---------------- Tableau ----------------
tb = MC.load_json(a.tableau)
n_tab = collections.Counter()
if tb:
    d = tb.get("data", tb)
    def tables_of(ds, src):
        ids = set()
        for t in ds.get("upstreamTables", []):
            db = t.get("database") or {}
            ids.add(resolve(cluster_of(db.get("name"), db.get("hostName")), t.get("schema", ""), t["name"], src))
        for cs in ds.get("customSQLTables", []):
            db = cs.get("database") or {}; c = cluster_of(db.get("name"), db.get("hostName")) or next(
                (cluster_of(t["database"].get("name"), t["database"].get("hostName")) for t in cs.get("tables", []) if t.get("database")), None)
            for t in cs.get("tables", []): ids.add(resolve(c, t.get("schema", ""), t["name"], src + " (custom SQL)"))
            if c and not cs.get("tables"):
                for s, o in MC.sql_refs(cs.get("query", ""), None, known[c])["reads"]: ids.add(MC.db_id(c, s, o))
        return ids - {None}
    for p in d.get("publishedDatasources", []):
        pid = f"tableau:datasource:{p['name']}".lower(); nodes[pid] = {"kind": "TABLEAU_DATASOURCE", "name": p["name"], "project": p.get("projectName")}
        n_tab["published_datasources"] += 1
        for t in tables_of(p, pid): edge(pid, t, "datasource_to_table")
    for w in d.get("workbooks", []):
        wid = f"tableau:workbook:{w['name']}".lower(); n_tab["workbooks"] += 1
        nodes[wid] = {"kind": "TABLEAU_WORKBOOK", "name": w["name"], "project": w.get("projectName"), "views": len(w.get("views", [])),
                      "view_count": w.get("viewCount"), "last_viewed": w.get("lastViewedAt")}
        for ds in w.get("embeddedDatasources", w.get("datasources", [])):
            n_tab["embedded_datasources"] += 1; n_tab["custom_sql"] += len(ds.get("customSQLTables", []))
            for t in tables_of(ds, wid): edge(wid, t, "report_to_table")
            for u in ds.get("upstreamDatasources", []): edge(wid, f"tableau:datasource:{u['name']}".lower(), "report_to_datasource")

# ---------------- Control-M ----------------
ctm = MC.load_json(a.controlm); calls = collections.defaultdict(list); n_ctm = collections.Counter()
if ctm:
    prof = {k: cluster_of(v.get("DatabaseName"), v.get("Host")) for k, v in ctm.items() if isinstance(v, dict) and str(v.get("Type", "")).startswith("ConnectionProfile")}
    ev_by = {}
    folders = {f: F for f, F in ctm.items() if isinstance(F, dict) and F.get("Type") == "Folder"}
    for f, F in folders.items():
        for j, d in F.items():
            if isinstance(d, dict) and str(d.get("Type", "")).startswith("Job"):
                for e in (d.get("eventsToAdd") or {}).get("Events", []): ev_by[e["Event"]] = f"controlm:{f}/{j}".lower()
    for f, F in folders.items():
        for j, d in F.items():
            if not (isinstance(d, dict) and str(d.get("Type", "")).startswith("Job")): continue
            jid = f"controlm:{f}/{j}".lower(); c = prof.get(d.get("ConnectionProfile")); ty = d["Type"]; n_ctm[ty] += 1
            nodes[jid] = {"kind": "CONTROLM_JOB", "name": j, "folder": f, "job_type": ty, "cluster": c, "when": d.get("When") or F.get("When")}
            if ty.endswith("StoredProcedure"):
                p = resolve(c, d["Schema"], d["StoredProcedure"], jid); edge(jid, p, "job_to_proc")
                for ps in d.get("x-ParameterSets") or [[x.get("Value") for x in d.get("Parameters", [])]]:
                    calls[(c, d["Schema"])].append(f"CALL {d['Schema']}.{d['StoredProcedure']}(" + ", ".join("NULL" if v is None else "'" + str(v).replace("'", "''") + "'" for v in ps) + ");")
            elif ty.endswith("SQLScript"):
                parts = d["SQLScript"].replace("\\", "/").split("/"); s, fn = parts[-2], parts[-1]
                cand = [os.path.join(a.scripts_dir, s, fn)] if a.scripts_dir else []
                cand += [f"clusters/{c}/seed/scripts/{s}/{fn}"]
                path = next((x for x in cand if os.path.exists(x)), None)
                if path:
                    r = MC.sql_refs(open(path).read(), s.lower(), known[c] if c else set())
                    for x in r["creates"] | r["writes"]: edge(jid, resolve(c, *x, jid), "job_to_table")
                    for x in r["reads"]: edge(jid, MC.db_id(c, *x), "job_to_table")
                else:
                    o = next((o for (cc, ss, o) in [(i.split(":")[1], *i.split(":")[2].split(".", 1)) for i in objs] if cc == c and ss == s.lower() and fn.endswith(f"_{o}.sql")), None)
                    edge(jid, resolve(c, s, o or fn, jid), "job_to_table")
            elif ty.endswith("EmbeddedQuery"):
                for x in MC.sql_refs(d.get("Query", ""), None, known[c] if c else set())["reads"]: edge(jid, MC.db_id(c, *x), "job_to_table")
            for e in (d.get("eventsToWaitFor") or {}).get("Events", []): edge(jid, ev_by.get(e["Event"]), "event_wait")
        seq = (F.get("Flow") or {}).get("Sequence", [])
        for x, y in zip(seq, seq[1:]): edge(f"controlm:{f}/{y}".lower(), f"controlm:{f}/{x}".lower(), "flow_order")
    for (c, s), cl in calls.items():
        if not c: continue
        os.makedirs(f"clusters/{c}/etl_calls", exist_ok=True); open(f"clusters/{c}/etl_calls/{s}.sql", "w").write("\n".join(cl) + "\n")
        os.makedirs("etl_calls", exist_ok=True); open(f"etl_calls/{s}.sql", "w").write("\n".join(cl) + "\n")

# ---------------- Cognos ----------------
cg = MC.load_json(a.cognos); manual = []; n_cg = collections.Counter()
if cg:
    dsc = {d["name"]: cluster_of(d.get("database"), d.get("host")) for d in cg.get("datasources", [])}
    pkg = {}
    for m in cg.get("fm_models", []):
        nid = f"cognos:fm_model:{m['name']}".lower(); pkg[m["package"]] = nid; n_cg["fm_models"] += 1
        nodes[nid] = {"kind": "COGNOS_FM_MODEL", "name": m["name"], "package": m["package"], "manual_translation_required": True}
        for q in m.get("query_subjects", []): edge(nid, resolve(dsc.get(m["datasource"]), q["source_schema"], q["source_object"], nid), "cognos_package_to_table")
    for m in cg.get("data_modules", []):
        nid = f"cognos:data_module:{m['name']}".lower(); pkg[m["name"]] = nid; n_cg["data_modules"] += 1
        nodes[nid] = {"kind": "COGNOS_DATA_MODULE", "name": m["name"], "manual_translation_required": True}
        for t in m.get("tables", []): edge(nid, resolve(dsc.get(m["datasource"]), t["source_schema"], t["source_object"], nid), "cognos_package_to_table")
    for p in cg.get("powercubes", []):
        nid = f"cognos:powercube:{p['name']}".lower(); pkg[p["name"]] = nid; n_cg["powercubes"] += 1
        nodes[nid] = {"kind": "COGNOS_POWERCUBE", "name": p["name"], "manual_translation_required": True}
        edge(nid, resolve(dsc.get(p["datasource"]), p["source_schema"], p["source_object"], nid), "cube_to_table")
        if p.get("refresh_job"): edge(nid, f"controlm:{p['refresh_job']}".lower(), "cube_to_job")
    for r in cg.get("reports", []):
        nid = f"cognos:report:{r['name']}".lower(); n_cg["reports"] += 1
        nodes[nid] = {"kind": "COGNOS_REPORT", "name": r["name"], "runs_90d": r.get("runs_90d"), "last_run": r.get("last_run"), "manual_translation_required": True}
        edge(nid, pkg.get(r["package"]), "cognos_report_to_package")
    manual = sorted(i for i, n in nodes.items() if n.get("manual_translation_required"))
edges = [e for e in edges if e["to"] in objs or e["to"] in nodes]
man.update({"nodes": nodes, "edges": edges, "unresolved": unresolved, "cognos_manual": manual})
json.dump(man, open("estate/manifest.json", "w"), indent=1)

# ---------------- discovery summary (Slack + ASK gate) ----------------
disc = MC.load_json("estate/discovery.json", {})
tiers = collections.defaultdict(collections.Counter); kinds = collections.defaultdict(collections.Counter)
for app, A in man["apps"].items():
    c = A["source_cluster"]
    for t in A["tables"]: tiers[c][MC.complexity("TABLE", table=t)[0]] += 1; kinds[c]["tables"] += 1
    for e in A["etl"]:
        f = f"{A['etl_dir']}/{e['file']}"; txt = open(f).read() if e.get("file") and os.path.exists(f) else ""
        tiers[c][MC.complexity(e["kind"], txt)[0]] += 1; kinds[c][e["kind"].lower()] += 1
summary = {"clusters": {c: {"database": v["database"], "objects": dict(kinds[c]), "rows": disc.get("clusters", {}).get(c, {}).get("rows"),
                            "complexity": dict(tiers[c])} for c, v in man["clusters"].items()},
           "tableau": dict(n_tab), "controlm": dict(n_ctm), "cognos": dict(n_cg),
           "edges": dict(collections.Counter(e["type"] for e in edges)), "unresolved_references": len(unresolved),
           "unsupported": {"types": disc.get("total", {}).get("unsupported_types", 0), "manual_udfs": disc.get("total", {}).get("manual_udfs", 0),
                           "cognos_manual": len(manual)},
           "procedure_calls_from_controlm": sum(len(v) for v in calls.values())}
summary["total"] = {"objects": sum(sum(v["objects"].values()) for v in summary["clusters"].values()),
                    "complexity": dict(sum((collections.Counter(v["complexity"]) for v in summary["clusters"].values()), collections.Counter()))}
json.dump(summary, open("estate/discovery_summary.json", "w"), indent=1)
for c, v in summary["clusters"].items(): print(f"[INGEST] {c:10s} objects={v['objects']} complexity={v['complexity']}")
print(f"[INGEST] tableau={dict(n_tab)} controlm_jobs={sum(n_ctm.values())} cognos={dict(n_cg)}")
print(f"[INGEST] edges={len(edges)} {summary['edges']} unresolved={len(unresolved)} cognos_manual={len(manual)} proc_calls={summary['procedure_calls_from_controlm']}")
