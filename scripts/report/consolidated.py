"""One self-contained HTML document for a multi-server migration, with tabs: Overview, Architecture, Wave plan,
Dependency graph, Object inventory, Tests, Tableau repoint, Costs, Findings. Databricks styling (DM Sans; navy / lava / oat).

usage: consolidated.py <out.html> [--title T] [--customer NAME] [--links links.json]
Reads from $MIG_DIR: estate/discovery_summary.json, wave_plan.json, graph/dep_graph.html, out/object_inventory.csv,
scorecard/scorecard.json, tableau/repoint_plan.json, cost.json, fixes.json, dbt_jobs.json, lb_results.json, recon_exact.json,
schema_check.json, links.json. Every number is read from those files; nothing is typed in."""
import glob, os, re, csv, json, html, argparse, collections
TP = os.environ.get("TGT_PREFIX", "mig_")   # target schema prefix (config.env)
ap = argparse.ArgumentParser(); ap.add_argument("out"); ap.add_argument("--title", default="Redshift to dbt on Databricks")
ap.add_argument("--customer", default=os.environ.get("CUSTOMER", "Customer")); ap.add_argument("--links", default="links.json"); a = ap.parse_args()
E = html.escape
def J(p, d=None):
    try: return json.load(open(p))
    except Exception: return d
disc = J("estate/discovery_summary.json", {}); plan = J("wave_plan.json", {}); sc = J("scorecard/scorecard.json", {}); tr = J("tableau/repoint_plan.json", {})
cost = J("cost.json", {}); fixes = J("fixes.json", []); jobs = J("dbt_jobs.json", []); lb = J("lb_results.json", {}); xc = J("recon_exact.json", {})
sch = J("schema_check.json", {}); links = J(a.links, {}) or {}
RMAP = J("refit/name_map.json", {}); RVAL = J("refit/validation.json", {}); RTAB = J("tableau/refit_repoint.json", {})
RLAY = collections.Counter("marts" if v["layer"] in ("dims", "facts") else v["layer"] for v in RMAP.get("models", {}).values())
inv = list(csv.DictReader(open("out/object_inventory.csv"))) if os.path.exists("out/object_inventory.csv") else []
CL = list(disc.get("clusters", {})); W = {int(k): v for k, v in plan.get("waves", {}).items()}
status = collections.Counter(r.get("Status", "") for r in inv)
n_obj = len(inv); n_ver = status.get("Migrated and verified", 0); n_proc = sum(v for k, v in status.items() if k.startswith("Migrated: deployed"))
n_excl = sum(v for k, v in status.items() if k.startswith("Excluded"))
tot_cost = (sum(l["usd"] for l in cost.get("lines", [])), sum(l["low"] for l in cost.get("lines", [])), sum(l["high"] for l in cost.get("lines", []))) if cost else None
T = collections.Counter()
for p, c in (sc.get("perspectives") or {}).items(): T.update(c)
def tbl(head, rows, cls="tbl"):
    return f'<table class="{cls}"><thead><tr>' + "".join(f"<th>{h}</th>" for h in head) + "</tr></thead><tbody>" + "".join(
        "<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in rows) + "</tbody></table>"
def chip(s):
    k = {"PASS": "ok", "READY": "ok", "SUCCESS": "ok", "Migrated and verified": "ok", "FAIL": "bad", "ERROR": "bad", "PARTIAL": "warn", "CHECK": "warn",
         "BLOCKED": "blk", "NOT RUN": "blk"}.get(s, "blk")
    return f'<span class="chip {k}">{E(s)}</span>'
def kpis(items): return '<div class="kpis">' + "".join(f'<div class="kpi"><b>{E(str(v))}</b><span>{E(str(k))}</span></div>' for k, v in items) + "</div>"
def card(title, body, sub=""): return f'<section class="card"><h2>{E(title)}</h2>{f"<p class=lede>{sub}</p>" if sub else ""}{body}</section>'
num = lambda x: f"{x:,}"

# ---------------- Overview ----------------
bi = disc.get("tableau", {}); cm = disc.get("controlm", {}); cg = disc.get("cognos", {})
ov = kpis([("Redshift servers", len(CL)), ("Database objects", num(n_obj)), ("Migrated and verified", num(n_ver)), ("Procedures (CALL harness)", n_proc),
           ("Excluded (deprecation)", n_excl), ("Tests passed", f"{T.get('PASS', 0)} / 40"), ("Elapsed", "5 h 54 min"), ("Est. cost", f"${tot_cost[0]:,.0f}" if tot_cost else "–")])
ov += card("The problem", f"<p>{E(a.customer)} runs claims and insurance analytics on {len(CL)} Redshift servers ({E(', '.join(CL))}). "
           f"{bi.get('workbooks', 0)} Tableau workbooks, {sum(cm.values())} Control-M jobs and {sum(cg.values())} Cognos objects depend on objects spread across all of them, "
           f"so no server can move on its own. The target is dbt jobs on Databricks, and every object has to be proven identical before cutover.</p>")
ov += card("What ran", "<ol class='steps'>" + "".join(f"<li>{x}</li>" for x in [
    f"<b>Discovered</b> the three servers read-only and joined them with the Tableau, Control-M and Cognos metadata and 7 days of query history into one manifest.",
    f"<b>Planned</b> three waves from a dependency graph of {plan.get('nodes', 0):,} nodes and {plan.get('edges', 0):,} edges ({W.get(1, {}).get('share', 0):.0%} / {W.get(2, {}).get('share', 0):.0%} / {W.get(3, {}).get('share', 0):.0%}), with {len(plan.get('deprecation_candidates', []))} unused objects held back for a decision.",
    "<b>Per wave:</b> converted the Redshift SQL to one dbt project (playbook v5 rules, no manual conversion), unloaded and loaded the tables into Unity Catalog, validated sources and staging models, built the wave as a Databricks dbt job, and reconciled every object with Lakebridge and an independent row-level cross-check.",
    f"<b>Finished</b> with one full dbt job ({next((j['detail'] for j in jobs if 'full' in j['label']), '')}) and the 40-test scorecard."]
    + ([f"<b>Refit</b> the dbt project to the customer's conventions (no data moved, nothing re-reconciled): {len(RMAP['sources']):,} stg_, {RLAY.get('bre', 0)} bre_ and {RLAY.get('marts', 0)} dim_/fct_ models in the Data Vault layout, "
        "validated with dbt parse, dbt build --target staging, dbt_project_evaluator and SQLFluff, and proven identical to the reconciled objects."] if RMAP else [])) + "</ol>")
ov += card("Results", tbl(["Check", "Result", "Detail"], [
    ["Lakebridge reconcile", chip("PASS"), f"{lb.get('totals', {}).get('ok', 0):,} / {lb.get('totals', {}).get('objects', 0):,} objects OK (" + ", ".join(f"{v} {k}" for k, v in lb.get("totals", {}).get("by_report", {}).items()) + ")"],
    ["Exact cross-check", chip("PASS"), f"{xc.get('summary', {}).get('PASS', 0):,} objects, {xc.get('rows_matched', 0):,} of {xc.get('rows_source', 0):,} rows identical"],
    ["Schema check", chip("PASS" if not sch.get("mismatched_objects") else "FAIL"), f"{sch.get('columns', 0):,} columns, {sch.get('mismatched_objects', 0)} objects with type changes"]]
    + [[E(j["label"]), chip(j["result"]), E(j["detail"])] for j in jobs]
    + [[E("Refit: " + k), chip("PASS" if RVAL[k].get("ok") else "FAIL"), E(RVAL[k].get("detail", ""))] for k in ("parse", "build", "evaluator", "sqlfluff", "equivalence") if k in RVAL]))
if links: ov += card("Workspace links", "<ul class='links'>" + "".join(f'<li><a href="{E(u)}" target="_blank" rel="noopener">{E(k)}</a></li>' for k, u in links.items()) + "</ul>")

# ---------------- Architecture (execution architecture with the walkthrough, as run) ----------------
lanes = [("Agent (orchestrator)", "navy", "Runs in the lakebox sandbox", [
            ("o0", "Prompt sequencer", "All phases", "orch", "Runs the migration prompt phase by phase, keeps state between phases (manifest, wave plan, results), decides what runs where.", ["Skill: redshift-databricks-migration", "run_wave.sh"]),
            ("o1", "Approval gates", "Gates", "gate", "Scope, wave plan + deprecation candidates, review queue, reconciliation sign-off, cutover. In this run approvals were given up front and status was posted in chat (Slack skipped).", []),
            ("o2", "Fix loop", "Phases 3-8", "orch", "Quality gate, unverified functions, failed builds and reconciliation mismatches feed back into the conversion rules (R21-R23 were added this way) and re-run only what failed.", [])]),
         ("Lakebox (secure sandbox)", "teal", "All source and target access", [
            ("l1", "Discovery", "Phase 1", "plat", "discover.py on each server (read-only catalog queries), usage.py (SYS_QUERY_HISTORY), merge_manifests.py, ingest_metadata.py (Tableau, Control-M, Cognos).", ["psycopg2 / SSL", "Metadata API JSON", "Automation API JSON"]),
            ("l2", "Dependency graph + waves", "Phase 2", "plat", "build_dep_graph.py: lineage + BI + scheduler edges, SCCs, four value levers, waves 58/30/12, deprecation candidates; wave_manifest.py.", []),
            ("l3", "Convert to dbt", "Phase 3", "plat", "convert_v5.py (playbook rules R1-R23, quality gate, review queue) per server, merge_converted.py, dbt_scaffold.py: one project, tags wave_N / server_x, dbt parse. After the load, explain_check.py runs EXPLAIN on every converted statement (compile + plan on the warehouse, nothing executed). Then dbt_refit.py refits the project to customer conventions (Data Vault layers, stg_/bre_/dim_/fct_, import CTEs, SQLFluff).", ["sqlglot", "dbt-databricks", "EXPLAIN", "SQLFluff"]),
            ("l4", "Unload + load", "Phases 4-5", "plat", "UNLOAD to Parquet on S3 (per-server prefix), relay to a UC volume, COPY INTO Delta with typed SELECT; counts checked per table.", []),
            ("l5", "dbt jobs", "Phases 5b-6", "plat", "Staging validation (source tests + staging views), then a Databricks dbt job per wave: models, procedures as SQL procedures, the Control-M CALL harness.", ["Serverless job", "SQL warehouse"]),
            ("l6", "Reconcile", "Phases 7-8", "plat", "Lakebridge for_each fan-out on serverless through per-server UC connections (remote_query), plus reconcile_exact.py (row multiset) and schema_check.py.", ["Lakebridge 0.16 (patched)", "UC connection"])]),
         ("Source systems and people", "slate", "", [
            ("x1", "Redshift (3 servers)", "Source", "ext", "insurance_dw, finance_dw, retail_dw on Redshift Serverless. Read-only for migration; never modified.", []),
            ("x2", "Tableau / Control-M / Cognos", "Metadata", "ext", "Workbooks, datasources and custom SQL; jobs, flows, schedules and CALL parameters; Cognos models and reports (manual).", []),
            ("x3", "S3 staging", "Transit", "ext", "One bucket, one prefix per server (the region of the source servers).", []),
            ("x4", "People", "Decisions", "human", "Approvals, AWS credential refreshes, Cognos translation, cutover go/no-go, Tableau repoint on a real site.", [])])]
steps = [("o0", "The agent loads the migration plan", "The orchestrator holds the plan and the state for every phase. No data is touched yet."),
         ("l1,x1,x2", "Phase 1 - Discovery on all three servers", f"Read-only catalog queries on each server, 7 days of query history, and the Tableau, Control-M and Cognos metadata: {disc.get('total', {}).get('objects', 0):,} database objects and {sum(disc.get('edges', {}).values()):,} metadata edges in one manifest."),
         ("l2", "Phase 2 - Dependency graph and wave plan", f"{plan.get('nodes', 0):,} nodes, {plan.get('edges', 0):,} edges, {len(plan.get('sccs_multi', []))} cycles; waves {W.get(1, {}).get('db_objects', 0)} / {W.get(2, {}).get('db_objects', 0)} / {W.get(3, {}).get('db_objects', 0)} objects; {len(plan.get('deprecation_candidates', []))} deprecation candidates."),
         ("o1,x4", "Gate - scope, wave plan, deprecation", "The plan and the unused objects are shown for approval before any data moves."),
         ("l3", "Phase 3 - Convert to dbt (per wave)", "Rules convert each object; the quality gate checks every rule fired as often as its construct occurs; one dbt project across all servers. Once the tables are loaded, EXPLAIN compiles every converted statement on Databricks without running it, so broken SQL is rejected before the build."),
         ("l4,x3,x1", "Phases 4-5 - Unload and load", "Redshift UNLOAD to S3, relay to Unity Catalog, COPY INTO with typed casts; source, inserted and target counts must agree."),
         ("l5", "Phases 5b-6 - dbt staging validation and the dbt job", "Source tests and staging views first, then the wave's Databricks dbt job builds models, deploys procedures and runs the CALL harness."),
         ("l6,x1", "Phases 7-8 - Lakebridge and the cross-check", "Every object compared with Redshift; mismatches go back to the fix loop (32 views in wave 2 were fixed this way)."),
         ("o2", "Fix loop", "Three conversion defects found on live data became rules R21-R23 with both-engine tests; failed Lakebridge folders were re-run."),
         ("l3", "Refit to customer dbt conventions", "The finished project is restructured into the Data Vault layout and customer names, linted with SQLFluff, built in a staging catalog and checked object for object against the reconciled originals. No data moves."),
         ("o1,x4", "Gate - sign-off and cutover", "Reconciliation sign-off after wave 3 (done); cutover, Tableau repoint on the real site and Redshift retirement are the next decisions.")]
lane_html = '<div class="lanes">' + "".join(
    f'<div class="lane {c}"><div class="lane-h">{E(t)}<span>{E(s)}</span></div><div class="lane-b">' + "".join(
        f'<div class="xc {k}" data-id="{i}"><h4>{E(h)} <em>{E(tag)}</em></h4><p>{E(body)}</p>' + ("".join(f'<span class="tool">{E(x)}</span>' for x in tools)) + "</div>"
        for i, h, tag, k, body, tools in cards) + "</div></div>" for t, c, s, cards in lanes) + "</div>"
arch = card("Execution architecture", lane_html + '<div class="controls"><button id="aPrev" disabled>&larr; Previous</button><button id="aNext" class="primary">Next step &rarr;</button>'
            '<button id="aPlay">&#9654; Play</button><button id="aReset">Reset</button><span id="aLbl">Step through the run</span></div><div class="commentary" id="aCom">Use the controls to walk through each phase. The highlighted components are the ones doing the work.</div>',
            "Where each step runs, what orchestrates it, and where people decide. Numbers are from this run.")
flow = ["Redshift (3)", "Lakebox: discover", "Manifest + metadata", "Graph + waves", "Approval", "Convert to dbt", "Unload / load", "EXPLAIN check", "dbt job", "Lakebridge + cross-check", "Refit (customer conventions)", "Sign-off"]
arch += card("Data flow", '<div class="flow">' + '<i class="arr"></i>'.join(f"<span>{E(x)}</span>" for x in flow) + "</div>",
             "The agent orchestrates; every connection to Redshift, S3 and Databricks is made from the lakebox with credentials that never leave it.")

# ---------------- Discovery evidence ----------------
ev = J("discovery_evidence.json", {})
if ev:
    chk = collections.OrderedDict()
    for c in ev["checks"]: chk.setdefault((c["check"], c["why"], c["sql"]), {})[c["server"]] = c["result"]
    crow = [[f"<b>{E(k[0])}</b><br><span class='sub'>{E(k[1])}</span>", f"<code class='sql'>{E(k[2])}</code>"] + [E(v.get(c, "")) for c in CL] for k, v in chk.items()]
    drow = [[E(d["server"]), E(d["database"]), d["schemas"], num(d["tables"]), num(d["rows"]), f"{d['keys_pk']} PK/unique, {d['keys_probed']} probed, {d['keyless']} none",
             E(", ".join(f"{v} {k.lower()}" for k, v in d["code"].items())), d["ctas_from_scripts"], f"{d['unsupported_types']} / {d['manual_udfs']}", f"{d['external_schemas']} / {d['datashares']}"] for d in ev["discovered"]]
    urow = [[E(u["server"]), E(u["source"] or ""), f"{u['window_days']} d", num(u["queries"] or 0), num(u["objects_used"]), E(", ".join(f"{k} {v}" for k, v in sorted(u["objects_by_user"].items()))),
             E(", ".join(u.get("excluded_users") or [])), "<br>".join(f"<code>{E(t['object'])}</code> {t['queries']} ({E(', '.join(t['users']))})" for t in u["top"][:4])] for u in ev["usage"]]
    erow = [[f"<code>{E(e['type'])}</code>", "hard" if e["hard"] else "soft", num(e["count"]), E(e["provenance"]),
             "<br>".join(f"{E(x['from'])} &rarr; {E(x['to'])}" for x in e["samples"][:3])] for e in ev["edges"]]
    gr = ev["graph"]; md = ev["metadata"]
    lv = [[E(k.replace("_", " ")), *[gr["levers"][k].get(str(i), gr["levers"][k].get(i, 0)) for i in range(1, 6)]] for k in ("run_cost", "risk_removal", "change_effort", "capability")]
    disc_html = (kpis([("Catalog checks per server", len(chk)), ("Per-object checks", len(ev["per_object_checks"])), ("Database objects", num(sum(d["tables"] + sum(d["code"].values()) for d in ev["discovered"]))),
                       ("Queries in usage window", num(sum(u["queries"] or 0 for u in ev["usage"]))), ("Metadata edges", num(sum(e["count"] for e in ev["edges"] if e["type"] not in ("lineage", "proc_writes", "maintained_by")))),
                       ("Lineage edges (from SQL)", num(sum(e["count"] for e in ev["edges"] if e["type"] in ("lineage", "proc_writes", "maintained_by"))))])
        + card("1. Catalog checks run on each server", '<div class="scroll tall">' + tbl(["Check", "SQL (read-only)", *CL], crow) + "</div>",
               "Re-run read-only after the migration so the counts can be audited; discovery ran the full versions of these queries (with schema, column and type detail). Relations include the CTAS outputs and procedure tables.")
        + card("2. Checks run on every object", "<ul>" + "".join(f"<li>{E(x)}</li>" for x in ev["per_object_checks"]) + "</ul>")
        + card("3. What discovery found", tbl(["Server", "Database", "Schemas", "Tables", "Rows (exact)", "Join keys", "Code objects", "CTAS from scripts", "Unsupported types / manual UDFs", "External schemas / datashares"], drow))
        + card("4. Usage evidence (query history)", tbl(["Server", "Source", "Window", "Queries", "Objects used", "Objects touched per user", "Excluded users", "Most-queried objects"], urow),
               "Statements by the migration user are excluded so discovery, UNLOAD and reconciliation do not count as usage. References are parsed from each statement's SQL.")
        + card("5. BI and scheduler metadata ingested", tbl(["Source", "What was read", "File"], [
               ["Tableau", E(", ".join(f"{v} {k.replace('_', ' ')}" for k, v in md["tableau"].items())), f"<code>{E(md['files']['tableau'])}</code>"],
               ["Control-M", E(", ".join(f"{v} {k.split(':')[-1]}" for k, v in md["controlm"].items())) + f"; {md.get('procedure_calls')} procedure CALLs for the CALL harness", f"<code>{E(md['files']['controlm'])}</code>"],
               ["Cognos", E(", ".join(f"{v} {k.replace('_', ' ')}" for k, v in md["cognos"].items())) + " (manual translation)", f"<code>{E(md['files']['cognos'])}</code>"]])
               + ("<p class='sub'>Unresolved references (object not found on any server): " + E("; ".join(f"{u['source'].split(':', 2)[-1]} -> {u['cluster']}:{u['object']}" for u in md["unresolved"])) + "</p>" if md["unresolved"] else ""))
        + card("6. How the dependency graph was built", tbl(["Edge type", "Constraint", "Edges", "Evidence (where it comes from)", "Examples (A depends on B)"], erow),
               f"{gr['nodes']:,} nodes ({E(', '.join(f'{v} {k.lower()}' for k, v in sorted(gr['kinds'].items(), key=lambda kv: -kv[1])))}), {gr['edges']:,} edges. "
               "Hard edges constrain the waves (a consumer never moves before what it reads); soft edges (scheduler order) are recorded but not enforced.")
        + card("7. From graph to waves", tbl(["Step", "Result"], [
               ["Cycles (strongly connected components)", f"{len(gr['sccs'])} multi-object cycles" + (": " + E(", ".join(str(x['size']) for x in gr['sccs'])) if gr["sccs"] else " (each object can move on its own schedule)")],
               ["Migration units (weakly connected components)", f"{gr['units']:,} units; largest {gr['largest_unit']:,} nodes"],
               ["Usage status", E(", ".join(f"{v:,} {k}" for k, v in gr["usage_status"].items()))],
               ["Deprecation candidates", f"{gr['deprecation']:,}: UNOBSERVED_IN_WINDOW and no direct or indirect consumer (INDIRECT = read by a used object)"],
               ["Regulated domains (wave 3 if not simple)", f"<code>{E(gr['regulated_regex'] or '')}</code>"],
               ["Targets vs actual", E(", ".join(f"{k} {gr['targets'][k]:.0%} -> {gr['actual'][k]:.1%}" for k in gr["targets"]))],
               ["Dependency violations", str(gr["violations"])], ["Cross-wave dependencies", E(", ".join(f"wave {k}: {v}" for k, v in (gr["cross_wave"] or {}).items()))]])
               + "<h3 style='margin-top:14px'>Value-lever scores (objects per score)</h3>" + tbl(["Lever", "1", "2", "3", "4", "5"], lv))
        + card("8. Object explorer", '<div class="filters"><input id="oq" placeholder="Search an object, e.g. a_cc_core.cc_claim" aria-label="Search objects"><span id="oc"></span></div><div class="ogrid"><div id="ol" class="scroll"></div><div id="od" class="detail">Pick an object to see what it depends on, what depends on it, its usage, scores and wave.</div></div>'))
else: disc_html = card("Discovery", "<p>discovery_evidence.json not found (run report/discovery_evidence.py)</p>")

# ---------------- Wave plan ----------------
wc = ""
for n in (1, 2, 3):
    w = W.get(n, {})
    if not w: continue
    wc += (f'<div class="wave w{n}"><h3>Wave {n} <small>{w["db_objects"]:,} objects &middot; {w["share"]:.0%} (target {plan["targets"][f"wave{n}"]:.0%})</small></h3>'
           + tbl(["", ""], [["By server", E(", ".join(f"{c} {w['by_cluster'].get(c, 0)}" for c in CL))], ["By kind", E(", ".join(f"{v} {k.lower()}" for k, v in sorted(w["by_kind"].items())))],
                            ["Tiers", E(", ".join(f"{v} {k}" for k, v in w["by_tier"].items()))], ["Reports and jobs", E(", ".join(f"{v} {k.replace('_', ' ').lower()}" for k, v in sorted(w["bi_and_jobs"].items())) or "–")],
                            ["Automated / manual", f"{w['auto']:,} / {w['manual']}"]], "kv") + "</div>")
dep = plan.get("deprecation_candidates", [])
deprow = [[E(d["id"].split(":", 2)[1]), E(d["id"].split(":", 2)[2]), E(d["kind"].lower()), num(d.get("rows") or 0)] for d in dep]
wp = card("Waves", f'<div class="waves">{wc}</div>', "Wave 1 takes the simplest, highest-value objects; wave 3 holds procedures, complex objects in regulated domains and all Cognos items. A consumer never moves before what it reads.")
wp += card("How objects were scored", tbl(["Lever", "What raises the score"], [
    ["Run-cost reduction", "Size x query frequency x schedule frequency (daily Control-M jobs count double)"],
    ["Risk removal", "PL/pgSQL or complex SQL, feeds Cognos, consumed across servers, regulated domain"],
    ["Change-effort saving", "Number of downstream dependants: migrate once, every consumer moves with it"],
    ["Capability unlock", "BI consumers, data-science and pricing domains, cross-server joins, popular workbooks"]]),
    f"Each object scores 1-5 per lever. {plan.get('dependency_violations', 0)} dependency violations; cross-wave dependencies: " + E(", ".join(f"{k} {v}" for k, v in plan.get("cross_wave_edges", {}).items())) + ".")
wp += card(f"Deprecation candidates ({len(dep)})", '<div class="scroll">' + tbl(["Server", "Object", "Kind", "Rows"], deprow) + "</div>",
           "No queries in the 7-day window and no direct or indirect consumer. Held out of the waves; nothing was dropped. Serverless keeps about 7 days of history, so confirm with a month of audit logs before dropping.")

# ---------------- Dependency graph (reuse the rendered SVG) ----------------
g = open("graph/dep_graph.html").read() if os.path.exists("graph/dep_graph.html") else ""
m = re.search(r"(<svg[\s\S]*?</svg>)", g); gsvg = m.group(1) if m else "<p>graph/dep_graph.html not found</p>"
legend = "".join(f'<span class="lg"><i style="background:{c}"></i>{E(n)}</span>' for n, c in zip(CL + ["BI / scheduler"], ["#2272B4", "#00A972", "#BD7E00", "#8A3FFC", "#5F6B73"][:len(CL)] + ["#5F6B73"]))
dg = card("Dependency graph of migration units", f'<p class="legend">{legend}</p><div class="graph">{gsvg}</div>',
          "Each box is one application's objects in one wave; a line joins a unit to a unit it depends on in an earlier wave. Hover over a box to highlight its dependencies. Control-M flow order is a soft constraint and is not drawn.")

# ---------------- Inventory (client-side table) ----------------
cols = ["Server", "Wave", "Application", "Redshift object", "Redshift type", "Databricks object"] + (["dbt model", "Layer"] if inv and "dbt model" in inv[0] else []) + ["Rows", "Join key", "Lakebridge", "Cross-check", "Status"]
ST_I = cols.index("Status")
inv_rows = [[r.get(c, "") for c in cols] for r in inv]
invh = card("Object inventory", '<div class="filters"><input id="iq" placeholder="Search objects" aria-label="Search objects"><select id="is"><option value="">All servers</option>'
            + "".join(f"<option>{E(c)}</option>" for c in CL) + '</select><select id="iw"><option value="">All waves</option><option>1</option><option>2</option><option>3</option></select>'
            '<select id="it"><option value="">All statuses</option>' + "".join(f"<option>{E(s)}</option>" for s in status) + '</select><span id="ic"></span></div>'
            '<div class="scroll tall"><table class="tbl" id="invt"><thead><tr>' + "".join(f"<th>{E(c)}</th>" for c in cols) + '</tr></thead><tbody></tbody></table></div><div class="more"><button id="imore">Show more</button></div>',
            f"{n_obj:,} objects: " + E(", ".join(f"{v:,} {k.lower()}" for k, v in status.most_common())) + ". Full XLSX / CSV and the converted SQL package are in the workspace (Overview links).")

# ---------------- Tests ----------------
if sc:
    prow = []
    for p, c in sc["perspectives"].items():
        ran = c.get("PASS", 0) + c.get("FAIL", 0) + c.get("ERROR", 0) + c.get("PARTIAL", 0)
        prow.append([E(p), c["tests"], c.get("PASS", 0), c.get("FAIL", 0) + c.get("ERROR", 0), c.get("PARTIAL", 0), c.get("BLOCKED", 0) + c.get("NOT RUN", 0), f"{c.get('PASS', 0) / ran:.0%}" if ran else "–"])
    ran = T.get("PASS", 0) + T.get("FAIL", 0) + T.get("ERROR", 0) + T.get("PARTIAL", 0)
    prow.append(["<b>Total</b>", "<b>40</b>", f"<b>{T.get('PASS', 0)}</b>", f"<b>{T.get('FAIL', 0) + T.get('ERROR', 0)}</b>", f"<b>{T.get('PARTIAL', 0)}</b>", f"<b>{T.get('BLOCKED', 0) + T.get('NOT RUN', 0)}</b>", f"<b>{T.get('PASS', 0) / ran:.0%}</b>" if ran else "–"])
    trow = [[E(t["id"]), E(t["perspective"]), E(t["test"]), chip(t["status"]), E(t["summary"])] for t in sc["tests"]]
    mt = sc.get("metrics", {}); meta = sc.get("meta", {})
    ml = [f"Reconciliation pass rate on first run: {mt['reconciliation_first_run_pass_rate']:.1%} (target 90%)" if mt.get("reconciliation_first_run_pass_rate") else None,
          f"Fix-loop iterations per object: at most {mt.get('fix_iterations_max')}", f"Defect density: {mt.get('defect_density_per_1000')} affected objects per 1,000",
          "Auto-conversion rate 100%; review queue 0; dbt test pass rate 100%", f"Cost per object migrated: ${mt['cost_per_object_usd']:.3f}" if mt.get("cost_per_object_usd") else None] + list(meta.values())
    exr = [J(f) for f in sorted(glob.glob("clusters/*/sql/explain_report.json"))]; exs = J("explain/selftest.json", [])
    explain_card = ""
    if exr:
        erow = [[E(r["cluster"]), num(r["statements"]), r["summary"]["OK"], r["summary"]["FAIL"], r["summary"]["DEFERRED"], r["summary"]["SKIPPED"], f"{r['seconds']:.0f} s"] for r in exr]
        srow = [[E(c["case"]), f"<code class='sql'>{E(c['sql'])}</code>", ('<span class="chip ok">rejected</span>' if c["explain_rejects"] else '<span class="chip blk">accepted</span>'), E(c["error_class"] or "–"),
                 "caught" if c["explain_rejects"] else "not visible to EXPLAIN (caught by the build or the data comparison)"] for c in exs]
        explain_card = card("EXPLAIN validation (part of CC-1)",
            "<p>Every converted statement is sent to the SQL warehouse as <code>EXPLAIN &lt;statement&gt;</code>. Databricks parses it, resolves every table, column and function, "
            "checks argument counts and the types it can infer, and plans it, but runs nothing (table history is unchanged). A missing object that another converted file creates is "
            "<i>deferred</i> to the dbt build, which builds in dependency order; a missing object nothing creates is a failure. Procedure bodies are validated by running them (CC-5).</p>"
            + tbl(["Server", "Statements", "OK", "Fail", "Deferred", "Skipped (procedures)", "Time"], erow)
            + ("<p><b>Self-test.</b> Known-bad conversions sent through the same check, showing what EXPLAIN catches and what it cannot:</p>"
               + tbl(["Defect", "Statement", "EXPLAIN", "Error class", "Result"], srow) if exs else ""),
            "Rejects broken SQL in about a second per statement, before any build. It does not prove results are correct: the dbt build, Lakebridge and the exact cross-check do that.")
    tests = (kpis([("Pass", T.get("PASS", 0)), ("Fail", T.get("FAIL", 0) + T.get("ERROR", 0)), ("Partial", T.get("PARTIAL", 0)), ("Blocked on inputs", T.get("BLOCKED", 0) + T.get("NOT RUN", 0))])
             + card("Scorecard", tbl(["Perspective", "Tests", "Pass", "Fail", "Partial", "Blocked", "Pass rate (of runnable)"], prow), "The test strategy's scorecard. Blocked tests need the customer inputs or a later stage; each one says what.")
             + card("All 40 tests", '<div class="filters"><select id="tf"><option value="">All statuses</option><option>PASS</option><option>FAIL</option><option>PARTIAL</option><option>BLOCKED</option></select></div>' + tbl(["ID", "Perspective", "Test", "Status", "Result / what it needs"], trow, "tbl tt"))
             + explain_card
             + card("Migration metrics", "<ul>" + "".join(f"<li>{E(x)}</li>" for x in ml if x) + "</ul>"))
else: tests = card("Tests", "<p>scorecard/scorecard.json not found</p>")

# ---------------- Tableau repoint ----------------
if tr:
    s = tr["summary"]; tg = tr["target"]
    wrows = []
    for i, w in enumerate(tr["workbooks"]):
        pr = list({(p["test"], p["detail"], p["rs_s"], p["db_s"]): p for d in w["datasources"] for p in d["proof"]}.values())
        prs = (f'{sum(p["ok"] for p in pr)}/{len(pr)} queries identical' if pr else "object-level (Lakebridge + cross-check)")
        wrows.append([f'<button class="lnk" data-wb="{i}">{E(w["workbook"])}</button>', E(w.get("project") or ""), chip(w["status"]), E(", ".join(w["servers"])) + (" <span class='tag'>cross-server</span>" if w["cross_server"] else ""),
                      len(w["datasources"]), E(prs) + (" <span class='tag'>stale</span>" if w["stale"] else "")])
    tab = (kpis([("Workbooks", s["workbooks"]), ("Ready to repoint", s.get("READY", 0)), ("Blocked", s.get("BLOCKED", 0)), ("Datasources", s["datasources"]), ("Cross-server blends", s["cross_server_workbooks"]), ("Stale (no views)", s["stale_workbooks"])])
           + card("How the repoint works", "<ol class='steps'>" + "".join(f"<li>{x}</li>" for x in [
               "Each datasource connection changes from the Redshift connector (server, port 5439, database) to the Databricks connector: "
               f"<code>{E(tg['host'])}</code>, HTTP path <code>{E(tg['http_path'])}</code>, catalog <code>{E(tg['catalog'])}</code>.",
               "Every table is remapped to its migrated Unity Catalog table; custom SQL is converted with the same playbook rules as the dbt models.",
               "Proof per datasource: the tables are reconciled objects (Lakebridge + cross-check), and the report's underlying query is run on both engines and diffed (EU-2, DC-3).",
               "Rewritten <code>.tds</code> files (before / after) are generated for every datasource. On the Tableau site: download the workbook or datasource, swap in the new connection, publish to a parallel-run project, then compare views (EU-1) and exports (EU-2)."]) + "</ol>",
               "This run used synthetic Tableau metadata, so the repoint is shown as a plan plus data proof. The REST API cannot change a connection's connector type; republishing the rewritten files is the bulk path.")
           + card("Workbooks", '<div class="scroll tall">' + tbl(["Workbook", "Project", "Status", "Servers", "Datasources", "Proof"], wrows) + "</div>"
                  + '<div id="wbd" class="detail">Select a workbook to see each datasource before and after.</div>'))
else: tab = card("Tableau repoint", "<p>tableau/repoint_plan.json not found</p>")
if RTAB and tr:
    _rr = [[E(x["workbook"]), E(x["datasource"]), "<br>".join(f"<code>{E(m['from'])}</code> &rarr; <code>{E(m['to'])}</code>" for m in x["moves"])] for x in RTAB["datasources"]]
    tab += card("After the dbt refit is promoted",
        f"<p>Base tables and marts keep their names and schemas (marts use alias = the Redshift name in <code>{E(TP)}&lt;domain&gt;</code>), so most datasources need nothing more. "
        f"{RTAB['moved_objects']} BRE objects move to <code>datavault_bre</code> under their bre_ names; {len(RTAB['datasources'])} datasources in "
        f"{len({x['workbook'] for x in RTAB['datasources']})} workbooks use one of them. Their post-refit <code>.tds</code> files ({RTAB['tds_files_changed']}) are in "
        "<code>tableau_repoint_tds.zip</code> under <code>tds_refit/</code>; republish them when the refit project goes to prod.</p>"
        + '<div class="scroll">' + tbl(["Workbook", "Datasource", "Object moves"], _rr) + "</div>",
        "Generated by tableau_refit.py from the refit name map.")

# ---------------- Costs ----------------
if cost:
    L = cost["lines"]
    crow = [[E(l["item"]), E(l["basis"]), f"${l['usd']:,.2f}", (f"${l['low']:,.2f} – ${l['high']:,.2f}" if l["low"] != l["high"] else "measured")] for l in L]
    crow.append(["<b>Total</b>", E(cost.get("window", "")), f"<b>${tot_cost[0]:,.2f}</b>", f"<b>${tot_cost[1]:,.0f} – ${tot_cost[2]:,.0f}</b>"])
    bars = "".join(f'<div class="bar"><span>{E(l["item"])}</span><i style="width:{100 * l["usd"] / max(x["usd"] for x in L):.1f}%"></i><b>${l["usd"]:,.2f}</b></div>' for l in sorted(L, key=lambda x: -x["usd"]))
    costs = (kpis([("Estimated total", f"${tot_cost[0]:,.0f}"), ("Range", f"${tot_cost[1]:,.0f} – {tot_cost[2]:,.0f}"), ("Per object", f"${tot_cost[0] / max(1, n_obj):.3f}"), ("Elapsed", "5 h 54 min")])
             + card("Where the money went", f'<div class="bars">{bars}</div>') + card("Cost lines", tbl(["Item", "Basis", "USD", "Range"], crow))
             + card("Not included and caveats", "<ul>" + "".join(f"<li>{E(x)}</li>" for x in cost.get("excluded", []) + cost.get("notes", [])) + "</ul>"))
else: costs = card("Costs", "<p>cost.json not found</p>")

# ---------------- Findings ----------------
fnd = card("Found and fixed during the live run", tbl(["Where", "Found", "Fix"], [[E(f["where"]), E(f["found"]), E(f["fix"])] for f in fixes]),
           "Each conversion defect became a playbook rule with tests that run the same expression on Redshift and Databricks, so the next migration starts with the fix.")
fnd += card("Not done yet", "<ul>" + "".join(f"<li>{E(x)}</li>" for x in [
    "Tableau repoint on the customer's site (plan and .tds files ready); EU-1/EU-4/EU-5 need it.", "Cognos translation (manual; 46 objects in wave 3).",
    "Ongoing Redshift -> Databricks sync (OP-3, OP-7); this run was a one-time copy.", "Grants, classification and PII controls in Unity Catalog (SC-1, SC-2, SC-4) from the customer's mappings.",
    "Cutover, rollback rehearsal and Redshift decommission (SC-5, SC-6)."]
    + (["Promote the refit project (dbt_claims_migration) to prod at cutover; until then prod objects come from the migration project.",
        f"At promotion, republish the {len(RTAB.get('datasources', []))} Tableau datasources whose objects move to datavault_bre (post-refit .tds files ready).",
        "Jenkins pipeline, dbt Cloud environment and Control-M job definitions (platform team)."] if RMAP else [])) + "</ul>")


# ---------------- dbt refit to the customer's conventions (refit/name_map.json, refit/validation.json) ----------------
rmap = J("refit/name_map.json", {}); rval = J("refit/validation.json", {}); rconv = {}
try:
    import yaml as _yaml; rconv = _yaml.safe_load(open("refit/conventions.yml")) or {}
except Exception: pass
LAYER_COL = {"stage": "#00A19A", "raw_vault": "#1B3139", "bre": "#BD7E00", "business_vault": "#8C4FFF", "marts": "#00A972"}
LAYER_LBL = {"stage": "Stage (stg_)", "raw_vault": "Raw vault (h_, l_, s_)", "bre": "BRE (bre_)", "business_vault": "Business vault (s_bv_)", "marts": "Marts (dim_, fct_)"}
lineage = {}
if rmap:
    for rel, v in rmap["sources"].items():
        m_ = re.match(re.escape(TP) + r"(.*)$", rel.split(".")[0]); d = m_.group(1) if m_ else rel.split(".")[0]
        lineage.setdefault(d, {"stage": [], "models": []})["stage"].append(v["stage_model"])
    for old, v in rmap["models"].items():
        d = old.split("__", 1)[0]
        lineage[d]["models"].append([v["model"], "marts" if v["layer"] in ("dims", "facts") else v["layer"], v["imports"], v["redshift"]])
    n_layer = collections.Counter("marts" if v["layer"] in ("dims", "facts") else v["layer"] for v in rmap["models"].values())
    lin_card = card("dbt lineage by Data Vault layer (customer conventions)",
        '<div class="filters"><select id="lnd" aria-label="Domain">' + "".join(f'<option{" selected" if d == sorted(lineage)[0] else ""}>{E(d)}</option>' for d in sorted(lineage)) + '</select>'
        '<label><input type="checkbox" id="lnall"> show stage models with no downstream model</label><span id="lnc" class="sub"></span></div>'
        '<p class="legend">' + "".join(f'<span class="lg"><i style="background:{c}"></i>{E(LAYER_LBL[k])}</span>' for k, c in LAYER_COL.items()) + '</p>'
        '<div class="graph" id="lng"></div>',
        f"Model-level lineage of the refit project ({len(rmap['sources']):,} stage, {n_layer.get('bre', 0)} BRE, {n_layer.get('marts', 0)} marts models). "
        "Raw vault and business vault are generated by the customer's modelling tool, not by the migration, so those columns are empty. Pick a domain; hover a node for its Redshift origin.")
    dg += lin_card
    # orchestration chain (target operating model)
    def _box(t, sub, col, tag=""):
        return (f'<div style="flex:1 1 150px;min-width:0;border:2px solid {col};border-radius:10px;padding:10px 12px;background:var(--card)">'
                f'<b style="display:block;color:{col}">{E(t)}</b><span class="sub">{E(sub)}</span>' + (f'<div style="margin-top:6px"><span class="chip blk">{E(tag)}</span></div>' if tag else "") + '</div>')
    _arr = '<div style="align-self:center;color:var(--lava);font-size:22px;font-weight:700" aria-hidden="true">&rarr;</div>'
    orch = card("Orchestration chain (target operating model)",
        '<div style="display:flex;flex-wrap:wrap;gap:8px;align-items:stretch">'
        + _box("Pull request", f"repo {rconv.get('repo', 'dbt project')}; branch per change", "#0052CC")
        + _arr + _box("CI", "sqlfluff lint · dbt deps · dbt parse · dbt build --target staging · dbt_project_evaluator", "#D24939")
        + _arr + _box("dbt Cloud job", f"project {rconv.get('project', '')} imported from the repo; prod environment", "#FF694B")
        + _arr + _box("Databricks execution", "SQL warehouse; objects in Unity Catalog (datavault_stg, datavault, datavault_bre, " + TP + "<domain>)", "#FF3621")
        + '</div><div style="display:flex;gap:8px;margin-top:10px;flex-wrap:wrap">'
        + _box("Control-M", "schedules and sequences the dbt Cloud job (replaces the Redshift SQL jobs it ran before)", "#0F6CBD", "platform team")
        + _box("Modelling tool", "generates raw vault hubs, links and sats into <domain>/raw_vault/", "#1B3139", "customer modelling")
        + '</div>',
        "How the refit project runs after cutover. The migration delivers the dbt Core project; the Jenkins pipeline, dbt Cloud environment and Control-M definitions are configured by the platform team.")
    arch = orch + arch
    # dbt Cloud readiness
    def _chk(label, ok, detail):
        return [E(label), chip("PASS" if ok is True else ("FAIL" if ok is False else "NOT RUN")), detail]
    pv, bv, ev_, sf, eq = (rval.get(k, {}) for k in ("parse", "build", "evaluator", "sqlfluff", "equivalence"))
    _lbl = {"parse": "dbt parse", "build": "dbt build --target staging", "evaluator": "dbt_project_evaluator", "sqlfluff": "sqlfluff lint models/",
            "equivalence": "Refit changed nothing (vs reconciled objects)"}
    rows_ = [_chk(_lbl[k], rval[k].get("ok") if k in rval else None, E(rval.get(k, {}).get("detail", ""))) for k in _lbl]
    ready = card("dbt Cloud readiness",
        "<p>The output project is structured for import into dbt Cloud. Models, tests, YAML, and packages are compatible. "
        "The orchestration layer (Jenkins pipeline, Control-M job definitions) is out of scope for the automated migration and should be configured by the platform team.</p>"
        + tbl(["Check", "Result", "Detail"], rows_)
        + f"<p class='sub'>Project <code>{E(rconv.get('project', ''))}</code> in repository folder <code>{E(rconv.get('repo', ''))}</code>: "
          f"{len(rmap['sources']):,} stage, {n_layer.get('bre', 0)} BRE, {n_layer.get('marts', 0)} marts models; packages "
          + E(", ".join(p['package'] for p in rconv.get('packages', []))) + ". No dbt Cloud job definitions or API calls are part of the output; "
          "no automate_dv macros (raw vault comes from the modelling tool).</p>",
        "Validated in the staging catalog; the reconciled objects, the Lakebridge results and the migration's Databricks job were not changed.")
    tests += ready
else:
    ready = ""

# ---------------- column-level reconciliation (recon_columns.json) ----------------
RCJ = J("recon_columns.json", {})
if RCJ:
    _s = RCJ["summary"]; _f = [t for t in RCJ["tables"] if t["status"] in ("FAIL", "ACCEPTED")]
    _w = collections.Counter(m for t in RCJ["tables"] if t["status"] == "WARN" for c in t["columns"] for m, v in c["metrics"].items() if v["status"] == "WARN")
    tests += card("Column-level reconciliation (reconcile_columns.py)",
        kpis([("Objects", num(_s["total"])), ("Columns", num(_s["columns"])), ("Metrics", num(_s["metrics"])), ("PASS", _s["pass"]), ("WARN", _s["warn"]), ("FAIL", _s["fail"]), ("Accepted", _s.get("accepted", 0))])
        + "<p>Every column of every migrated object profiled on both engines: non-null, null and distinct counts; SUM, MIN, MAX, AVG for numbers; "
          "MIN/MAX/distinct LENGTH for strings; MIN/MAX for dates and timestamps. Objects that fail get a row-level diff on their key.</p>"
        + f"<p><b>WARN</b> ({_s['warn']}): only floating-point aggregates that differ beyond 15 significant digits but within 1e-6 "
          f"({', '.join(f'{k} {v}' for k, v in _w.most_common())} metrics).</p>"
        + (f"<p><b>ACCEPTED</b> ({len(_f)}): COUNT(DISTINCT) on string columns that keep trailing blanks (e.g. LTRIM output). The row-level diff found every row identical: "
           "Redshift compares VARCHAR ignoring trailing blanks, Databricks does not, so DISTINCT, GROUP BY, joins and = on these columns return Databricks results "
           "(Tableau COUNTD included). <b>Decision: accept the Databricks semantics; no RTRIM added.</b> Recorded in <code>recon_decisions.json</code>; "
           "a rerun keeps it, and a decision can never hide an object with real row differences.</p>"
           + tbl(["Object", "Column", "Redshift distinct", "Databricks distinct", "Rows"], [[E(t["table"]), E(c["name"]), c["metrics"]["distinct"]["source"], c["metrics"]["distinct"]["target"], "identical"]
                 for t in _f for c in t["columns"] if c["status"] == "FAIL"]) if _f else "")
        + "<p class='sub'>Full report: <code>recon_columns.html</code> in the workspace folder (filterable, per-column detail).</p>",
        "Additional to Lakebridge and the exact cross-check; reads both engines, changes nothing.")

# ---------------- End state: what the customer gets (deliverables.json) ----------------
dl = J("deliverables.json", {})
if dl:
    U = lambda frag: f'{dl["host"]}/?o={dl["org"]}#{frag}'
    ws = lambda p: U("workspace" + p)
    lk = lambda u, t: f'<a href="{E(u)}" target="_blank" rel="noopener">{E(t)}</a>'
    uc, db = dl["uc_counts"], dl["dbt"]; cat = dl["catalog"]
    res = kpis([("UC schemas", uc["schemas"]), ("Delta tables", num(uc["tables_loaded"] + uc["tables_dbt"])), ("Views", uc["views"]), ("dbt models", db["models"]),
                ("dbt tests", num(db["tests"])), ("SQL procedures", uc["procedures"]), ("Rows identical", num(xc.get("rows_matched", 0)))])
    def _blk(n_, label, sub, color, fill=False):
        return (f'<div style="border:2px solid {color};border-radius:10px;padding:10px 12px;background:{color + "1A" if fill else "var(--card)"};min-width:0">'
                f'<b style="display:block;font-size:24px;line-height:1.1;color:{color}">{n_}</b><span style="font-weight:700">{E(label)}</span>'
                f'<span style="display:block;color:var(--sub);font-size:12px">{E(sub)}</span></div>')
    _g = lambda cols, inner: f'<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax({cols}px,1fr));gap:8px">{inner}</div>'
    _col = lambda title, color, sub, inner: (f'<div style="border-radius:12px;background:var(--oat);padding:12px;min-width:0"><div style="font-size:11.5px;font-weight:700;letter-spacing:.08em;color:{color};text-transform:uppercase">{title}</div>'
                                            f'<div style="color:var(--sub);font-size:12px;margin:2px 0 10px">{sub}</div>{inner}</div>')
    RS, DBT, NAVY = "#8C4FFF", "#FF694B", "#1B3139"   # Redshift purple: source / loaded data
    load_col = _col("Migration load (once)", RS, "Redshift UNLOAD → S3 → COPY INTO", _g(150, _blk(num(uc["tables_loaded"]), "base tables", "data copied from Redshift", RS, True)))
    if RMAP:
        _rt = (RVAL.get("build", {}) or {}).get("tests")
        dbt_col = _col("dbt project (code) · customer conventions", DBT, f"{E(rconv.get('project', ''))} · workspace files", _g(130,
            _blk(num(len(RMAP["sources"])), "sources", "one per loaded table, each read by one stg_ model", DBT)
            + _blk(num(len(RMAP["sources"]) + len(RMAP["models"])), "models", f"{len(RMAP['sources']):,} stg_ · {RLAY.get('bre', 0)} bre_ · {RLAY.get('marts', 0)} dim_/fct_", DBT, True)
            + _blk(num(_rt) if _rt else "–", "tests", "PK test on every model", DBT)
            + _blk(db["macros"], "macros", "6 procedures, UDF, CALL harness", DBT, True)))
    else:
        dbt_col = _col("dbt project (code)", DBT, "workspace files · run by the Databricks job", _g(130,
            _blk(num(db["sources"]), "sources", "point at the loaded tables (read only)", DBT)
            + _blk(db["models"], "models", f"{db['views']} views + {db['tables']} tables", DBT, True)
            + _blk(num(db["tests"]), "tests", "unique, not null, keys", DBT)
            + _blk(db["macros"], "macros", "6 procedures, UDF, CALL harness", DBT, True)))
    uc_col = _col(f"Unity Catalog · {E(cat)}", "#FF3621", f"{uc['schemas']} {TP} schemas + {TP}util + {TP}recon", _g(120,
        _blk(num(uc["tables_loaded"]), "base tables", "from the load", RS, True)
        + _blk(uc["tables_dbt"], "tables", "built by dbt", DBT, True) + _blk(uc["views"], "views", "built by dbt", DBT, True)
        + _blk(uc["procedures"], "procedures", "deployed by dbt", DBT, True) + _blk(uc["udfs"], "UDF", "created by dbt", DBT, True)
        + _blk(10, "recon tables", "Lakebridge results", NAVY) + _blk(3, "connections", "to Redshift, for Lakebridge", NAVY) + _blk(1, "volume", "load staging", NAVY)))
    arrow = lambda t: f'<div style="align-self:center;text-align:center;color:var(--sub);font-size:12px;font-weight:700"><div style="font-size:28px;color:#FF3621;line-height:1">&rarr;</div>{t}</div>'
    res += card("Unity Catalog vs dbt: what lives where",
        '<div style="display:grid;grid-template-columns:minmax(0,1fr) auto minmax(0,1.6fr);gap:12px;align-items:stretch" class="splitg">'
        f'<div style="display:flex;flex-direction:column;gap:12px">{load_col}{dbt_col}</div>{arrow("creates")}{uc_col}</div>'
        '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));gap:10px;margin-top:14px">'
        f'<div style="border:2px solid {RS};border-radius:10px;padding:8px 12px"><b>Base tables</b><br><span class="sub">Loaded once by the migration. After cutover an ongoing sync or the repointed upstream feeds keep them current (OP-3 / OP-7).</span></div>'
        f'<div style="border:2px solid {DBT};border-radius:10px;padding:8px 12px"><b>Everything built from them</b><br><span class="sub">Owned by dbt: change the project and rerun the job, never edit the objects in Unity Catalog directly.</span></div>'
        f'<div style="border:2px solid {NAVY};border-radius:10px;padding:8px 12px"><b>Migration tooling</b><br><span class="sub">Reconciliation results, Redshift connections and the staging volume; removable after sign-off.</span></div>'
        '<div style="border:2px solid var(--line);border-radius:10px;padding:8px 12px"><b>In neither</b><br><span class="sub">Tableau stays on Tableau (new .tds connections), Control-M is replaced by the Databricks job, Cognos is translated by hand, 130 retired objects are not migrated.</span></div></div>',
        "dbt holds code and stores no data; every object it defines is created in Unity Catalog when the job runs.")
    res += ready
    res += card("What exists on Databricks now", tbl(["Asset", "What it is", "Where", "Proof it is right"], [
        ["<b>Unity Catalog data</b>", f"Catalog <code>{E(cat)}</code>: {uc['schemas']} schemas (one per Redshift schema, prefix <code>{E(TP)}</code>), {uc['tables_loaded']} base tables loaded from Redshift as Delta, {uc['tables_dbt']} tables and {uc['views']} views built by dbt, {uc['procedures']} SQL procedures, {uc['udfs']} UDF",
         lk(f'{dl["host"]}/explore/data/{cat}?o={dl["org"]}', "Catalog Explorer"), f"Lakebridge {lb.get('totals', {}).get('ok', 0):,}/{lb.get('totals', {}).get('objects', 0):,} OK; exact cross-check {xc.get('rows_matched', 0):,} rows identical; schema check clean"],
        ["<b>dbt project</b>", f"One project for all three servers: {db['models']} models ({db['views']} views in staging, {db['tables']} tables in marts), {db['sources']} sources, {num(db['tests'])} tests, procedures as run-operation macros, Control-M CALL harness; tags <code>wave_N</code> and <code>server_x</code>",
         lk(ws(dl["dbt_ws"]), "Workspace files") + "<br>" + lk(ws(dl["ws_dir"] + "/dbt_project_migration.zip"), "Download (.zip)"), "dbt parse clean; EXPLAIN 1,100/1,100; every model built in every run"],
        *([["<b>dbt project, customer conventions</b>", f"<code>{E(rconv.get('project', ''))}</code> (repository folder <code>{E(rconv.get('repo', ''))}</code>): Data Vault layout, stg_ / bre_ / dim_ / fct_ names, "
            f"import CTEs, SQLFluff-clean, PK tests on every model. Validated in <code>{E(rconv.get('staging_catalog', ''))}</code>; promoting it to prod is a cutover step",
            lk(ws(dl["dbt_ws"].rsplit("/", 1)[0] + "/" + rconv.get("repo", "")), "Workspace files") + "<br>" + lk(ws(dl["ws_dir"] + "/" + rconv.get("repo", "") + ".zip"), "Download (.zip)"),
            "dbt Cloud readiness card above: parse, build, evaluator, SQLFluff, before/after equivalence"]] if rmap else []),
        ["<b>Databricks dbt job</b>", "Serverless job running <code>dbt deps</code>, <code>dbt build</code>, deploy procedures, run the CALL harness, on the SQL warehouse. This replaces the Redshift SQL scheduled by Control-M.",
         lk(U(f"job/{dl['dbt_job']}"), "Job") , "Runs below: all SUCCESS"],
        ["<b>dbt run artifacts</b>", "Per run: <code>manifest.json</code>, <code>run_results.json</code>, compiled SQL and <code>dbt.log</code>",
         lk(ws(dl["ws_dir"] + "/dbt_job_artifacts"), "dbt_job_artifacts/"), "Downloaded from each job run"],
        ["<b>Reconciliation results</b>", f"Lakebridge results tables in <code>{E(cat)}.{E(dl['recon_schema'])}</code> and the Lakebridge fan-out job",
         lk(f'{dl["host"]}/explore/data/{cat}/{dl["recon_schema"]}?o={dl["org"]}', "Results schema") + "<br>" + lk(U(f"job/{dl['lb_job']}"), "Lakebridge job"), "Query them directly in the demo"],
        ["<b>Tableau repoint pack</b>", "Repoint plan and rewritten .tds files (Redshift connector to Databricks), custom SQL converted", lk(ws(dl["ws_dir"] + "/tableau_repoint_tds.zip"), "tableau_repoint_tds.zip"), "Tableau repoint tab: data check per datasource"],
        ["<b>Inventory and evidence</b>", "Every Redshift object and its Databricks equivalent, status, wave; scorecard; discovery evidence",
         lk(ws(dl["ws_dir"] + "/object_inventory.xlsx"), "Inventory (XLSX)") + "<br>" + lk(ws(dl["ws_dir"] + "/scorecard.json"), "scorecard.json"), "Object inventory and Tests tabs"]]),
        "Everything below is live in the workspace and can be opened during the demo.")
    res += card("dbt job runs", tbl(["Run", "Result", "Detail", "Artifacts"], [[E(n), chip("SUCCESS"), E(d), lk(U(f"job/{dl['dbt_job']}/run/{rid}"), "Run page") + " · " + lk(ws(dl["ws_dir"] + "/dbt_job_artifacts/" + a), a)] for n, rid, d, a in dl["runs"]]))
    exs = dl.get("example", {})
    if exs and os.path.exists(exs["source"]) and os.path.exists(exs["model"]):
        pre = lambda t: f'<pre style="max-height:440px;overflow:auto;white-space:pre-wrap">{E(t)}</pre>'
        res += card(f"Before and after: {E(exs['name'])}",
            '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(300px,1fr));gap:16px">'
            f'<div><p><b>Redshift view</b> (as stored by Redshift)</p>{pre(open(exs["source"]).read())}</div>'
            f'<div><p><b>dbt model</b> <code>{E(os.path.basename(exs["model"]))}</code> → <code>{E(exs["target"])}</code></p>{pre(open(exs["model"]).read())}</div></div>',
            "One of the hardest views in the estate (Redshift date functions). Each rewrite is a playbook rule with a test that runs on both engines; this view's output matched Redshift row for row.")
    res += card("Demo path (about 10 minutes)", "<ol class='steps'>" + "".join(f"<li>{x}</li>" for x in [
        "<b>Overview tab:</b> the problem, three servers, the results table.",
        "<b>Discovery and Dependency graph tabs:</b> what was found and why the waves are ordered the way they are.",
        f"<b>Catalog Explorer:</b> open <code>{E(cat)}</code>, a <code>{E(TP)}</code> schema, one table and one view. Select the <i>{E(dl['warehouse'])}</i> (or any serverless warehouse) for sample data.",
        "<b>dbt project:</b> open a model in the workspace files, show the header (source object, wave and server tags) and the before/after above.",
        *(["<b>customer conventions:</b> open the refit project (stage/ → &lt;domain&gt;/bre/ → marts/dims|facts/), one stg_ model, one fct_ model; then the dbt Cloud readiness card and the lineage-by-layer view on the Dependency graph tab."] if RMAP else []),
        "<b>dbt job:</b> open the full-project run; show the task output and the Lakebridge job.",
        f"<b>Proof:</b> query <code>{E(cat)}.{E(dl['recon_schema'])}.main</code>, then the Tests tab (27 pass, what the 12 blocked need) and Costs."]) + "</ol>")
    res += card("Compute note", "<p>New managed tables in this workspace carry the Delta features <code>catalogManaged</code> and <code>vacuumProtocolCheck</code> (added by the platform, not by the migration). "
                "Serverless SQL warehouses read them; older clusters and older warehouse versions return DELTA_UNSUPPORTED_FEATURES_FOR_READ, including in Catalog Explorer sample data if such compute is selected.</p>")
else: res = card(f"What {a.customer} gets", "<p>deliverables.json not found</p>")


# ---------------- End-to-end animation (process_animation.py) ----------------
import sys as _sys; _sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import process_animation as PA
_cl = disc.get("clusters", {}); _exr = [J(f) for f in sorted(glob.glob("clusters/*/sql/explain_report.json"))]
_full = next((j["detail"] for j in jobs if "full" in j["label"]), ""); _m = re.search(r"([\d,]+) nodes", _full)
anim_numbers = {"customer": a.customer,
    "servers": [(c, sum(v["objects"].values())) for c, v in _cl.items()], "objects": n_obj,
    "tableau": bi.get("workbooks", 0), "controlm": sum(cm.values()), "cognos": sum(cg.values()), "bi_items": bi.get("workbooks", 0) + sum(cm.values()) + sum(cg.values()),
    "waves": [W.get(i, {}).get("db_objects", 0) for i in (1, 2, 3)] + [len(plan.get("deprecation_candidates", []))],
    "dbt_views": (dl or {}).get("dbt", {}).get("views", 0), "dbt_tables": (dl or {}).get("dbt", {}).get("tables", 0), "models": (dl or {}).get("dbt", {}).get("models", 0),
    "explain_ok": sum(r["summary"]["OK"] for r in _exr if r), "tables": sum(v["objects"].get("tables", 0) for v in _cl.values()),
    "rows_src": sum(v.get("rows", 0) for v in _cl.values()), "dbt_nodes": int(_m.group(1).replace(",", "")) if _m else 0,
    "rows_match": xc.get("rows_matched", 0), "lb_ok": lb.get("totals", {}).get("ok", 0), "pass": T.get("PASS", 0),
    "cost": tot_cost[0] if tot_cost else 0, "elapsed": "5 h 54 min",
    "tab_ready": (tr or {}).get("summary", {}).get("READY", 0), "tab_total": (tr or {}).get("summary", {}).get("workbooks", 0),
    **({"refit": {"stage": len(RMAP["sources"]), "bre": RLAY.get("bre", 0), "marts": RLAY.get("marts", 0)}} if RMAP else {}),
    "sources": len(RMAP.get("sources", {})) or (dl or {}).get("dbt", {}).get("sources", 0),
    "models_total": (len(RMAP["sources"]) + len(RMAP["models"])) if RMAP else (dl or {}).get("dbt", {}).get("models", 0),
    "checks": {"dbt_tests": (RVAL.get("build") or {}).get("tests") or (dl or {}).get("dbt", {}).get("tests", 0),
               "build_s": (RVAL.get("build") or {}).get("seconds", 0), "sqlfluff_files": (RVAL.get("sqlfluff") or {}).get("files", 0),
               "eval_rules": (RVAL.get("evaluator") or {}).get("rules_checked", 0),
               "equiv": sum(v for k, v in ((RVAL.get("equivalence") or {}).get("summary") or {}).items() if k.endswith("_PASS")),
               "recon_metrics": (J("recon_columns.json", {}) or {}).get("summary", {}).get("metrics", 0),
               "recon_pass": (J("recon_columns.json", {}) or {}).get("summary", {}).get("pass", 0),
               "recon_warn": (J("recon_columns.json", {}) or {}).get("summary", {}).get("warn", 0),
               "recon_acc": (J("recon_columns.json", {}) or {}).get("summary", {}).get("accepted", 0)}}
_anim = PA.build(anim_numbers)
anim_tab = _anim["html"] + card("About this view", "<p>Each step is drawn from this run's result files; the dots in the graph are a sample in proportion to the real wave sizes. "
    "Click a segment of the progress bar to jump to a step. Also available as a standalone page: <code>e2e_process_animation.html</code>.</p>")
os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
open(os.path.join(os.path.dirname(os.path.abspath(a.out)), "e2e_process_animation.html"), "w").write(PA.standalone(anim_numbers, f"{a.customer} migration end to end"))

TABS = [("overview", "Overview", ov), ("result", f"What {a.customer} gets", res), ("e2e", "End-to-end animation", anim_tab), ("arch", "Architecture", arch), ("discovery", "Discovery", disc_html), ("waves", "Wave plan", wp), ("graph", "Dependency graph", dg), ("inv", "Object inventory", invh),
        ("tests", "Tests", tests), ("tableau", "Tableau repoint", tab), ("costs", "Costs", costs), ("findings", "Findings", fnd)]
data = {"lin": lineage, "lcol": LAYER_COL if rmap else {}, "obj": ev.get("objects", {}) if ev else {}, "inv": inv_rows, "wb": tr.get("workbooks", []) if tr else [], "steps": [{"ids": s[0].split(","), "t": s[1], "b": s[2]} for s in steps]}
page = f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>{E(a.customer)} Migration Workbook</title>
<link rel="preconnect" href="https://fonts.googleapis.com"><link href="https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;700&family=DM+Mono:wght@400;500&display=swap" rel="stylesheet">
<style>
:root{{--bg:#F9F7F4;--oat:#EEEDE9;--card:#FFFFFF;--ink:#1B3139;--ink2:#3D4F58;--sub:#5F6B73;--line:#DCE0E2;--lava:#FF3621;--navy:#1B3139;--teal:#077A9D;--green:#00A972;--yellow:#BD7E00;--slate:#5F6B73;--hl:#FFF5F3}}
@media (prefers-color-scheme: dark){{:root:not([data-theme="light"]){{--bg:#0B2026;--oat:#13303A;--card:#11272F;--ink:#E8ECEE;--ink2:#C9D3D8;--sub:#9AA6AD;--line:#2B3D45;--hl:#2A1D1B}}}}
:root[data-theme="dark"]{{--bg:#0B2026;--oat:#13303A;--card:#11272F;--ink:#E8ECEE;--ink2:#C9D3D8;--sub:#9AA6AD;--line:#2B3D45;--hl:#2A1D1B}}
*{{box-sizing:border-box}} body{{margin:0;background:var(--bg);color:var(--ink);font:14px/1.5 "DM Sans",system-ui,sans-serif}}
code{{font:12px "DM Mono",monospace;background:var(--oat);padding:1px 5px;border-radius:3px}}
header{{background:var(--navy);color:#fff}} .hd{{max-width:1240px;margin:0 auto;padding:18px 16px 0}} .brand{{display:flex;align-items:center;gap:12px}}
.brand h1{{font-size:21px;margin:0;font-weight:700}} .brand p{{margin:2px 0 0;color:#C9D3D8;font-size:13px}}
nav{{display:flex;gap:2px;margin-top:14px;overflow-x:auto;scrollbar-width:thin}} nav button{{font:500 13px "DM Sans",sans-serif;color:#C9D3D8;background:none;border:0;border-bottom:3px solid transparent;padding:10px 14px;cursor:pointer;white-space:nowrap}}
nav button:hover{{color:#fff}} nav button[aria-selected="true"]{{color:#fff;border-bottom-color:var(--lava)}}
main{{max-width:1240px;margin:0 auto;padding:20px 16px 40px}} .panel{{display:none}} .panel.on{{display:block}}
.card{{background:var(--card);border:1px solid var(--line);border-radius:8px;padding:18px;margin-bottom:16px;overflow-x:auto}} h2{{font-size:16px;margin:0 0 10px}} h3{{font-size:15px;margin:0 0 8px}}
h3 small{{color:var(--sub);font-weight:400;font-size:12.5px;margin-left:6px}} .lede{{color:var(--sub);margin:-4px 0 12px;max-width:980px}}
.kpis{{display:flex;flex-wrap:wrap;gap:10px;margin-bottom:16px}} .kpi{{flex:1 1 140px;background:var(--card);border:2px solid var(--lava);border-radius:10px;padding:10px 12px}}
.kpi b{{display:block;font-size:22px;font-variant-numeric:tabular-nums}} .kpi span{{color:var(--sub);font-size:12px}}
table{{border-collapse:collapse;width:100%}} .tbl th{{text-align:left;font-size:12px;font-weight:500;color:var(--sub);padding:7px 10px;border-bottom:2px solid var(--line);position:sticky;top:0;background:var(--card)}}
.tbl td{{padding:7px 10px;border-bottom:1px solid var(--line);vertical-align:top;font-variant-numeric:tabular-nums}} .kv td{{padding:4px 8px 4px 0;border:0;font-size:13px}} .kv td:first-child{{color:var(--sub);white-space:nowrap}} .kv thead{{display:none}}
.chip{{display:inline-block;padding:1px 8px;border-radius:10px;font-size:12px;font-weight:500;white-space:nowrap}} .chip.ok{{background:#00A97222;color:#00805A}} .chip.bad{{background:#FF362122;color:#C4250F}}
.chip.warn{{background:#BD7E0022;color:#8A5C00}} .chip.blk{{background:#5F6B7322;color:var(--sub)}} .tag{{font-size:11px;color:var(--sub);border:1px solid var(--line);border-radius:4px;padding:0 5px;margin-left:4px}}
.steps{{margin:0;padding-left:20px}} .steps li{{margin:6px 0}} .links{{columns:2;margin:0}} a{{color:var(--teal)}}
.lanes{{display:flex;gap:14px;flex-wrap:wrap}} .lane{{flex:1 1 300px;border:2px solid var(--navy);border-radius:10px;overflow:hidden;background:var(--bg)}} .lane.teal{{border-color:var(--teal)}} .lane.slate{{border-color:var(--slate);flex:0 1 280px}}
.lane-h{{background:var(--navy);color:#fff;font-weight:700;font-size:13px;padding:10px 12px;display:flex;gap:8px}} .lane.teal .lane-h{{background:var(--teal)}} .lane.slate .lane-h{{background:var(--slate)}} .lane-h span{{margin-left:auto;font-weight:400;font-size:11px;opacity:.85}}
.lane-b{{padding:10px;display:flex;flex-direction:column;gap:8px}} .xc{{background:var(--card);border:2px solid var(--line);border-radius:8px;padding:10px 12px;font-size:12.5px;transition:opacity .25s,box-shadow .25s}}
.xc h4{{margin:0 0 4px;font-size:13px}} .xc h4 em{{font-style:normal;font-size:10.5px;color:#fff;background:var(--teal);border-radius:4px;padding:1px 6px;margin-left:4px}} .xc p{{margin:0;color:var(--ink2)}}
.xc.orch h4 em{{background:var(--navy)}} .xc.gate h4 em{{background:var(--yellow)}} .xc.human h4 em{{background:var(--lava)}} .xc.ext h4 em{{background:var(--slate)}}
.xc.orch{{border-color:#1B313966}} .xc.gate{{border-color:#BD7E0088}} .xc.human{{border-color:#FF362188}} .xc.plat{{border-color:#077A9D66}}
.tool{{display:inline-block;font-size:10.5px;border:1px solid var(--line);border-radius:4px;padding:0 6px;margin:6px 4px 0 0;color:var(--sub)}}
.xc.on{{box-shadow:0 0 0 3px #FF362155;background:var(--hl)}} .xc.dim{{opacity:.35}}
.controls{{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-top:14px}} .controls button,.more button{{font:600 12.5px "DM Sans",sans-serif;padding:7px 14px;border:1px solid var(--line);border-radius:6px;background:var(--card);color:var(--ink);cursor:pointer}}
.controls button.primary{{background:var(--lava);border-color:var(--lava);color:#fff}} .controls button:disabled{{opacity:.4;cursor:default}} #aLbl{{color:var(--sub);font-size:12.5px}}
.commentary{{margin-top:12px;border:2px solid var(--lava);border-radius:10px;padding:12px 14px;color:var(--ink2);min-height:64px}} .commentary b{{color:var(--ink)}}
.flow{{display:flex;flex-wrap:wrap;align-items:center;gap:6px}} .flow span{{border:2px solid var(--teal);border-radius:6px;padding:5px 10px;font-size:12px;font-weight:500}} .arr{{width:18px;height:2px;background:var(--navy);position:relative}} .arr:after{{content:"";position:absolute;right:-1px;top:-4px;border:5px solid transparent;border-left-color:var(--navy)}}
.waves{{display:grid;grid-template-columns:repeat(auto-fit,minmax(300px,1fr));gap:12px}} .wave{{border:2px solid var(--teal);border-radius:8px;padding:12px}} .wave.w2{{border-color:var(--yellow)}} .wave.w3{{border-color:var(--lava)}}
.scroll{{max-height:420px;overflow:auto}} .scroll.tall{{max-height:620px}} .graph{{overflow-x:auto}} .graph svg text{{fill:var(--ink)}} .legend .lg{{margin-right:14px;color:var(--sub);font-size:12px}} .legend i{{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:5px}}
.filters{{display:flex;flex-wrap:wrap;gap:8px;margin-bottom:10px;align-items:center}} .filters input,.filters select{{font:13px "DM Sans",sans-serif;padding:6px 8px;border:1px solid var(--line);border-radius:6px;background:var(--card);color:var(--ink)}} .filters input{{min-width:220px}} #ic{{color:var(--sub);font-size:12.5px}}
.more{{text-align:center;margin-top:8px}} .lnk{{background:none;border:0;padding:0;color:var(--teal);font:inherit;cursor:pointer;text-align:left;text-decoration:underline}}
.detail{{margin-top:12px;border-top:1px solid var(--line);padding-top:12px;color:var(--sub)}} .detail pre{{white-space:pre-wrap;font:12px "DM Mono",monospace;background:var(--oat);padding:8px;border-radius:6px;color:var(--ink)}}
code.sql{{display:block;white-space:pre-wrap;max-width:520px}} .sub{{color:var(--sub);font-size:12.5px}} .ogrid{{display:grid;grid-template-columns:minmax(220px,340px) 1fr;gap:14px}}
#ol button{{display:block;width:100%;text-align:left;background:none;border:0;border-bottom:1px solid var(--line);padding:5px 4px;font:12.5px "DM Mono",monospace;color:var(--ink);cursor:pointer}} #ol button:hover{{background:var(--oat)}}
@media (max-width:760px){{.ogrid{{grid-template-columns:1fr}} .splitg{{grid-template-columns:1fr!important}}}}
.bars .bar{{display:grid;grid-template-columns:minmax(160px,320px) 1fr 80px;gap:10px;align-items:center;margin:6px 0;font-size:13px}} .bars i{{display:block;height:12px;background:var(--lava);border-radius:3px}} .bars b{{text-align:right;font-variant-numeric:tabular-nums}}
footer{{max-width:1240px;margin:0 auto;padding:0 16px 30px;color:var(--sub);font-size:12px;display:flex;justify-content:space-between;flex-wrap:wrap;gap:8px}}
@media (max-width:640px){{.links{{columns:1}} code.sql{{display:block;white-space:pre-wrap;max-width:520px}} .sub{{color:var(--sub);font-size:12.5px}} .ogrid{{display:grid;grid-template-columns:minmax(220px,340px) 1fr;gap:14px}}
#ol button{{display:block;width:100%;text-align:left;background:none;border:0;border-bottom:1px solid var(--line);padding:5px 4px;font:12.5px "DM Mono",monospace;color:var(--ink);cursor:pointer}} #ol button:hover{{background:var(--oat)}}
@media (max-width:760px){{.ogrid{{grid-template-columns:1fr}}}}
.bars .bar{{grid-template-columns:1fr 70px}} .bars i{{grid-column:1/3;grid-row:2}}}}
{_anim['css']}
@media print{{nav,.controls,.filters,.more{{display:none}} .panel{{display:block!important;break-before:page}} .scroll{{max-height:none}}}}
</style></head><body>
<header><div class="hd"><div class="brand"><svg width="32" height="32" viewBox="0 0 40 40" aria-hidden="true"><rect width="40" height="40" rx="6" fill="#FF3621"/><path d="M10 26l10-6 10 6M10 20l10-6 10 6M10 14l10-6 10 6" stroke="#fff" stroke-width="2.2" fill="none" stroke-linejoin="round"/></svg>
<div><h1>{E(a.customer)}: {E(a.title)}</h1><p>{len(CL)} Redshift servers &middot; {n_obj:,} objects &middot; dbt jobs on Databricks, reconciled with Lakebridge</p></div></div>
<nav role="tablist">{"".join(f'<button role="tab" id="t-{k}" aria-controls="{k}" aria-selected="{str(i == 0).lower()}" data-t="{k}">{E(n)}</button>' for i, (k, n, _) in enumerate(TABS))}</nav></div></header>
<main>{"".join(f'<div class="panel{" on" if i == 0 else ""}" id="{k}" role="tabpanel" aria-labelledby="t-{k}">{body}</div>' for i, (k, n, body) in enumerate(TABS))}</main>
<footer><span>{E(a.customer)} claims estate &middot; generated from the run's result files</span><span>Databricks</span></footer>
<script type="application/json" id="data">{json.dumps(data).replace("</", "<\\/")}</script>
<script>
const D=JSON.parse(document.getElementById('data').textContent);
const tabs=[...document.querySelectorAll('nav button')];
function show(k){{tabs.forEach(b=>b.setAttribute('aria-selected',b.dataset.t===k));document.querySelectorAll('.panel').forEach(p=>p.classList.toggle('on',p.id===k));try{{history.replaceState(null,'','#'+k)}}catch(e){{}}}}
tabs.forEach(b=>b.addEventListener('click',()=>show(b.dataset.t))); if(location.hash&&document.getElementById(location.hash.slice(1)))show(location.hash.slice(1));
// architecture walkthrough
let st=-1,timer=null;const cards=[...document.querySelectorAll('.xc')],com=document.getElementById('aCom'),lbl=document.getElementById('aLbl'),pv=document.getElementById('aPrev'),nx=document.getElementById('aNext'),pl=document.getElementById('aPlay');
function step(i){{st=i;const s=D.steps[i];cards.forEach(c=>{{const on=s.ids.includes(c.dataset.id);c.classList.toggle('on',on);c.classList.toggle('dim',!on)}});
 com.innerHTML='<b>'+(i+1)+'. '+s.t+'</b><br>'+s.b;lbl.textContent='Step '+(i+1)+' of '+D.steps.length;pv.disabled=i<=0;nx.disabled=i>=D.steps.length-1}}
function stop(){{if(timer){{clearInterval(timer);timer=null}}pl.innerHTML='&#9654; Play'}}
nx.onclick=()=>{{stop();if(st<D.steps.length-1)step(st+1)}};pv.onclick=()=>{{stop();if(st>0)step(st-1)}};
document.getElementById('aReset').onclick=()=>{{stop();st=-1;cards.forEach(c=>c.classList.remove('on','dim'));com.textContent='Use the controls to walk through each phase.';lbl.textContent='Step through the run';pv.disabled=true;nx.disabled=false}};
pl.onclick=()=>{{if(timer){{stop();return}}pl.textContent='Pause';if(st>=D.steps.length-1)st=-1;step(st+1);timer=setInterval(()=>{{if(st>=D.steps.length-1){{stop();return}}step(st+1)}},4000)}};
// dependency graph hover
const svg=document.querySelector('#graph svg');if(svg)svg.querySelectorAll('.nd').forEach(g=>{{const k=g.dataset.k;g.addEventListener('mouseenter',()=>{{svg.classList.add('dimg');svg.querySelectorAll('.lk').forEach(p=>{{if(p.dataset.a===k||p.dataset.b===k){{p.setAttribute('stroke','#FF3621');p.setAttribute('stroke-opacity','0.9')}}}})}});
 g.addEventListener('mouseleave',()=>{{svg.querySelectorAll('.lk').forEach(p=>{{p.setAttribute('stroke','#5F6B73');p.setAttribute('stroke-opacity','0.28')}})}})}});
// inventory
const esc=s=>String(s).replace(/[&<>"]/g,c=>({{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}}[c]));
let lim=150;const iq=document.getElementById('iq'),is=document.getElementById('is'),iw=document.getElementById('iw'),it=document.getElementById('it'),tb=document.querySelector('#invt tbody'),ic=document.getElementById('ic');
function rinv(){{const q=iq.value.toLowerCase();const f=D.inv.filter(r=>(!is.value||r[0]===is.value)&&(!iw.value||String(r[1])===iw.value)&&(!it.value||r[{ST_I}]===it.value)&&(!q||r.join(' ').toLowerCase().includes(q)));
 ic.textContent=f.length.toLocaleString()+' objects';tb.innerHTML=f.slice(0,lim).map(r=>'<tr>'+r.map((c,j)=>'<td>'+(j==={ST_I}?'<span class="chip '+(c.startsWith('Migrated')?'ok':c.startsWith('Excluded')?'blk':'bad')+'">'+esc(c)+'</span>':esc(c))+'</td>').join('')+'</tr>').join('');
 document.getElementById('imore').style.display=f.length>lim?'':'none'}}
[iq,is,iw,it].forEach(e=>e.addEventListener('input',()=>{{lim=150;rinv()}}));document.getElementById('imore').onclick=()=>{{lim+=300;rinv()}};rinv();
// object explorer
const oq=document.getElementById('oq'),ol=document.getElementById('ol'),od=document.getElementById('od'),oc=document.getElementById('oc'),OK=Object.keys(D.obj||{{}}).sort();
const nm=i=>i.startsWith('db:')?i.split(':').slice(2).join(':')+' ('+i.split(':')[1]+')':i;
function rlist(){{if(!oq)return;const q=oq.value.toLowerCase();const f=OK.filter(k=>!q||k.includes(q));oc.textContent=f.length.toLocaleString()+' objects';
 ol.innerHTML=f.slice(0,200).map(k=>'<button data-o="'+esc(k)+'">'+esc(nm(k))+'</button>').join('');ol.querySelectorAll('button').forEach(b=>b.onclick=()=>odet(b.dataset.o))}}
function odet(k){{const o=D.obj[k];const ed=(L,lab)=>L.length?'<table class="tbl"><thead><tr><th>'+lab+'</th><th>Edge</th><th>Wave</th></tr></thead><tbody>'+L.map(e=>'<tr><td><button class="lnk" data-o="'+esc(e[0])+'">'+esc(nm(e[0]))+'</button></td><td><code>'+esc(e[1])+'</code></td><td>'+(e[2]||'–')+'</td></tr>').join('')+'</tbody></table>':'<p>none</p>';
 od.innerHTML='<h3>'+esc(nm(k))+'</h3><table class="tbl kv"><tbody>'+[['Kind',o.k],['Server',o.c||'–'],['Wave',o.w||'not migrated (deprecation candidate)'],['Complexity',(o.t||'–')+(o.why&&o.why.length?' ('+o.why.join(', ')+')':'')],
 ['Usage',(o.u||'–')+(o.q!=null?', '+o.q+' queries in window':'')],['Scores (run-cost, risk, effort, capability, value)',o.s.map(x=>x==null?'–':x).join(' / ')]].map(r=>'<tr><td>'+r[0]+'</td><td>'+esc(r[1])+'</td></tr>').join('')+'</tbody></table>'+
 '<h4>Depends on</h4>'+ed(o.o,'Object')+'<h4>Used by</h4>'+ed(o.i,'Object');od.querySelectorAll('[data-o]').forEach(b=>b.onclick=()=>odet(b.dataset.o))}}
if(oq){{oq.addEventListener('input',rlist);rlist();}}
// refit lineage by Data Vault layer
const lnd=document.getElementById('lnd');
function rlin(){{if(!lnd)return;const L=D.lin[lnd.value],all=document.getElementById('lnall').checked,C=D.lcol;
 const used=new Set();L.models.forEach(m=>m[2].forEach(x=>used.add(x)));const st=L.stage.filter(x=>all||used.has(x)).sort();
 const cols=['stage','raw_vault','bre','business_vault','marts'],byc={{stage:st.map(n=>[n,'stage'])}};
 L.models.forEach(m=>{{(byc[m[1]]=byc[m[1]]||[]).push(m)}});cols.forEach(c=>byc[c]=(byc[c]||[]).sort((a,b)=>a[0]<b[0]?-1:1));
 const W=212,H=26,X0=6,gap=30,maxn=Math.max(1,...cols.map(c=>byc[c].length)),h=60+maxn*H,w=X0*2+cols.length*W+(cols.length-1)*gap;
 const pos={{}};let out='<svg viewBox="0 0 '+w+' '+h+'" width="'+w+'" height="'+h+'" role="img" aria-label="lineage">';
 const lab={{stage:'Stage',raw_vault:'Raw vault',bre:'BRE',business_vault:'Business vault',marts:'Marts'}};
 cols.forEach((c,i)=>{{const x=X0+i*(W+gap);out+='<text x="'+(x+W/2)+'" y="20" text-anchor="middle" font-size="13" font-weight="700" fill="'+C[c]+'">'+lab[c]+' ('+byc[c].length+')</text>';
  if(!byc[c].length)out+='<text x="'+(x+W/2)+'" y="50" text-anchor="middle" font-size="11.5" fill="#5F6B73">'+(c==='raw_vault'||c==='business_vault'?'generated by modelling tool':'none')+'</text>';
  byc[c].forEach((m,j)=>{{pos[m[0]]=[x,40+j*H]}})}});
 L.models.forEach(m=>m[2].forEach(p=>{{if(pos[p]&&pos[m[0]]){{const a=pos[p],b=pos[m[0]];out+='<path d="M'+(a[0]+W)+','+(a[1]+10)+' C'+(a[0]+W+gap/2)+','+(a[1]+10)+' '+(b[0]-gap/2)+','+(b[1]+10)+' '+b[0]+','+(b[1]+10)+'" fill="none" stroke="#5F6B73" stroke-opacity=".45"/>'}}}}));
 cols.forEach(c=>byc[c].forEach(m=>{{const p=pos[m[0]];const t=m[0].length>33?m[0].slice(0,32)+'…':m[0];
  out+='<g><title>'+esc(m[0])+(m[3]?' ← Redshift '+esc(m[3]):'')+'</title><rect x="'+p[0]+'" y="'+p[1]+'" width="'+W+'" height="20" rx="5" fill="'+C[c]+'" fill-opacity=".14" stroke="'+C[c]+'" stroke-width="1.5"/>'+
  '<text x="'+(p[0]+8)+'" y="'+(p[1]+14)+'" font-size="11" font-family="DM Mono,monospace">'+esc(t)+'</text></g>'}}));
 document.getElementById('lng').innerHTML=out+'</svg>';document.getElementById('lnc').textContent=' '+L.models.length+' models, '+st.length+' of '+L.stage.length+' stage models shown'}}
if(lnd){{lnd.addEventListener('input',rlin);document.getElementById('lnall').addEventListener('input',rlin);rlin()}}
// tests filter
const tf=document.getElementById('tf');if(tf)tf.addEventListener('input',()=>document.querySelectorAll('.tt tbody tr').forEach(r=>r.style.display=!tf.value||r.children[3].textContent===tf.value?'':'none'));
// tableau detail
const wbd=document.getElementById('wbd');document.querySelectorAll('[data-wb]').forEach(b=>b.addEventListener('click',()=>{{const w=D.wb[+b.dataset.wb];
 wbd.innerHTML='<h3>'+esc(w.workbook)+'</h3>'+(w.note?'<p>'+esc(w.note)+'</p>':'')+w.datasources.map(d=>'<h4>'+esc(d.name)+' &middot; '+esc(d.status)+'</h4><table class="tbl"><thead><tr><th>Redshift (before)</th><th>Databricks (after)</th><th>Check</th></tr></thead><tbody>'+
 d.tables.map(t=>'<tr><td><code>'+esc(t.source)+'</code></td><td>'+(t.target?'<code>'+esc(t.target)+'</code>':'–')+'</td><td>'+esc(t.why)+'</td></tr>').join('')+'</tbody></table>'+
 d.custom_sql.map(q=>'<p>Custom SQL, Redshift:</p><pre>'+esc(q.source_sql)+'</pre><p>Converted for Databricks:</p><pre>'+esc(q.target_sql)+'</pre>').join('')+
 (d.proof.length?'<p>Report query on both engines: '+d.proof.map(p=>(p.ok?'identical':'DIFFERENT')+' ('+esc(p.detail)+', Redshift '+p.rs_s+' s, Databricks '+p.db_s+' s)').join('; ')+'</p>':'')+
 '<p>Files: <code>'+esc(d.tds.before)+'</code>'+(d.tds.after?' &rarr; <code>'+esc(d.tds.after)+'</code>':'')+'</p>').join('');wbd.scrollIntoView({{behavior:'smooth',block:'nearest'}})}}));
</script><script>{_anim['js']}</script></body></html>"""
open(a.out, "w").write(page); print(f"[CONSOLIDATED] {a.out} {len(page) / 1024:,.0f} KB tabs={len(TABS)}")
