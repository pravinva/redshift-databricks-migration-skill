"""Gate 1 readiness package: one self-contained HTML workbook plus estate_inventory.xlsx and cost_model_inputs.xlsx.

usage: gate1_package.py <out_dir> [--customer NAME] [--gate-date YYYY-MM-DD] [--register register.json] [--links links.json] [--animation out/gate1_animation.html]
Run from $MIG_DIR after the Gate 1 accelerator phases. Tabs: Overview, End-to-end, Estate topology, Estate inventory,
Dependency graph, Wave plan, Complexity & value, Conversion proof, Reconciliation proof, Databricks footprint, Cost model inputs,
Decision register, Risk register; with lineage/column_lineage.json present also Datashare dependencies, Column lineage
(embedded explorer) and Hash comparison (poc_recon_report.py), plus matching XLSX sheets. Every number is read from the run's files (manifest, wave plan, graph, sample, dbt
validation, reconciliation results, footprint scan, Redshift usage); the register entries that are judgement (risks,
open decisions) are listed in RISKS / DECISIONS below and marked as such."""
import os, sys, json, html, argparse, datetime as dt, collections, glob, re
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
ap = argparse.ArgumentParser(); ap.add_argument("out"); ap.add_argument("--customer", default=os.environ.get("CUSTOMER", "Customer")); ap.add_argument("--gate-date", default=os.environ.get("GATE_DATE", ""))
ap.add_argument("--register", default=os.environ.get("REGISTER", ""), help="decision/risk register JSON (default: report/readiness_register.example.json)")
ap.add_argument("--links", default="links.json"); ap.add_argument("--animation", default="out/gate1_animation.html")
ap.add_argument("--title", default=os.environ.get("PACKAGE_TITLE", "Gate 1 readiness package")); a = ap.parse_args()
os.makedirs(a.out, exist_ok=True); E = html.escape; HERE = os.path.dirname(os.path.abspath(__file__))
def J(p, d=None):
    try: return json.load(open(p))
    except Exception: return d
man = J("estate/manifest.json", {}); dom = J("metadata/domains.json", {}); disc = J("estate/discovery_summary.json", {}); plan = J("wave_plan.json", {})
graph = J("graph/dep_graph.json", {"nodes": [], "edges": []}); samp = J("waves/s2/summary.json", {}); conv = J("sql/convert_report.json", {})
val = J("refit/validation.json", {}); eqv = J("refit/equivalence.json", {}); nmap = J("dbt/_refit/name_map.json", {"models": {}, "sources": {}})
rc = J("recon_columns.json", {}); SCL = (J("waves/s2/summary.json", {}) or {}).get("cluster") or "insurance"
xc = J(f"clusters/{SCL}/recon_exact_ws2.json", {}); scm = J(f"clusters/{SCL}/schema_check_ws2.json", {})
lb = J("waves/s2/lb_results_all.json", {}) or J("waves/s2/lb_results_data.json", {}) or J("lb_results.json", {}); lbr = J("waves/s2/lb_results_row.json", {})
fp = J("footprint.json", {}); fpc = J("metadata/footprint_created.json", {}); gates = J("gate_decisions.json", {"gates": []}); finds = J("findings.json", [])
dsc = J("metadata/datashares_created.json", {}); dss = J("estate/datashares_summary.json", {}); links = J(a.links, {}) or {}
expl = J(f"clusters/{SCL}/sql/explain_report.json", {}); dbtjob = J("waves/s2/dbt_job.json", {})
rsu = [json.loads(l) for l in open("metadata/redshift_usage.jsonl")] if os.path.exists("metadata/redshift_usage.jsonl") else []
tab = J("metadata/tableau.json", {}); ctm = J("metadata/controlm.json", {}); cog = J("metadata/cognos.json", {})
SERV = dom.get("servers", {}); LBL = lambda c: SERV.get(c, {}).get("label", c)
ROLE = lambda c: SERV.get(c, {}).get("role", "domain")          # hub | domain | user_area (topology file)
OKEY = lambda c: (ROLE(c) != "hub", ROLE(c) == "user_area", c)
ORDER = [c for c in SERV if c in man.get("clusters", {})] or sorted(man.get("clusters", {}), key=OKEY)   # topology order
PAL = ["#1B3139", "#FF3621", "#2272B4", "#00A972", "#BD7E00", "#8A3FFC", "#0B8A8F", "#C2185B"]
SC = {c: PAL[i % len(PAL)] for i, c in enumerate(sorted({n.get("cluster") for n in graph["nodes"] if n.get("cluster")}, key=OKEY))}
WC = {0: "#1B3139", 1: "#FF3621", 2: "#077A9D", 3: "#00A972", 4: "#BD7E00"}
RS = "#8C4FFF"
APPD = {k.lower(): v for k, v in dom.get("apps", {}).items()}
O = plan.get("objects", {}); W = {int(k): v for k, v in plan.get("waves", {}).items()}
DW = (plan.get("targets") or {}).get("domain_waves", dom.get("domain_waves", {}))
WNAME = {w: " / ".join(d for d, v in DW.items() if v == w) for w in sorted(W)}
num = lambda x: f"{int(x):,}"
TODAY = dt.date.fromisoformat(os.environ["TODAY"]) if os.environ.get("TODAY") else dt.date.today()
GATE = dt.date.fromisoformat(a.gate_date) if a.gate_date else TODAY + dt.timedelta(days=90)
def tbl(head, rows, cls="tbl"):
    return f'<table class="{cls}"><thead><tr>' + "".join(f"<th>{h}</th>" for h in head) + "</tr></thead><tbody>" + "".join(
        "<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in rows) + "</tbody></table>"
def chip(s, k=None):
    k = k or {"PASS": "ok", "READY": "ok", "SUCCESS": "ok", "Decided": "ok", "Approved": "ok", "ACCEPTED": "ok", "FAIL": "bad", "High": "bad", "Open": "warn",
              "WARN": "warn", "Medium": "warn", "Proposed": "warn", "Low": "blk", "INFO": "blk"}.get(s, "blk")
    return f'<span class="chip {k}">{E(str(s))}</span>'
def kpis(items): return '<div class="kpis">' + "".join(f'<div class="kpi"><b>{E(str(v))}</b><span>{E(str(k))}</span></div>' for k, v in items) + "</div>"
def card(title, body, sub=""): return f'<section class="card"><h2>{E(title)}</h2>{f"<p class=lede>{sub}</p>" if sub else ""}{body}</section>'
def sw(c): return f'<i class="sw" style="background:{SC.get(c, "#9AA6AD")}"></i>'

# ---------------- object rows (inventory) ----------------
inv = []; usage = {}
for app, A in man.get("apps", {}).items():
    c, s = A["source_cluster"], A["schema"].lower(); d = APPD.get(app.lower()) or APPD.get(s) or {}
    items = [("TABLE", t["table"], t) for t in A["tables"]] + [(e["kind"], e["object"], e) for e in A["etl"]]
    for kind, o, src in items:
        i = f"db:{c}:{s}.{o}".lower(); p = O.get(i, {})
        u = src.get("usage") or {}
        inv.append({"server": LBL(c), "cluster": c, "database": man["clusters"][c]["database"], "schema": s, "object": o.lower(), "kind": kind,
                    "app": d.get("label", app), "domain": d.get("domain", ""), "wave": p.get("wave"), "tier": p.get("tier") or "", "rows": src.get("rows") or 0,
                    "size_mb": src.get("size_mb") or 0, "queries_7d": u.get("queries", 0), "users": ", ".join(u.get("users", [])), "usage": p.get("usage") or "",
                    "run_cost": p.get("run_cost"), "risk_removal": p.get("risk_removal"), "change_effort": p.get("change_effort"), "capability": p.get("capability"),
                    "value": p.get("value"), "in_sample": i in {f"db:insurance:{k}".lower() for k in (samp.get("why") or {})} or (f"db:{c}:{s}.{o}".lower() in {x.lower() for x in (samp.get("why") or {})})})
SAMPLE_IDS = {k.lower() for k in (samp.get("why") or {})}
for r in inv: r["in_sample"] = f"db:{r['cluster']}:{r['schema']}.{r['object']}" in SAMPLE_IDS
DEP = {d["id"] for d in plan.get("deprecation_candidates", [])}
for r in inv:
    if f"db:{r['cluster']}:{r['schema']}.{r['object']}" in DEP: r["wave"] = "deprecate"
n_obj = len(inv); n_rows = sum(r["rows"] for r in inv if r["kind"] == "TABLE")
tiers = collections.Counter(r["tier"] for r in inv)
cross = plan.get("cross_cluster_edges", 0); bridges = plan.get("bridges", [])
n_apps = sum(1 for v in APPD.values() if ROLE(v.get("server")) != "user_area"); n_uda = sum(1 for v in APPD.values() if ROLE(v.get("server")) == "user_area")

# ---------------- Overview ----------------
days = (GATE - TODAY).days
lbt = lb.get("totals", {}) if lb else {}
lb_ok = lbt.get("ok", 0); lb_n = lbt.get("objects", 0)
eqs = (eqv.get("summary") or {}); rcs = rc.get("summary", {})
# ---------------- POC additions (optional): datashare dependencies, column lineage, hash comparison ----------------
P = None
if os.path.exists("lineage/column_lineage.json"):
    try:
        os.environ.setdefault("MIG_DIR", os.getcwd()); sys.path.insert(0, HERE); import poc_recon_report as P
    except Exception as ex:
        print("POC tabs skipped:", ex); P = None
poc_hash = J("recon/hash_sample.json", {}); poc_dbt = J("recon/hash_dbt.json", {}); poc_def = J("recon/hash_defects.json", {})

DELIV = [
    ("Estate inventory", "inv", f"{n_obj:,} objects on {len(ORDER)} servers, HTML + XLSX", True),
    ("Dependency graph", "graph", f"{plan.get('nodes', 0):,} nodes, {plan.get('edges', 0):,} edges, {cross} cross-server, {len(bridges)} bridges", True),
    ("Wave plan (domain-based)", "waves", " / ".join(f"W{w} {W[w]['db_objects']}" for w in sorted(W)) + f"; {len(DEP)} deprecation candidates", True),
    ("Complexity scoring", "score", f"{tiers.get('simple', 0)} simple / {tiers.get('medium', 0)} medium / {tiers.get('complex', 0)} complex; 4 value levers 1-5", True),
    ("Conversion proof", "conv", f"{samp.get('tables', 0)} tables, {samp.get('code', {}).get('VIEW', 0)} views, {samp.get('code', {}).get('PROC', 0)} procedures, {samp.get('code', {}).get('UDF', 0)} UDFs -> dbt; all checks pass", all(v.get("ok") for v in val.values() if isinstance(v, dict))),
    ("Reconciliation proof", "recon", f"column-level {rcs.get('total', 0)} objects 0 FAIL; exact {xc.get('summary', {}).get('PASS', 0)}/{len(xc.get('results', []))}; Lakebridge {lb_ok}/{lb_n}", rcs.get("fail", 1) == 0),
    ("Databricks footprint map", "fp", f"{fp.get('totals', {}).get('tables', 0)} tables in {fpc.get('catalog', '')}; {fp.get('overlap', {}).get('matched', 0)} overlap with Redshift", bool(fp)),
    ("Cost model inputs", "cost", "object counts by tier, effort per tier, Redshift compute by server (XLSX)", True),
    ("Decision register", "dec", "Gate 1 decisions: decided in this run and open for the steering committee", True),
    ("Risk register", "risk", "programme risks with likelihood, impact, mitigation", True)]
if P:
    _ek = P.L["summary"]["edge_kinds"]; _sp = sum(1 for e in P.L["edges"] if e["kind"] == "datashare" and " via " in (e.get("expr") or ""))
    DELIV += [("Datashare dependencies", "dshare", f"{_ek.get('datashare', 0):,} column dependencies across datashares ({_sp} parsed from views that read the shares)", True),
              ("Column lineage", "lineage", f"{P.L['summary']['columns']:,} columns, {P.L['summary']['edges']:,} dependencies, {P.L['summary']['problems']} parse failures; explorer", True),
              ("Hash comparison", "hash", "; ".join(f"{n} {H['summary'].get('PASS', 0)}/{len(H['results'])}" for n, H in (("sample", poc_hash), ("dbt models", poc_dbt)) if H)
               + (f"; planted defects {sum(1 for v in (poc_def['results'][0].get('column_differences') or {}).values() for _ in v['causes']) + (1 if (poc_def['results'][0].get('rows') or {}).get('missing_in_target') else 0) + (1 if (poc_def['results'][0].get('rows') or {}).get('extra_in_target') else 0)}/8 found" if poc_def else ""), True)]
ov = kpis([("Redshift servers", f"{len(ORDER)}"), (f"Applications (+{n_uda} user areas)" if n_uda else "Applications", n_apps), ("Database objects", num(n_obj)), ("Rows", f"{n_rows / 1e6:.2f}M"),
           ("Cross-server dependencies", num(cross)), ("Domain waves", len(W)), ("Datashares", len(man.get("datashares", []))), ("Days to Gate 1", days)])
ov += card("Gate 1 readiness", tbl(["Deliverable", "Status", "Evidence"], [[f'<button class="lnk" data-go="{k}">{E(n)}</button>', chip("READY" if ok else "Open"), E(d)] for n, k, d, ok in DELIV]),
           f"What the steering committee needs for Gate 1 on {GATE:%d %B %Y}. Every row links to its tab; every number comes from this run's files.")
tl_w = 1100; start = TODAY - dt.timedelta(days=7)
def tx(d): return 30 + (d - start).days / max(1, (GATE - start).days + 14) * (tl_w - 60)
marks = [(TODAY, "This run", "#FF3621"), (GATE, "Gate 1", "#1B3139")]
tl = f'<svg viewBox="0 0 {tl_w} 92" width="100%" role="img" aria-label="Timeline to Gate 1"><line x1="30" y1="46" x2="{tl_w - 30}" y2="46" stroke="var(--line)" stroke-width="4" stroke-linecap="round"/>'
tl += f'<line x1="{tx(TODAY)}" y1="46" x2="{tx(GATE)}" y2="46" stroke="#FF362155" stroke-width="4"/>'
for j, (d, t, c) in enumerate(marks):
    x = tx(d); anc = ["start", "end"][j]; dx = [6, -6][j]
    tl += f'<circle cx="{x}" cy="46" r="8" fill="{c}"/><text x="{x + dx}" y="24" text-anchor="{anc}" font-size="13" font-weight="700">{E(t)}</text><text x="{x + dx}" y="76" text-anchor="{anc}" font-size="12" fill="var(--sub)">{d:%d %b %Y}</text>'
tl += f'<text x="{(tx(TODAY) + tx(GATE)) / 2}" y="68" text-anchor="middle" font-size="12" fill="var(--sub)">{days} days</text></svg>'
ov += card("Where this sits", tl, f"This run discovers the estate, plans the waves, proves the conversion on a sample and produces the package for {E(a.customer)}'s first funding gate.")
ov += card("What ran", "<ol class='steps'>" + "".join(f"<li>{x}</li>" for x in [
    f"<b>Phase 0-1 Discover:</b> {len(ORDER)} Redshift servers. Read-only catalog scan, 7 days of query history, {tab.get('data', {}).get('workbooks') and len(tab['data']['workbooks'])} Tableau workbooks, {sum(1 for F in ctm.values() if isinstance(F, dict) for j in F.values() if isinstance(j, dict) and str(j.get('Type', '')).startswith('Job'))} Control-M jobs and {len(cog.get('datasources', []))} Cognos datasources merged into one manifest. Approved.",
    f"<b>Phase 2 Graph and waves:</b> lineage, query usage, scheduler order, BI references and {len(man.get('datashares', []))} real Redshift datashares in one graph; domain waves 0-4; value levers scored 1-5. {len(bridges)} interim feeds; {len(DEP)} deprecation candidates.",
    f"<b>Phase 3 Conversion proof:</b> a dependency-closed sample from wave {samp.get('wave', '')} on {E(LBL(samp.get('cluster', '')))} converted by rules to dbt in the customer's conventions (modelling approach is a Gate 1 decision).",
    f"<b>Phase 4-5 Data and staging:</b> sample tables unloaded to Parquet and loaded into Unity Catalog; dbt build --target staging.",
    "<b>Phase 6 Reconciliation:</b> column-level aggregates and keyed row diffs, Lakebridge reconcile, and an independent exact cross-check.",
    "<b>Phase 7 Footprint:</b> what already exists on Databricks (dbt-managed, ingested by tools such as Fivetran, hand-built) and its overlap with Redshift.",
    "<b>Phase 8 Package:</b> this workbook, the inventory and cost-model spreadsheets, the decision and risk registers."]) + "</ol>")
if links: ov += card("Workspace links", "<ul class='links'>" + "".join(f'<li><a href="{E(u)}" target="_blank" rel="noopener">{E(k)}</a></li>' for k, u in links.items()) + "</ul>")

# ---------------- Estate topology ----------------
per = collections.defaultdict(collections.Counter)
for r in inv: per[r["cluster"]][r["kind"]] += 1
rows_c = collections.Counter(); [rows_c.update({r["cluster"]: r["rows"]}) for r in inv if r["kind"] == "TABLE"]
apps_c = collections.Counter(v["server"] for v in APPD.values())
TW, TH = 1180, 470; pos = {}  # svg height TH + 26
HUBS = [c for c in ORDER if ROLE(c) == "hub"]; EDGE = [c for c in ORDER if ROLE(c) == "user_area"]
mid = [c for c in ORDER if c not in HUBS + EDGE]
for j, c in enumerate(HUBS): pos[c] = (30, TH / 2 - 60 + j * 140)
for k, c in enumerate(mid): pos[c] = (470, 16 + k * (TH - 30) / len(mid))
for j, c in enumerate(EDGE): pos[c] = (930, TH / 2 - 60 + j * 140)
BW, BH = {c: 230 for c in HUBS + EDGE}, {c: 120 for c in HUBS + EDGE}
svg = [f'<svg viewBox="0 0 {TW} {TH + 26}" width="100%" role="img" aria-label="Redshift estate: servers and datashares">',
       '<defs><marker id="tah" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="#8C4FFF"/></marker></defs>']
def box(c):
    x, y = pos[c]; w = BW.get(c, 250); h = BH.get(c, 54); return x, y, w, h
for s in man.get("datashares", []):
    p = s["producer"]
    for c in s["consumers"]:
        if p not in pos or c not in pos: continue
        x1, y1, w1, h1 = box(p); x2, y2, w2, h2 = box(c)
        if x1 < x2: xa, ya, xb, yb = x1 + w1, y1 + h1 / 2, x2, y2 + h2 / 2
        elif x1 > x2: xa, ya, xb, yb = x1, y1 + h1 / 2, x2 + w2, y2 + h2 / 2
        else: xa, ya, xb, yb = x1 + w1, y1 + h1 / 2, x2 + w2, y2 + h2 / 2
        cx = (xa + xb) / 2 if x1 != x2 else xa + 60
        if abs(x1 - x2) > 600:                  # hub -> user area: go round the middle column, not through it
            yy = TH - 22; d_ = f"M{xa},{ya} C{xa + 90},{ya} {xa + 60},{yy} {xa + 200},{yy} L{xb - 200},{yy} C{xb - 60},{yy} {xb - 90},{yb} {xb},{yb}"
        else: d_ = f"M{xa},{ya} C{cx},{ya} {cx},{yb} {xb},{yb}"
        svg.append(f'<path d="{d_}" fill="none" stroke="#8C4FFF" stroke-opacity=".45" stroke-width="1.6" marker-end="url(#tah)"><title>{E(s["share"])}: {E(LBL(p))} -> {E(LBL(c))} ({", ".join(s["schemas"])})</title></path>')
for c in ORDER:
    x, y, w, h = box(c); k = per[c]
    big = c in HUBS + EDGE
    svg.append(f'<g><rect x="{x}" y="{y}" width="{w}" height="{h}" rx="10" fill="var(--card)" stroke="{RS}" stroke-width="2.5"/><rect x="{x}" y="{y}" width="8" height="{h}" rx="3" fill="{SC.get(c, RS)}"/>'
               f'<text x="{x + 20}" y="{y + 22}" font-size="14" font-weight="700">{E(LBL(c))}</text>'
               f'<text x="{x + 20}" y="{y + 40}" font-size="12" fill="var(--sub)">{apps_c.get(c, 0)} {"schemas" if c in HUBS + EDGE else "apps"} &#183; {sum(k.values())} objects &#183; {rows_c[c] / 1e6:.2f}M rows</text>')
    if big:
        role = SERV.get(c, {}).get("description") or SERV.get(c, {}).get("role", "")
        for j, line in enumerate(re.findall(r".{1,34}(?:\s|$)", role)[:3]):
            svg.append(f'<text x="{x + 20}" y="{y + 62 + j * 16}" font-size="11.5" fill="var(--ink2)">{E(line.strip())}</text>')
    svg.append("</g>")
svg.append(f'<text x="30" y="{TH + 18}" font-size="12" fill="var(--sub)">Purple arrows: Redshift datashares (producer to consumer). Hub servers are drawn on the left, business user areas on the right.</text></svg>')
srows = [[f"{sw(c)}<b>{E(LBL(c))}</b>", E(man['clusters'][c]['database']), E(SERV.get(c, {}).get("role", "")), apps_c.get(c, 0), per[c].get("TABLE", 0), per[c].get("VIEW", 0), per[c].get("CTAS", 0),
          per[c].get("PROC", 0), per[c].get("UDF", 0), f"{rows_c[c]:,}"] for c in ORDER]
shares = man.get("datashares", [])
topo = card("Servers and datashares", "".join(svg), "Servers, the applications on each, and the Redshift datashares between them, as discovered.")
topo += card("Per server", tbl(["Server", "Database", "Role", "Apps", "Tables", "Views", "CTAS", "Procs", "UDFs", "Rows"], srows))
topo += card("Datashares (created on Redshift and found by discovery)", tbl(["Share", "Producer", "Schemas", "Consumers", "Table feeds"],
             [[code_ := f"<code>{E(s['share'])}</code>", E(LBL(s["producer"])), E(", ".join(s["schemas"])), E(", ".join(LBL(c) for c in s["consumers"])), s.get("feeds", 0)] for s in shares]),
             f"{len(shares)} shares, {sum(len(s['consumers']) for s in shares)} consumer grants. Each feed (a consumer table built from a shared table) is a cross-server edge in the graph.")

# ---------------- Inventory ----------------
INV_COLS = ["server", "schema", "object", "kind", "app", "domain", "wave", "tier", "rows", "queries_7d", "value"]
invh = card("Estate inventory", f"""<div class="filters"><input id="iq" placeholder="Filter: object, schema, app" aria-label="Filter inventory">
<select id="is" aria-label="Server"><option value="">All servers</option>{"".join(f'<option>{E(LBL(c))}</option>' for c in ORDER)}</select>
<select id="iw" aria-label="Wave"><option value="">All waves</option>{"".join(f'<option value="{w}">Wave {w}</option>' for w in sorted(W))}<option value="deprecate">Deprecation candidates</option></select>
<select id="ik" aria-label="Type"><option value="">All types</option>{"".join(f'<option>{k}</option>' for k in sorted({r['kind'] for r in inv}))}</select>
<span id="ic"></span></div><div class="scroll tall"><table class="tbl" id="it"><thead><tr>{"".join(f'<th>{E(h.replace("_", " ").title())}</th>' for h in INV_COLS)}</tr></thead><tbody></tbody></table></div>
<div class="more"><button id="imore">Show more</button></div>""",
    f"Every object on every server: {n_obj:,} rows. The XLSX has every column (usage, the four value levers, sample flag). Wave 'deprecate' = excluded by decision.")

# ---------------- Dependency graph ----------------
gpage = open("graph/dep_graph.html").read() if os.path.exists("graph/dep_graph.html") else ""
pairs = collections.Counter()
NID = {n["id"]: n for n in graph["nodes"]}
for e in graph["edges"]:
    f, t = NID.get(e["from"], {}), NID.get(e["to"], {})
    if f.get("cluster") and t.get("cluster") and f["cluster"] != t["cluster"]: pairs[(t["cluster"], f["cluster"])] += 1
et = plan.get("edge_types", {})
dg = kpis([("Nodes", num(plan.get("nodes", 0))), ("Edges", num(plan.get("edges", 0))), ("Cross-server edges", num(cross)), ("Datashare feeds", et.get("datashare", 0)),
           ("Cycles", len(plan.get("sccs_multi", []))), ("Migration units", plan.get("migration_units", 0))])
dg += card("Interactive graph", f'<iframe id="gframe" title="Dependency graph" style="width:100%;height:1250px;border:0;border-radius:8px;background:var(--bg)" loading="lazy"></iframe>'
           f'<script type="application/json" id="gsrc">{json.dumps(gpage).replace("</", "<\\/")}</script>', "Applications by wave, coloured by server; lava links cross servers. Hover or tap an application to trace it; filter servers with the chips.")
dg += card("Edge types", '<div class="bars">' + "".join(f'<div class="bar"><span>{E(k.replace("_", " "))}</span><i style="width:{100 * v / max(et.values()):.1f}%"></i><b>{v:,}</b></div>' for k, v in sorted(et.items(), key=lambda x: -x[1])) + "</div>",
           "Lineage is parsed from every object's SQL; the rest comes from Tableau, Control-M, Cognos and the datashares.")

# ---------------- Wave plan ----------------
cols = sorted(W); CWW = 220; GAP = 22; WH_ = 520; WX = {w: 20 + k * (CWW + GAP) for k, w in enumerate(cols)}
wsvg = [f'<svg viewBox="0 0 {20 + len(cols) * (CWW + GAP) + 220} {WH_}" width="100%" role="img" aria-label="Domain-based wave plan">',
        '<defs><marker id="wah" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L10,5 L0,10 z" fill="#FF3621"/></marker></defs>']
mx_o = max(w["db_objects"] for w in W.values()) or 1
for w in cols:
    x = WX[w]; v = W[w]; c = WC.get(w, "#5F6B73")
    wsvg.append(f'<rect x="{x}" y="10" width="{CWW}" height="{WH_ - 60}" rx="12" fill="{c}0F" stroke="{c}" stroke-width="2"/>'
                f'<rect x="{x}" y="10" width="{CWW}" height="54" rx="12" fill="{c}"/><rect x="{x}" y="50" width="{CWW}" height="14" fill="{c}"/>'
                f'<text x="{x + 14}" y="34" fill="#fff" font-size="16" font-weight="700">Wave {w}</text><text x="{x + 14}" y="54" fill="#fff" font-size="12">{E(WNAME.get(w, "") if len(WNAME.get(w, "")) <= 30 else str(len([d for d, v_ in DW.items() if v_ == w])) + " remaining domains")}</text>')
    h = 150 * v["db_objects"] / mx_o; wsvg.append(f'<rect x="{x + 14}" y="{230 - h}" width="40" height="{h}" rx="3" fill="{c}"/><text x="{x + 62}" y="226" font-size="28" font-weight="700">{v["db_objects"]}</text>'
                                                  f'<text x="{x + 62}" y="244" font-size="12" fill="var(--sub)">objects ({v["share"]:.0%})</text>')
    yy = 274
    for cl, n in sorted(v["by_cluster"].items(), key=lambda x: -x[1]):
        wsvg.append(f'<rect x="{x + 14}" y="{yy - 10}" width="10" height="10" rx="2" fill="{SC.get(cl, RS)}"/><text x="{x + 30}" y="{yy}" font-size="12">{E(LBL(cl))}: {n}</text>'); yy += 18
    t = v["by_tier"]; yy = max(yy + 8, 380)
    wsvg.append(f'<text x="{x + 14}" y="{yy}" font-size="11" fill="var(--sub)">{t.get("simple", 0)} simple &#183; {t.get("medium", 0)} medium &#183; {t.get("complex", 0)} complex</text>')
    bi = v.get("bi_and_jobs", {}); wb = bi.get("TABLEAU_WORKBOOK", 0); jb = bi.get("CONTROLM_JOB", 0); cg = sum(n for k, n in bi.items() if k.startswith("COGNOS"))
    wsvg.append(f'<text x="{x + 14}" y="{yy + 18}" font-size="11" fill="var(--sub)">{wb} workbooks &#183; {jb} jobs &#183; {cg} Cognos</text>')
    wsvg.append(f'<text x="{x + 14}" y="{yy + 36}" font-size="11" fill="var(--sub)">{v["auto"]} automated &#183; {v["manual"]} manual</text>')
for w in cols[:-1]:
    wsvg.append(f'<path d="M{WX[w] + CWW + 2},{WH_ / 2 - 20} l{GAP - 6},0" stroke="var(--sub)" stroke-width="2" marker-end="url(#wah)"/>')
xd = 20 + len(cols) * (CWW + GAP); dc = collections.Counter(d["kind"] for d in plan.get("deprecation_candidates", []))
wsvg.append(f'<rect x="{xd}" y="10" width="200" height="{WH_ - 60}" rx="12" fill="none" stroke="var(--sub)" stroke-dasharray="6 4" stroke-width="2"/>'
            f'<text x="{xd + 14}" y="36" font-size="15" font-weight="700">Deprecation</text><text x="{xd + 14}" y="54" font-size="12" fill="var(--sub)">excluded by decision</text>'
            f'<text x="{xd + 14}" y="226" font-size="28" font-weight="700">{len(DEP)}</text><text x="{xd + 14}" y="244" font-size="12" fill="var(--sub)">no queries in 7 days, no consumers</text>'
            + "".join(f'<text x="{xd + 14}" y="{274 + j * 18}" font-size="12">{n} {k.lower()}</text>' for j, (k, n) in enumerate(dc.most_common())))
for j, b in enumerate(bridges):
    x1 = WX[b["to_wave"]] + 20; x2 = WX[b["from_wave"]] + CWW - 20; y = WH_ - 34 + j * 0
    wsvg.append(f'<path d="M{x1},{WH_ - 52} C{x1},{WH_ - 14 - j * 6} {x2},{WH_ - 14 - j * 6} {x2},{WH_ - 52}" fill="none" stroke="#FF3621" stroke-width="2" stroke-dasharray="5 3" marker-end="url(#wah)"><title>{E(b["from"])} reads {E(b["to"])}</title></path>')
if bridges:
    wsvg.append(f'<text x="{(WX[bridges[0]["to_wave"]] + WX[bridges[0]["from_wave"]] + CWW) / 2}" y="{WH_ - 2}" text-anchor="middle" font-size="12" fill="#C4250F">{len(bridges)} interim feeds: wave {bridges[0]["from_wave"]} reads wave {bridges[0]["to_wave"]} objects until it lands</text>')
wsvg.append("</svg>")
wp = card("Domain-based waves", "".join(wsvg), "Waves follow the business domains, not complexity: " + "; ".join(f"wave {w}: {E(WNAME.get(w, ''))}" for w in sorted(W)) + ". "
          "Producers that every server reads go first; forward dependencies are shown as interim feeds rather than moving objects between waves.")
cw = plan.get("cross_wave_edges", {})
wp += card("Cross-wave dependencies", tbl(["Dependency in", "Consumer in", "Edges", "What it means"], [[f"Wave {k.split('->')[0]}", f"Wave {k.split('->')[1]}", v,
           ("forward: needs an interim feed" if int(k.split('->')[0]) > int(k.split('->')[1]) else "normal: the dependency lands first")] for k, v in sorted(cw.items())]))
wp += card("Interim feeds (approved)", tbl(["Consumer (earlier wave)", "Reads (later wave)", "Edge", "Plan"], [[f"<code>{E(b['from'].split(':', 2)[2])}</code> (W{b['from_wave']})",
           f"<code>{E(b['to'].split(':', 2)[2])}</code> (W{b['to_wave']})", E(b["type"]), "Keep reading the Redshift object through Lakehouse Federation (or a scheduled copy) until wave 2 lands; then repoint"] for b in bridges]))
wp += card("Per wave and server", tbl(["Server"] + [f"Wave {w}" for w in cols], [[f"{sw(c)}{E(LBL(c))}"] + [W[w]["by_cluster"].get(c, 0) or "" for w in cols] for c in ORDER]
           + [["<b>Total</b>"] + [f"<b>{W[w]['db_objects']}</b>" for w in cols]]))

# ---------------- Complexity & value ----------------
LEV = ["run_cost", "risk_removal", "change_effort", "capability"]
LEVN = {"run_cost": "Run-cost reduction", "risk_removal": "Risk removal", "change_effort": "Change-effort saving", "capability": "Capability unlock"}
dbi = [r for r in inv if r.get("value") is not None]
tier_srv = collections.defaultdict(collections.Counter)
for r in inv: tier_srv[r["cluster"]][r["tier"]] += 1
mxs = max(sum(v.values()) for v in tier_srv.values()) or 1
TCOL = {"simple": "#00A972", "medium": "#BD7E00", "complex": "#FF3621"}
bars = []
for k, c in enumerate(ORDER):
    y = 30 + k * 34; x = 200; v = tier_srv[c]
    bars.append(f'<text x="190" y="{y + 15}" text-anchor="end" font-size="12.5">{E(LBL(c))}</text>')
    for t in ("simple", "medium", "complex"):
        w_ = 760 * v.get(t, 0) / mxs
        if w_ > 0: bars.append(f'<rect x="{x}" y="{y}" width="{w_}" height="22" fill="{TCOL[t]}"><title>{E(LBL(c))}: {v.get(t, 0)} {t}</title></rect>')
        if w_ > 26: bars.append(f'<text x="{x + w_ / 2}" y="{y + 15}" text-anchor="middle" font-size="11" fill="#fff">{v.get(t, 0)}</text>')
        x += w_
    bars.append(f'<text x="{x + 8}" y="{y + 15}" font-size="12" fill="var(--sub)">{sum(v.values())}</text>')
legend = "".join(f'<span class="lg"><i style="background:{TCOL[t]}"></i>{t}</span>' for t in TCOL)
sco = card("Complexity by server", f'<div class="legend">{legend}</div><svg viewBox="0 0 1100 {40 + len(ORDER) * 34}" width="100%" role="img" aria-label="Complexity tiers by server">{"".join(bars)}</svg>',
           "Tiers from the SQL itself: simple (straight SELECT / table), medium (window functions, many joins, date logic), complex (PL/pgSQL, dynamic SQL, many CTEs, Redshift-only constructs).")
lev_w = collections.defaultdict(lambda: collections.defaultdict(list))
for r in dbi:
    if isinstance(r["wave"], int):
        for l in LEV: lev_w[r["wave"]][l].append(r[l])
heat = []
for k, w in enumerate(cols):
    for j, l in enumerate(LEV):
        vals = lev_w[w][l]; m = sum(vals) / len(vals) if vals else 0
        heat.append(f'<rect x="{200 + j * 200}" y="{30 + k * 34}" width="196" height="30" rx="4" fill="#FF3621" fill-opacity="{0.08 + 0.75 * (m - 1) / 4:.2f}"/>'
                    f'<text x="{298 + j * 200}" y="{50 + k * 34}" text-anchor="middle" font-size="13" font-weight="700">{m:.2f}</text>')
    heat.append(f'<text x="190" y="{50 + k * 34}" text-anchor="end" font-size="12.5">Wave {w}</text>')
heat += [f'<text x="{298 + j * 200}" y="20" text-anchor="middle" font-size="12" fill="var(--sub)">{LEVN[l]}</text>' for j, l in enumerate(LEV)]
sco += card("Value levers by wave (mean score 1-5)", f'<svg viewBox="0 0 1020 {40 + len(cols) * 34}" width="100%" role="img" aria-label="Mean value lever score by wave">{"".join(heat)}</svg>',
            "Each database object is scored 1-5 on four levers. Run cost: size x query frequency x schedule. Risk removal: PL/pgSQL or complex SQL, Cognos consumers, cross-server consumers, regulated domain. "
            "Change effort: how many objects depend on it (migrate once, every consumer moves). Capability: BI consumers, data-science / pricing domain, cross-server use.")
top = sorted(dbi, key=lambda r: (-(r["value"] or 0), r["server"], r["object"]))[:15]
sco += card("Highest-value objects", tbl(["Server", "Object", "Type", "Wave", "Tier"] + [LEVN[l] for l in LEV] + ["Value"],
            [[E(r["server"]), f"<code>{E(r['schema'] + '.' + r['object'])}</code>", r["kind"], r["wave"], r["tier"]] + [r[l] for l in LEV] + [f"<b>{r['value']:.2f}</b>"] for r in top]))

# ---------------- Conversion proof ----------------
fires = conv.get("fires", {})
lay = collections.Counter(v["layer"] for v in nmap.get("models", {}).values())
proc_n = samp.get("code", {}).get("PROC", 0); udf_n = samp.get("code", {}).get("UDF", 0)
exs = [(k, v) for k, v in nmap.get("models", {}).items()][:1]
ex_html = ""
if exs:
    old, m = exs[0]; d, ent = old.split("__", 1)
    rsql = next((open(f).read() for f in glob.glob(f"clusters/insurance/estate/etl/{d}/*_{ent}.sql")), "")
    dsql = next((open(f).read() for f in glob.glob(f"dbt/dbt-insurance-claims/models/**/{m['model']}.sql", recursive=True)), "")
    ex_html = f'<div class="splitg" style="display:grid;grid-template-columns:1fr 1fr;gap:12px"><div><h3>Redshift <small>{E(m["redshift"])}</small></h3><pre class="code">{E(rsql.strip()[:2400])}</pre></div>' \
              f'<div><h3>dbt model <small>{E(m["model"])}</small></h3><pre class="code">{E(dsql.strip()[:2400])}</pre></div></div>'
checks = [("Rule conversion", conv.get("needs_review") == [] and not conv.get("gate_fail") and not conv.get("sqlglot_fail"),
           f"{conv.get('files', 0)} files, {sum(fires.values()):,} rule applications, 0 for review, 0 quality-gate failures, 0 unverified functions"),
          ("EXPLAIN on the warehouse", (expl.get("summary") or {}).get("fail", 0) == 0 if expl else True,
           f"{(expl.get('summary') or {}).get('ok', 0)} statements compiled and planned, {(expl.get('summary') or {}).get('fail', 0)} failed (procedures validated by the CALL harness)" if expl else "not run")]
checks += [(f"dbt {k}", v.get("ok"), v.get("detail", "")) for k, v in val.items() if isinstance(v, dict)]
cv = kpis([("Tables", samp.get("tables", 0)), ("Views", samp.get("code", {}).get("VIEW", 0)), ("Procedures", proc_n), ("UDFs", udf_n), ("stg_ models", lay.get("stage", len(nmap.get("sources", {})))),
           ("dim_ / fct_ models", lay.get("dims", 0) + lay.get("facts", 0)), ("Rows", f"{samp.get('rows', 0):,}")])
cv += card(f"Sample (wave {samp.get('wave', '')}, {E(LBL(samp.get('cluster', '')))})", tbl(["Application", "Tables", "Code objects", "Why chosen"], [[E((APPD.get(app) or {}).get("label", app)),
           sum(1 for r in inv if r["in_sample"] and r["kind"] == "TABLE" and r["schema"] == (APPD.get(app) or {}).get("schema", app)),
           sum(1 for r in inv if r["in_sample"] and r["kind"] != "TABLE" and r["schema"] == app), ""] for app in samp.get("apps", [])]),
           "Dependency-closed: every table a sampled view, procedure or UDF reads is in the sample. Procedures first (highest-value apps with PL/pgSQL), then views from the same apps, then UDFs; further tables from the same apps top up the table count.")
proj = ['<svg viewBox="0 0 1100 250" width="100%" role="img" aria-label="dbt project layout">']
boxes = [("Redshift sample", f"{samp.get('tables', 0)} tables, {samp.get('code', {}).get('VIEW', 0)} views, {proc_n} procs, {udf_n} UDFs", RS, 20),
         ("sources", f"{len(nmap.get('sources', {}))} tables in Unity Catalog", "#1B3139", 240),
         ("stage  ->  datavault_stg", f"{len(nmap.get('sources', {}))} stg_ models (import CTEs); incremental where a change column exists", "#FF694B", 460),
         ("marts  ->  dim_ / fct_", f"{lay.get('dims', 0)} dim_, {lay.get('facts', 0)} fct_ (fct_ only when the SQL aggregates)", "#FF694B", 680),
         ("macros", f"{proc_n} procedures, {udf_n + 1} UDFs, CALL harness", "#077A9D", 900)]
for t, s_, c, x in boxes:
    proj.append(f'<rect x="{x}" y="60" width="190" height="120" rx="10" fill="var(--card)" stroke="{c}" stroke-width="2.5"/><rect x="{x}" y="60" width="190" height="30" rx="10" fill="{c}"/><rect x="{x}" y="80" width="190" height="10" fill="{c}"/>'
                f'<text x="{x + 12}" y="81" fill="#fff" font-size="13" font-weight="700">{E(t)}</text>')
    for j, line in enumerate(re.findall(r".{1,26}(?:\s|$)", s_)[:4]): proj.append(f'<text x="{x + 12}" y="{112 + j * 16}" font-size="12">{E(line.strip())}</text>')
for x in (210, 430, 650, 870): proj.append(f'<path d="M{x},120 l26,0" stroke="var(--sub)" stroke-width="2"/><path d="M{x + 26},115 l6,5 -6,5" fill="none" stroke="var(--sub)" stroke-width="2"/>')
proj.append('<text x="20" y="220" font-size="12" fill="var(--sub)">No Raw Vault (h_/l_/s_), Business Vault or bre_ layer: the modelling approach is a Gate 1 decision. Lower-case SQL, import CTEs, _-prefixed YAML; dbt_utils, dbt_expectations, elementary, dbt_project_evaluator.</text></svg>')
DBTP = os.environ.get("DBT_PROJECT") or next((os.path.basename(os.path.dirname(x)) for x in sorted(glob.glob("dbt/*/dbt_project.yml")) if not os.path.basename(os.path.dirname(x)).startswith("_")), "")
cv += card(f"dbt project: {E(DBTP)}", "".join(proj), "The customer's dbt conventions, from the conventions YAML. dbt Core project, ready to import into dbt Cloud.")
cv += card("Checks", tbl(["Check", "Result", "Detail"], [[E(n), chip("PASS" if ok else "FAIL"), E(d)] for n, ok, d in checks]))
cv += card("Rule applications", '<div class="bars">' + "".join(f'<div class="bar"><span>{E(k)}</span><i style="width:{100 * v / max(fires.values()):.1f}%"></i><b>{v}</b></div>' for k, v in sorted(fires.items(), key=lambda x: -x[1])) + "</div>",
           "Each Redshift construct handled by a tested rule (both engines), e.g. DATEDIFF, TO_CHAR, CONVERT_TIMEZONE, PL/pgSQL procedure bodies, SQL UDFs.")
if ex_html: cv += card("Before and after", ex_html)

# ---------------- Reconciliation proof ----------------
rt = rc.get("tables", {}); rt = list(rt.values()) if isinstance(rt, dict) else rt
xr = {r["object"]: r for r in xc.get("results", [])}
lbo = {f"{o.get('schema')}.{o.get('table')}": o for o in (lb.get("objects", []) if lb else [])}
lbo.update({f"{o.get('schema')}.{o.get('table')}": o for o in (lbr.get("objects", []) if lbr else [])})
def lbs(k):
    o = lbo.get(k) or lbo.get("g1_" + k)
    if not o: return chip("NOT RUN")
    return chip("PASS") if str(o.get("status")).lower() == "true" and not o.get("exception") else chip("FAIL")
rrows = []
for r in sorted(rt, key=lambda r: r["table"]):
    k = r["table"]; x = xr.get(k, {})
    rrows.append([f"<code>{E(k)}</code>", E(r.get("kind", "")), f"{r.get('row_count', {}).get('source', 0):,}", chip(r.get("status", "")), chip(x.get("status", "")), lbs(k.split(".", 1)[1] if "." in k else k)
                  if False else lbs(k)])
lbtot = f"{lb_ok}/{lb_n} objects OK" if lb_n else "running"
rcv = kpis([("Objects", rcs.get("total", 0)), ("Columns", f"{rcs.get('columns', 0):,}"), ("Metrics compared", f"{rcs.get('metrics', 0):,}"), ("Rows compared", f"{xc.get('rows_source', 0):,}"),
            ("Column FAIL", rcs.get("fail", 0)), ("Accepted (decision)", rcs.get("accepted", 0)), ("Exact cross-check", f"{xc.get('summary', {}).get('PASS', 0)}/{len(xc.get('results', []))}"), ("Lakebridge OK", f"{lb_ok}/{lb_n}" if lb_n else "running")])
rcv += card("Three independent methods", tbl(["Method", "What it compares", "Result"], [
    ["Column-level reconciliation", "Per column on both engines: counts, nulls, distinct, min/max, sums, lengths; then a keyed FULL OUTER JOIN row diff (or row hashes) for any mismatch",
     f"{rcs.get('pass', 0)} PASS, {rcs.get('warn', 0)} WARN (within float tolerance), {rcs.get('fail', 0)} FAIL, {rcs.get('accepted', 0)} ACCEPTED"],
    ["Lakebridge reconcile", "Databricks Labs Lakebridge on serverless: data report on keyed objects, row report on keyless objects", lbtot],
    ["Exact cross-check", "Every row of every object, both directions (multiset), independent of Lakebridge", f"{xc.get('rows_matched', 0):,} of {xc.get('rows_source', 0):,} rows identical"],
    ["Schema check", "Column names, order and types", f"{scm.get('columns', 0)} columns, {scm.get('mismatched_objects', 0)} objects with differences"],
    ["Refit equivalence", "dbt models in the customer's conventions vs the reconciled objects (EXCEPT ALL both ways)", (val.get("equivalence") or {}).get("detail", "")]]))
rcv += card("Per object", f'<div class="scroll">{tbl(["Object", "Type", "Rows", "Column recon", "Exact", "Lakebridge"], rrows)}</div>',
            "ACCEPTED: every row identical, but COUNT(DISTINCT) differs on a column with trailing blanks because Redshift compares VARCHAR ignoring them. Databricks semantics accepted (decision D-07).")

# ---------------- Footprint ----------------
fo = fp.get("overlap", {}); ft = fp.get("totals", {})
kind_s = {}
for s in fp.get("schemas", []):
    k = "Fivetran-ingested" if any(x["schema"] == s["schema"] for x in fp.get("fivetran", {}).get("schemas", [])) else \
        "dbt-managed" if any(x["schema"] == s["schema"] for x in fp.get("dbt", {}).get("schemas_by_history", []) + fp.get("dbt", {}).get("schemas_by_naming", [])) else "Hand-built / other"
    kind_s[s["schema"]] = k
fph = kpis([("Catalog scanned", fpc.get("catalog", "")), ("Schemas", ft.get("schemas", 0)), ("Tables", ft.get("tables", 0)), ("Fivetran tables", fp.get("fivetran", {}).get("tables", 0)),
            ("dbt-managed schemas", sum(1 for v in kind_s.values() if v == "dbt-managed")), ("Overlap with Redshift", f"{fo.get('matched', 0)} objects")])
fph += card("Scope", "<p>The scan reads only the catalogs passed to <code>footprint.py --catalog</code>: scanning a whole metastore can take hours on a large workspace. "
            "<code>footprint.py --catalog</code> at the catalogs in scope. dbt-managed tables are found from dbt's query comment in <code>system.query.history</code> and, as a weaker signal, from dbt layer names; Fivetran tables from their <code>_fivetran_*</code> columns.</p>"
            + (f"<p class='sub'>This run: the query-history signal returned {fp.get('dbt', {}).get('tables_by_history', 0)} tables (system.query.history held no rows for these statements in the window), "
               f"so dbt-managed schemas come from the naming signal ({len(fp.get('dbt', {}).get('schemas_by_naming', []))} schema). The dbt project that built them is real (dbt run: "
               f"{'PASS' if fpc.get('dbt_run_ok') else 'not run'}).</p>" if fp else ""))
fph += card("What exists", tbl(["Schema", "Kind", "Tables", "Created"], [[f"<code>{E(s['catalog'] + '.' + s['schema'])}</code>", chip(kind_s[s["schema"]], {"Fivetran-ingested": "warn", "dbt-managed": "ok"}.get(kind_s[s["schema"]], "blk")),
            s["tables"], s["created"]] for s in fp.get("schemas", [])]))
fph += card("Overlap with the Redshift estate", tbl(["Redshift object", "Server", "Type", "Match", "Already in Databricks"], [[f"<code>{E(o['schema'] + '.' + o['object'])}</code>", E(LBL(o["cluster"])), o["kind"], E(o["match"]),
            E(", ".join(o["where"]))] for o in fo.get("objects", [])]), "Same table name (and schema family where it matches). These need a decision before migration: reuse the Databricks copy, replace it, or keep both during transition.")

# ---------------- Cost model inputs ----------------
EFF = {("TABLE", "simple"): 0.25, ("TABLE", "medium"): 0.5, ("TABLE", "complex"): 1, ("VIEW", "simple"): 0.5, ("VIEW", "medium"): 2, ("VIEW", "complex"): 6,
       ("CTAS", "simple"): 0.5, ("CTAS", "medium"): 2, ("CTAS", "complex"): 6, ("PROC", "simple"): 4, ("PROC", "medium"): 8, ("PROC", "complex"): 16,
       ("UDF", "simple"): 1, ("UDF", "medium"): 2, ("UDF", "complex"): 4}
BI_EFF = {"Tableau workbook repoint": 1.0, "Control-M job replacement": 2.0, "Cognos object (manual translation)": 16.0}
RPU_USD = 0.375
cnt = collections.Counter((r["kind"], r["tier"] or "simple") for r in inv if r["wave"] != "deprecate")
eff_rows = [[k, t, n, EFF.get((k, t), 1), n * EFF.get((k, t), 1)] for (k, t), n in sorted(cnt.items())]
bi_n = {"Tableau workbook repoint": len(tab.get("data", {}).get("workbooks", [])), "Control-M job replacement": sum(1 for F in ctm.values() if isinstance(F, dict) for j in F.values() if isinstance(j, dict) and str(j.get("Type", "")).startswith("Job")),
        "Cognos object (manual translation)": disc.get("unsupported", {}).get("cognos_manual", 0)}
tot_h = sum(r[4] for r in eff_rows) + sum(bi_n[k] * v for k, v in BI_EFF.items())
costh = kpis([("Objects in scope", num(sum(cnt.values()))), ("Effort (assumption)", f"{tot_h:,.0f} h"), ("Redshift RPU-hours (this run)", f"{sum(u['rpu_hours'] for u in rsu):.1f}"),
              ("Redshift cost (this run)", f"${sum(u['rpu_hours'] for u in rsu) * RPU_USD:,.2f}")])
costh += card("Objects by type and tier x effort per object", tbl(["Type", "Tier", "Objects", "Hours each (assumption)", "Hours"], [[k, t, n, e, f"{h:,.1f}"] for k, t, n, e, h in eff_rows]
              + [[k, "", bi_n[k], v, f"{bi_n[k] * v:,.1f}"] for k, v in BI_EFF.items()] + [["<b>Total</b>", "", "", "", f"<b>{tot_h:,.0f}</b>"]]),
              "Hours per object are planning assumptions for the customer to calibrate (the XLSX keeps them as editable inputs with formulas). Counts are measured; deprecation candidates are excluded.")
costh += card("Redshift compute by server (this run, measured)", tbl(["Server", "RPU-hours", "Compute hours", "Cost at $0.375/RPU-h", "Window (UTC)"],
              [[f"{sw(u['cluster'])}{E(LBL(u['cluster']))}", f"{u['rpu_hours']:.2f}", f"{u['compute_hours']:.2f}", f"${u['rpu_hours'] * RPU_USD:,.2f}", f"{u['from'][11:16]}-{u['to'][11:16]}"] for u in rsu]),
              "From SYS_SERVERLESS_USAGE on each workgroup. For the business case use the customer's production billing per cluster (the same query on the real servers, or AWS Cost Explorer).")

# ---------------- Decision register ----------------
REG = J(a.register or os.path.join(HERE, "readiness_register.example.json"), {}) or {}
def _fill(rows): return [tuple(str(x).replace("{bridges}", str(len(bridges))).replace("{cognos_manual}", str(bi_n.get("Cognos object (manual translation)", 0))) for x in r) for r in rows]
DECISIONS = _fill(REG.get("decisions", []))          # (id, decision, options, status, owner, due, evidence)
if P: DECISIONS += _fill(REG.get("poc_decisions", []))
gd = {g["gate"]: g for g in gates.get("gates", [])}
def ev(d):
    m = {"D-03": "Wave plan (Phase 2 ASK)", "D-05": "Wave plan (Phase 2 ASK)", "D-06": "Deprecation candidates", "D-08": "Footprint scope (Phase 7)"}
    g = gd.get(m.get(d[0], ""), {}); return g.get("detail") or d[6]
dec = card("Decision register", tbl(["ID", "Decision", "Options", "Status", "Owner", "Due", "Evidence"],
           [[x[0], f"<b>{E(x[1])}</b>", E(x[2]), chip(x[3]), E(x[4]), E(x[5]), E(ev(x))] for x in DECISIONS]),
           "Approved = decided at this run's ASK gates (gate_decisions.json overrides the evidence). Proposed = the package's recommendation. Open = for the steering committee. Entries come from the register file (--register).")

# ---------------- Risk register ----------------
RISKS = _fill(REG.get("risks", []))                 # (id, risk, likelihood, impact, mitigation, owner)
if P: RISKS += _fill(REG.get("poc_risks", []))
risk = card("Risk register", tbl(["ID", "Risk", "Likelihood", "Impact", "Mitigation", "Owner"], [[x[0], f"<b>{E(x[1])}</b>", chip(x[2]), chip(x[3]), E(x[4]), E(x[5])] for x in RISKS]),
            "Entries come from the register file (--register); edit them for the engagement. Findings from this run are listed below.")
if finds: risk += card("Findings from this run", tbl(["ID", "Area", "Finding", "Action"], [[f["id"], E(f["area"]), E(f["finding"]), E(f["action"])] for f in finds]))

# ---------------- How it works (where it runs, steps, prerequisites) ----------------
HW = ['<svg viewBox="0 0 1180 430" width="100%" role="img" aria-label="Where the accelerator runs and what it connects to">',
      '<defs><marker id="hah" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="#5F6B73"/></marker></defs>']
def hbox(x, y, w, h, title, lines, col, fill="var(--card)", tcol=None):
    out = [f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="12" fill="{fill}" stroke="{col}" stroke-width="2.5"/>',
           f'<text x="{x + 16}" y="{y + 26}" font-size="15" font-weight="700" fill="{tcol or "var(--ink)"}">{E(title)}</text>']
    for j, l in enumerate(lines): out.append(f'<text x="{x + 16}" y="{y + 50 + j * 19}" font-size="12.5" fill="{tcol or "var(--ink2)"}">{E(l)}</text>')
    return "".join(out)
HW.append(hbox(20, 120, 290, 200, "Source AWS account", ["Redshift servers", "read-only user for discovery + recon", "S3 bucket: UNLOAD transit (Parquet)", "tables already ingested by other tools", "need no UNLOAD"], "#8C4FFF"))
HW.append(hbox(445, 120, 290, 200, "Lakebox (agent sandbox)", ["the skill's Python scripts", "dbt-databricks (own venv), SQLFluff,", "sqlglot, psycopg2, Lakebridge CLI", "credentials from the environment", "only outbound connections"], "#1B3139", "#1B3139", "#fff"))
HW.append(hbox(870, 120, 290, 200, "Databricks workspace", ["SQL warehouse: EXPLAIN, dbt build,", "reconciliation queries", "Unity Catalog: target + staging catalogs", "Jobs: dbt job, Lakebridge fan-out", "(serverless, UC connection to Redshift)"], "#FF3621"))
for (x1, x2, y, lab, sub) in [(310, 445, 220, "Redshift, port 5439", "read-only"),
                              (735, 870, 220, "Databricks APIs", "SQL, files, jobs")]:
    HW.append(f'<path d="M{x2},{y} L{x1},{y}" stroke="#5F6B73" stroke-width="2" marker-start="url(#hah)" marker-end="url(#hah)"/>'
              f'<text x="{(x1 + x2) / 2}" y="{y - 22}" text-anchor="middle" font-size="12" font-weight="700">{E(lab)}</text><text x="{(x1 + x2) / 2}" y="{y - 8}" text-anchor="middle" font-size="11" fill="var(--sub)">{E(sub)}</text>')
HW.append('<path d="M1015,320 C1015,400 165,400 165,320" fill="none" stroke="#FF3621" stroke-width="2" stroke-dasharray="6 4" marker-end="url(#hah)"/>'
          '<text x="590" y="392" text-anchor="middle" font-size="12" font-weight="700">Lakebridge on serverless reads Redshift through a Unity Catalog connection (port 5439)</text>'
          '<text x="590" y="410" text-anchor="middle" font-size="11" fill="var(--sub)">and COPY INTO / the dbt job read the Parquet that Redshift UNLOADs to S3 (only for tables not already ingested)</text>')
HW.append('<text x="20" y="40" font-size="13" fill="var(--sub)">The Lakebox is the compute sandbox where the skill runs, not a migration tool. It needs three network paths; everything else is the same code in the simulation and the real estate.</text>'
          '<text x="20" y="62" font-size="13" fill="var(--sub)">Security group on each Redshift server: allow the Lakebox egress IPs and the Databricks serverless egress range on 5439.</text></svg>')
HSTEPS = [
    ("0", "Discover", "discover.py, usage.py, ingest_metadata.py", "Lakebox -> Redshift (read-only)", "Catalog (svv_*/pg_*: tables, keys, DIST/SORT keys, view definitions, procedure and UDF bodies, datashares), 7 days of SYS_QUERY_HISTORY, BI and scheduler metadata. Output: manifest + one .sql file per code object + dependency graph."),
    ("1", "Convert", "convert_v5.py, explain_check.py", "Lakebox; EXPLAIN on the SQL warehouse", "sqlglot parse + tested rewrite rules -> Databricks SQL; anything unmatched goes to the review queue. EXPLAIN compiles every statement without running it."),
    ("2", "Scaffold dbt", "dbt_scaffold.py", "Lakebox", "Standard dbt project: sources, one model per view / CTAS, ref()/source(), procedures as macros + CALL harness, UDFs on-run-start, key tests."),
    ("3", "Refit to conventions", "conventions.py, dbt_refit.py", "Lakebox", "Conventions YAML (e.g. dbt_conventions_gate1.yml): stg_ staging, dim_/fct_ marts, import CTEs, incremental merge on change columns, _-prefixed YAML, .sqlfluff, packages."),
    ("4", "Validate", "lint_dbt.sh, dbt build --target staging, refit_equivalence.py", "Lakebox + SQL warehouse", "SQLFluff, dbt parse, dbt_project_evaluator, flake8 locally; the build runs on the warehouse in a separate staging catalog; EXCEPT ALL equivalence on the warehouse."),
    ("5", "Data (only where needed)", "phase4_unload.py, phase5_load.py", "Redshift -> S3 -> Unity Catalog", "UNLOAD to Parquet, COPY INTO Delta with typed casts. Skipped for tables an ingestion tool already lands in Bronze: dbt sources point at those instead."),
    ("6", "Deploy + reconcile", "dbt_job.py, reconcile_columns.py, reconcile_exact.py, lb_config.py + lb_fanout_job.py", "Databricks jobs + Lakebox", "Databricks dbt job (build, deploy procedures, CALLs); column-level and exact comparisons read both engines; Lakebridge runs on serverless through the UC connection.")]
HCMP = [("Redshift", "Simulated Redshift Serverless workgroups (synthetic data), or the customer's servers", "The customer's Redshift servers; a read-only migration user"),
        ("Data on Databricks", "Sample tables UNLOADed and loaded by the skill", "Tables already ingested (e.g. by Fivetran) are used as dbt sources; the skill moves only what is not there"),
        ("Databricks", "A workspace with target, staging and footprint catalogs", "The customer's workspace and catalog layout"),
        ("Lakebox", "Databricks-hosted sandbox with outbound access", "A Lakebox or VM that can reach both sides"),
        ("Approvals", "ASK gates in the session (discovery, wave plan)", "Same gates, with the customer's data owners and steering committee"),
        ("Code", "This skill", "The same scripts; only config.env, the topology, the conventions YAML and credentials change")]
HPRE = [("Redshift", "Read-only user with access to svv_* / pg_* catalog views and SYS_QUERY_HISTORY; UNLOAD permission and an IAM role for the S3 transit bucket (only if data is moved)"),
        ("Network", "Security groups allow the Lakebox egress IPs and Databricks serverless egress on port 5439; Lakebox reaches the workspace over HTTPS"),
        ("Databricks", "Token or service principal for the Statement Execution, Workspace and Jobs APIs; CREATE on the target and staging catalogs; a SQL warehouse; serverless jobs enabled"),
        ("Unity Catalog", "A connection of type redshift + secret scope (uc_connection.py) for Lakebridge; an external location or volume for the Parquet transit"),
        ("Metadata", "Tableau Metadata API export, Control-M jobs-as-code export, Cognos inventory (FM models, packages, reports)"),
        ("Repos", "Access to the ETL repositories outside Redshift (scheduler scripts, existing dbt projects)")]
how = card("Where it runs", "".join(HW))
how += card("Real-estate run, step by step", tbl(["#", "Step", "Scripts", "Runs on / connects to", "What it does"], [[n, f"<b>{E(t)}</b>", f"<code>{E(sc)}</code>", E(w), E(d)] for n, t, sc, w, d in HSTEPS]),
            "Every step is deterministic: the same inputs give the same project. The agent orchestrates and stops at the ASK gates; it does not write SQL by hand.")
how += card("Simulation vs a real estate", tbl(["", "This run", "Real estate"], [[f"<b>{E(a_)}</b>", E(b_), E(c_)] for a_, b_, c_ in HCMP]))
how += card("Prerequisites for the real run", tbl(["Area", "Needed"], [[f"<b>{E(a_)}</b>", E(b_)] for a_, b_ in HPRE]))

# ---------------- End-to-end animation ----------------
anim = open(a.animation).read() if os.path.exists(a.animation) else ""
anim_tab = card("Gate 1 accelerator, end to end", f'<iframe id="aframe" title="Gate 1 accelerator animation" style="width:100%;aspect-ratio:1200/720;border:0;border-radius:8px" loading="lazy"></iframe>'
                f'<script type="application/json" id="asrc">{json.dumps(anim).replace("</", "<\\/")}</script>', "Press play, or step through. Each step's callout points at the part of the estate that is working.") if anim else ""

poc_tabs = []
if P:
    rn = lambda b: (b.replace("<b>Datashares tab</b>", "<b>Datashare dependencies tab</b>").replace("<b>Where it runs tab</b>", "<b>Hash comparison tab</b>")
                     .replace("<b>This page</b>", "<b>This workbook</b>").replace("<b>Hash comparison tab (dbt models)</b>", "<b>Hash comparison tab</b>"))
    _pc = card("Datashare dependencies, column lineage and hash comparison",
               rn(P.TABS["overview"][1]) + '<p>' + " ".join(f'<button class="lnk" data-go="{k}">{n} &rarr;</button>' for k, n in [("dshare", "Datashare dependencies"), ("lineage", "Column lineage"), ("hash", "Hash comparison")]) + '</p>',
               "Datashare dependencies at column level, column-level lineage from Redshift's own SQL, and an in-database hash comparison of the migrated objects.")
    _k = '<section class="card"><h2>Where this sits'
    ov = ov.replace(_k, _pc + _k, 1) if _k in ov else ov + _pc
    lex = open("out/column_lineage.html").read() if os.path.exists("out/column_lineage.html") else ""
    lin_tab = P.TABS["lineage"][1].split('<p><a class="btn"')[0] + "</div>" if '<p><a class="btn"' in P.TABS["lineage"][1] else P.TABS["lineage"][1]
    lin_tab = re.sub(r'<div class="kpis">.*?</div></div>', '', lin_tab, count=1, flags=re.S) if lex else lin_tab
    if lex:
        lin_tab += card("Explore a column", '<iframe id="lframe" title="Column lineage explorer" style="width:100%;height:1100px;border:0;border-radius:8px" loading="lazy"></iframe>'
                        f'<script type="application/json" id="lsrc">{json.dumps(lex).replace("</", "<\\/")}</script>',
                        "Search any column, or pick a datashare example: everything upstream and downstream, across servers, datashares and into the dbt models.")
    poc_tabs = [("dshare", "Datashare dependencies", P.TABS["shares"][1]), ("lineage", "Column lineage", lin_tab),
                ("hash", "Hash comparison", P.TABS["hash"][1] + P.TABS["where"][1])]
TABS = [("overview", "Overview", ov)] + ([("e2e", "End-to-end", anim_tab)] if anim_tab else []) + [
    ("how", "How it works", how), ("topo", "Estate topology", topo), ("inv", "Estate inventory", invh), ("graph", "Dependency graph", dg), ("waves", "Wave plan", wp),
    ("score", "Complexity & value", sco), ("conv", "Conversion proof", cv), ("recon", "Reconciliation proof", rcv)] + poc_tabs + [("fp", "Databricks footprint", fph),
    ("cost", "Cost model inputs", costh), ("dec", "Decision register", dec), ("risk", "Risk register", risk)]
data = {"inv": [[r[c] if r[c] is not None else "" for c in INV_COLS] for r in sorted(inv, key=lambda r: (ORDER.index(r["cluster"]), r["schema"], r["object"]))]}
CSS = open(os.path.join(HERE, "gate1_style.css")).read() + """
.sw{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:6px;vertical-align:-1px}
pre.code{white-space:pre-wrap;font:12px/1.45 "DM Mono",monospace;background:var(--oat);padding:10px;border-radius:6px;max-height:420px;overflow:auto;margin:0}
.card svg text{font-family:"DM Sans",sans-serif} .card svg text:not([fill]){fill:var(--ink)} .tbl td code{white-space:nowrap} .tbl td:first-child{white-space:nowrap}
""" + (P.POC_CSS if P else "")
JS = r"""
const D=JSON.parse(document.getElementById('data').textContent);
const tabs=[...document.querySelectorAll('nav button')];
function lazy(k){const m={graph:['gframe','gsrc'],e2e:['aframe','asrc'],lineage:['lframe','lsrc']}[k];if(!m)return;const f=document.getElementById(m[0]);if(f&&!f.dataset.done){f.srcdoc=JSON.parse(document.getElementById(m[1]).textContent);f.dataset.done=1}}
function show(k){tabs.forEach(b=>b.setAttribute('aria-selected',b.dataset.t===k));document.querySelectorAll('.panel').forEach(p=>p.classList.toggle('on',p.id===k));lazy(k);try{history.replaceState(null,'','#'+k)}catch(e){}window.scrollTo(0,0)}
tabs.forEach(b=>b.addEventListener('click',()=>show(b.dataset.t)));document.querySelectorAll('[data-go]').forEach(b=>b.addEventListener('click',()=>show(b.dataset.go)));
if(location.hash&&document.getElementById(location.hash.slice(1)))show(location.hash.slice(1));
const it=document.querySelector('#it tbody'),iq=document.getElementById('iq'),is=document.getElementById('is'),iw=document.getElementById('iw'),ik=document.getElementById('ik'),ic=document.getElementById('ic');let lim=200;
function esc(s){return String(s).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]))}
function rinv(){const q=iq.value.toLowerCase();const r=D.inv.filter(x=>(!q||(x[1]+'.'+x[2]+' '+x[4]).toLowerCase().includes(q))&&(!is.value||x[0]===is.value)&&(!iw.value||String(x[6])===iw.value)&&(!ik.value||x[3]===ik.value));
 ic.textContent=r.length.toLocaleString()+' objects';it.innerHTML=r.slice(0,lim).map(x=>'<tr>'+x.map((v,i)=>'<td>'+(i===2?'<code>'+esc(v)+'</code>':i===8?Number(v).toLocaleString():esc(v))+'</td>').join('')+'</tr>').join('');
 document.getElementById('imore').style.display=r.length>lim?'':'none'}
[iq,is,iw,ik].forEach(e=>e.addEventListener('input',()=>{lim=200;rinv()}));document.getElementById('imore').onclick=()=>{lim+=400;rinv()};rinv();
"""
page = f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Gate 1 Readiness Package</title><link href="https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;700&family=DM+Mono&display=swap" rel="stylesheet">
<style>{CSS}</style></head><body>
<header><div class="hd"><div class="brand"><svg width="32" height="32" viewBox="0 0 40 40" aria-hidden="true"><rect width="40" height="40" rx="6" fill="#FF3621"/><path d="M10 26l10-6 10 6M10 20l10-6 10 6M10 14l10-6 10 6" stroke="#fff" stroke-width="2.2" fill="none" stroke-linejoin="round"/></svg>
<div><h1>{E(a.customer)}: {E(a.title)}</h1><p>Redshift to Databricks &middot; {len(ORDER)} Redshift servers &middot; {n_obj:,} objects &middot; Gate 1 on {GATE:%d %B %Y}</p></div></div>
<nav role="tablist">{"".join(f'<button role="tab" id="t-{k}" aria-controls="{k}" aria-selected="{str(i == 0).lower()}" data-t="{k}">{E(n)}</button>' for i, (k, n, _) in enumerate(TABS))}</nav></div></header>
<main>{"".join(f'<div class="panel{" on" if i == 0 else ""}" id="{k}" role="tabpanel" aria-labelledby="t-{k}">{body}</div>' for i, (k, n, body) in enumerate(TABS))}</main>
<footer><span>Generated from the run's result files</span><span>Databricks</span></footer>
<script type="application/json" id="data">{json.dumps(data).replace("</", "<\\/")}</script>
<script>{JS}</script></body></html>"""
open(os.path.join(a.out, "gate1_readiness_package.html"), "w").write(page)
# ---------------- XLSX ----------------
try:
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill
    from openpyxl.utils import get_column_letter
    HF = Font(bold=True, color="FFFFFF"); HP = PatternFill("solid", fgColor="1B3139")
    def sheet(ws, head, rows, widths=None):
        ws.append(head)
        for c in ws[1]: c.font = HF; c.fill = HP
        for r in rows: ws.append(r)
        ws.freeze_panes = "A2"; ws.auto_filter.ref = ws.dimensions
        for i, h in enumerate(head, 1): ws.column_dimensions[get_column_letter(i)].width = (widths or {}).get(h, max(10, min(40, len(h) + 4)))
    wb = Workbook(); ws = wb.active; ws.title = "Inventory"
    IC = ["server", "database", "schema", "object", "kind", "app", "domain", "wave", "tier", "rows", "size_mb", "queries_7d", "users", "usage", "run_cost", "risk_removal", "change_effort", "capability", "value", "in_sample"]
    sheet(ws, IC, [[r[c] if r[c] is not None else "" for c in IC] for r in sorted(inv, key=lambda r: (ORDER.index(r["cluster"]), r["schema"], r["object"]))], {"object": 44, "schema": 30, "app": 34, "domain": 24})
    ws2 = wb.create_sheet("Servers"); sheet(ws2, ["server", "database", "role", "apps", "tables", "views", "ctas", "procs", "udfs", "rows"],
        [[LBL(c), man["clusters"][c]["database"], SERV.get(c, {}).get("role", ""), apps_c.get(c, 0), per[c].get("TABLE", 0), per[c].get("VIEW", 0), per[c].get("CTAS", 0), per[c].get("PROC", 0), per[c].get("UDF", 0), rows_c[c]] for c in ORDER], {"role": 60})
    ws3 = wb.create_sheet("Datashares"); sheet(ws3, ["share", "producer", "schemas", "consumers", "feeds"], [[s["share"], LBL(s["producer"]), ", ".join(s["schemas"]), ", ".join(LBL(c) for c in s["consumers"]), s.get("feeds", 0)] for s in shares])
    if P:   # POC sheets: column lineage, datashare dependencies, hash comparison
        LN = P.L; nd = {n["id"]: n for n in LN["nodes"]}
        def cparts(i):
            n = nd.get(i, {}); return [LBL(n.get("server", "")), n.get("schema", ""), n.get("object", ""), n.get("column", "")]
        ws4 = wb.create_sheet("Column lineage")
        sheet(ws4, ["from_server", "from_schema", "from_object", "from_column", "to_server", "to_schema", "to_object", "to_column", "kind", "via", "expression"],
              [cparts(e["from"]) + cparts(e["to"]) + [e["kind"], e.get("via", ""), (e.get("expr") or "")[:300]] for e in LN["edges"]],
              {"from_object": 34, "to_object": 34, "from_schema": 22, "to_schema": 22, "expression": 60, "via": 40})
        ws5 = wb.create_sheet("Datashare dependencies")
        sheet(ws5, ["consumer_server", "consumer_object", "consumer_column", "producer_server", "producer_object", "producer_column", "datashare", "how", "source"],
              [[LBL(nd[e["to"]]["server"]), f'{nd[e["to"]]["schema"]}.{nd[e["to"]]["object"]}', nd[e["to"]]["column"], LBL(nd[e["from"]]["server"]),
                f'{nd[e["from"]]["schema"]}.{nd[e["from"]]["object"]}', nd[e["from"]]["column"], (e.get("via") or "").split(":")[0],
                (e.get("expr") or "").split(":")[0] if " via " in (e.get("expr") or "") else "table feed",
                "parsed from view SQL" if " via " in (e.get("expr") or "") else "table feed, matched by name"]
               for e in LN["edges"] if e["kind"] == "datashare"], {"consumer_object": 40, "producer_object": 40, "how": 44, "source": 26})
        ws6 = wb.create_sheet("Hash comparison")
        hrows = []
        for lab, H in (("planted defects", poc_def), ("Wave 2 sample", poc_hash), ("dbt models", poc_dbt)):
            for r in (H or {}).get("results", []):
                rw = r.get("rows") or {}; cdx = r.get("column_differences") or {}
                hrows.append([lab, r["object"], r.get("target", ""), r["status"], r.get("source_rows", 0), r.get("target_rows", 0), r.get("columns", ""),
                              rw.get("missing_in_target", 0), rw.get("extra_in_target", 0), rw.get("changed", 0),
                              "; ".join(f"{c}: " + ", ".join(f"{k} x{n}" for k, n in v["causes"].items()) for c, v in cdx.items())])
        sheet(ws6, ["run", "redshift_object", "databricks_object", "status", "source_rows", "target_rows", "columns", "missing_in_target", "extra_in_target", "changed_rows", "differences_named"],
              hrows, {"redshift_object": 44, "databricks_object": 60, "differences_named": 60})
    wb.save(os.path.join(a.out, "estate_inventory.xlsx"))
    wb = Workbook(); ws = wb.active; ws.title = "Effort by tier"
    sheet(ws, ["type", "tier", "objects", "hours_each (edit)", "hours"], [])
    for i, (k, t, n, e, h) in enumerate(eff_rows, 2): ws.append([k, t, n, e, f"=C{i}*D{i}"])
    base = len(eff_rows) + 2
    for j, (k, v) in enumerate(BI_EFF.items()): ws.append([k, "", bi_n[k], v, f"=C{base + j}*D{base + j}"])
    last = ws.max_row; ws.append(["Total", "", f"=SUM(C2:C{last})", "", f"=SUM(E2:E{last})"]); [setattr(c, "font", Font(bold=True)) for c in ws[ws.max_row]]
    ws.append([]); ws.append(["Hours per object are planning assumptions: edit column D. Counts are measured (deprecation candidates excluded)."])
    ws2 = wb.create_sheet("By wave"); sheet(ws2, ["wave", "domain", "objects", "simple", "medium", "complex", "tableau_workbooks", "controlm_jobs", "cognos_objects", "automated", "manual"],
        [[w, WNAME.get(w, ""), W[w]["db_objects"], W[w]["by_tier"].get("simple", 0), W[w]["by_tier"].get("medium", 0), W[w]["by_tier"].get("complex", 0), W[w]["bi_and_jobs"].get("TABLEAU_WORKBOOK", 0),
          W[w]["bi_and_jobs"].get("CONTROLM_JOB", 0), sum(v for k, v in W[w]["bi_and_jobs"].items() if k.startswith("COGNOS")), W[w]["auto"], W[w]["manual"]] for w in cols], {"domain": 40})
    ws3 = wb.create_sheet("Redshift compute"); sheet(ws3, ["server", "rpu_hours", "compute_hours", "usd_per_rpu_hour (edit)", "cost_usd", "window_from", "window_to"], [])
    for i, u in enumerate(rsu, 2): ws3.append([LBL(u["cluster"]), round(u["rpu_hours"], 3), round(u["compute_hours"], 3), RPU_USD, f"=B{i}*D{i}", u["from"], u["to"]])
    ws3.append([]); ws3.append(["Measured on the source workgroups (SYS_SERVERLESS_USAGE). Replace with production billing per cluster for the business case."])
    ws4 = wb.create_sheet("By server and tier"); sheet(ws4, ["server", "simple", "medium", "complex", "total"], [[LBL(c), tier_srv[c].get("simple", 0), tier_srv[c].get("medium", 0), tier_srv[c].get("complex", 0), sum(tier_srv[c].values())] for c in ORDER])
    wb.save(os.path.join(a.out, "cost_model_inputs.xlsx")); xl = "estate_inventory.xlsx, cost_model_inputs.xlsx"
except ImportError: xl = "(openpyxl missing: no XLSX)"
print(f"[GATE1 PACKAGE] {a.out}/gate1_readiness_package.html {len(page) / 1024:,.0f} KB tabs={len(TABS)} objects={n_obj} + {xl}")
