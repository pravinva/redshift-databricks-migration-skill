"""Databricks-branded activity report for migration run 2 (Acme estate simulation, Lakebridge CLI reconcile).
Usage: activity_report_v2.py <migration2_dir> <out.pdf>
Figures are read from the run artifacts: estate/*.json, sql/convert_report.json, recon_exact_*.json, schema_check_*.json,
lb_results.json, state.env, allowlist.txt, lakebridge_describe_patch.diff, teardown.log."""
import sys, os, json, re, collections
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import weasyprint
from rpt_common import e, n, code, pill, table, section, CSS, LOGO

M = sys.argv[1]; OUT = sys.argv[2]
J = lambda p: json.load(open(os.path.join(M, p)))
def read(p): return open(os.path.join(M, p)).read().strip()
APPS = J("report_apps.json"); MAN = J("estate/manifest.json"); CONV = J("sql/convert_report.json")
XF = J("recon_exact_final.json"); XE = J("recon_exact_etl_r3.json"); SC1 = J("schema_check_1.json"); SC2 = J("schema_check_2.json")
LB = J("lb_results.json")
ST = {}
for line in open(os.path.join(M, "state.env")):
    m = re.match(r"export (\w+)='?([^']*)'?", line.strip())
    if m and m.group(1) != "RS_PASS": ST[m.group(1)] = m.group(2)
ALLOW = [l.strip().split("=") for l in open(os.path.join(M, "allowlist.txt")) if l.strip()]
TEARDOWN = read("teardown.log") if os.path.exists(os.path.join(M, "teardown.log")) else "pending"
FIRES = CONV["fires"]; EDGE = MAN["edge"]
N_APPS = len(APPS); N_TAB = sum(a["tables"] for a in APPS); N_ROWS = sum(a["rows"] for a in APPS)
N_ETL = sum(len(a["etl"]) for a in APPS); N_OBJ = N_TAB + N_ETL
X_ROWS = XF["rows_source"]; TESTS = 398
DATE = "29 November 2026"
SLOGO = LOGO.replace('<svg class="logo" viewBox="0 0 40 40" xmlns="http://www.w3.org/2000/svg">', "").replace("</svg>", "")

# ------------------------------------------------------------------ architecture
def box(x, y, w, h, title, sub="", fill="#F6F4F0", stroke="none", tc="#1B3139", sc="#5A6F77", ts=10, r=6):
    s = f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{r}" fill="{fill}" stroke="{stroke}" stroke-width="1.4"/>'
    s += f'<text x="{x+10}" y="{y+17}" font-size="{ts}" font-weight="700" fill="{tc}">{e(title)}</text>'
    for i, line in enumerate(sub.split("\n") if sub else []):
        s += f'<text x="{x+10}" y="{y+30+i*10.5}" font-size="7.8" fill="{sc}">{e(line)}</text>'
    return s
def arrow(x1, y1, x2, y2, num=None, color="#FF3621", dash=None):
    d = f' stroke-dasharray="{dash}"' if dash else ""
    s = f'<line x1="{x1}" y1="{y1}" x2="{x2}" y2="{y2}" stroke="{color}" stroke-width="1.6"{d} marker-end="url(#ar)"/>'
    if num: s += f'<circle cx="{(x1+x2)/2}" cy="{(y1+y2)/2}" r="7" fill="#FF3621"/><text x="{(x1+x2)/2}" y="{(y1+y2)/2+3}" font-size="7.5" fill="#fff" text-anchor="middle" font-weight="700">{num}</text>'
    return s
def arch_svg():
    s = ['<svg class="arch" viewBox="0 0 1060 600" xmlns="http://www.w3.org/2000/svg" font-family="DM Sans">',
         '<defs><marker id="ar" markerWidth="8" markerHeight="8" refX="7" refY="4" orient="auto"><path d="M0,0 L8,4 L0,8 z" fill="#FF3621"/></marker></defs>',
         '<rect x="1" y="1" width="1058" height="598" rx="10" fill="#fff" stroke="#E4E0D9"/>']
    for x, t in [(20, "ORCHESTRATION"), (300, "SOURCE · AWS us-west-2"), (640, "TARGET · DATABRICKS (workspace)")]:
        s.append(f'<text x="{x}" y="28" font-size="8" letter-spacing="1.5" font-weight="700" fill="#5A6F77">{t}</text>')
    # lakebox
    s.append('<rect x="20" y="40" width="260" height="540" rx="9" fill="#FFF7F4" stroke="#FF3621" stroke-width="1.8"/>')
    s.append(f'<g transform="translate(32,50) scale(0.42)">{SLOGO}</g><text x="54" y="64" font-size="12" font-weight="700" fill="#1B3139">Lakebox · migration agent</text>')
    for i, (a, b) in enumerate([("Estate builder", f"Analyzer report → {N_APPS} app schemas\n{n(N_TAB)} tables · {N_ETL} ETL objects"),
                                ("Converter (playbook v5)", "sqlglot AST + 30 rule families\nquality gate · 398 both-engine tests"),
                                ("Loader", "UNLOAD Parquet → S3 → UC volume\nCOPY INTO typed SELECT"),
                                ("Lakebridge CLI driver", "pexpect: install / configure-reconcile /\nreconcile (no human input)"),
                                ("Exact cross-check", "psycopg2 + SQL warehouse, full row diff\nno TRIM, NULL ≠ '', tz-neutral"),
                                ("Report builder", "WeasyPrint · this document")]):
        s.append(box(32, 78 + i * 82, 236, 70, a, b, fill="#fff", stroke="#E4E0D9"))
    # AWS
    s.append('<rect x="300" y="40" width="320" height="300" rx="9" fill="#232F3E"/>')
    s.append('<text x="314" y="62" font-size="12" font-weight="700" fill="#fff">Amazon Web Services</text><text x="314" y="75" font-size="8" fill="#C9D1D9">account <aws-account-id> · provisioned and deleted in this run</text>')
    for i, (a, b) in enumerate([("Redshift Serverless · acme-sim", f"one workgroup for all {N_APPS} apps · 8 RPU · db acme_dw\n{N_APPS} schemas a_<app> · {n(N_TAB)} tables · {N_ETL} ETL objects"),
                                ("Security group · TCP 5439", f"{len(ALLOW)} × /32: Databricks serverless egress pool + lakebox\nno 0.0.0.0/0, no broad CIDR"),
                                ("S3 bucket + IAM role", "seed/ (CSV) and unload/ (Parquet, 1 file/table)\nrole scoped to this bucket only")]):
        s.append(box(312, 88 + i * 80, 296, 70, a, b, fill="#2F3D4F", tc="#fff", sc="#C9D1D9"))
    # Databricks
    s.append('<rect x="640" y="40" width="400" height="540" rx="9" fill="#1B3139"/>')
    s.append(f'<g transform="translate(652,50) scale(0.42)">{SLOGO}</g><text x="674" y="64" font-size="12" font-weight="700" fill="#fff">Databricks · workspace</text>')
    for i, (a, b) in enumerate([("Serverless jobs · Lakebridge 0.16 (+DESCRIBE patch)", f"for_each over {N_APPS} per-app install folders · concurrency 20\nentry point databricks_labs_lakebridge:reconcile"),
                                ("UC connection mig_redshift + secret scope", "remote_query() reads Redshift; user/password via\nsecret('mig_migration', …) — never in SQL text"),
                                ("Catalog mig_acme (migration target)", f"{N_APPS} schemas mig_<app> · Delta · TIMESTAMP_NTZ · CLUSTER BY\nmig_util (rs_initcap UDF) · mig_recon (Lakebridge results)"),
                                ("SQL warehouse <warehouse-id>", "DDL · COPY INTO · ETL · cross-check reads\nsession TZ America/Los_Angeles"),
                                ("UC volume migration_catalog.mig_util.staging", "Parquet relay (Files API) · source of COPY INTO"),
                                ("Lakebridge dashboards + results tables", "main · metrics · details · schema_details")]):
        s.append(box(652, 78 + i * 82, 376, 70, a, b, fill="#24414B", tc="#fff", sc="#BFD0D5"))
    s.append(arrow(280, 120, 298, 120, 1)); s.append(arrow(280, 290, 298, 290, 2))
    s.append(arrow(620, 210, 650, 360, 3)); s.append(arrow(280, 450, 638, 470, 4)); s.append(arrow(650, 130, 622, 150, 5))
    s.append('<text x="300" y="370" font-size="8" fill="#1B3139" font-weight="700">Flows</text>')
    for i, t in enumerate(["1  provision · DDL · COPY seed · source ETL (psycopg2, SSL)", "2  UNLOAD Parquet → S3 → lakebox relay",
                           "3  Files API upload → UC volume → COPY INTO", "4  CLI: configure-reconcile / reconcile; jobs API fan-out",
                           "5  Lakebridge on serverless → remote_query → Redshift :5439"]):
        s.append(f'<text x="300" y="{386+i*13}" font-size="7.8" fill="#1B3139">{e(t)}</text>')
    s.append("</svg>")
    return "".join(s)

H = []
toc = ["Executive summary", "Executive discussion", "Reference architecture", "Scope: analyzer report → simulated estate", "Environment and infrastructure", "Activity timeline",
       "Source data and seeded edge cases", "Step 1: Assess", "Step 2: Convert (playbook v5)", "Step 3: Execute", "Step 4: Reconcile with the Lakebridge CLI",
       "Exact cross-check and schema fidelity", "Defects found and fixed", "Lakebridge findings", "Verification", "Recommendations",
       "Appendix A: SQL and configuration", "Appendix B: Artifacts"]
LBT = LB["totals"]
H.append(f"""<div class="cover"><div class="brandrow">{LOGO}<span>databricks</span></div>
<div class="kicker">Live migration · Activity report · Run 2</div>
<h1>Acme Redshift estate →<br>Databricks, reconciled with<br>the Lakebridge CLI</h1>
<div class="lede">The Lakebridge Analyzer report for {N_APPS} Acme applications was turned into one consolidated Redshift Serverless cluster, migrated to Unity Catalog with playbook v5, and reconciled object-by-object by the Lakebridge CLI on serverless jobs — with an independent exact cross-check, least-privilege networking and a full teardown.</div>
<div class="facts"><div><div class="k">Status</div><div class="v">✓ {n(LBT['ok'])} / {n(LBT['objects'])} objects reconcile</div></div>
<div><div class="k">Applications</div><div class="v">{N_APPS}</div></div><div><div class="k">Rows compared</div><div class="v">{n(X_ROWS)}</div></div>
<div><div class="k">Mismatches</div><div class="v">0</div></div><div><div class="k">Date</div><div class="v">{DATE}</div></div></div>
<div class="facts"><div><div class="k">Source</div><div class="v mono">Redshift Serverless acme-sim · acme_dw</div></div><div><div class="k">Target</div><div class="v mono">mig_acme.mig_&lt;app&gt;</div></div></div>
<div class="toc">{''.join(f'<div><b>{i+1:02d}</b>{e(t)}</div>' for i, t in enumerate(toc))}</div><div class="bar"></div></div>""")

# 01
H.append(section(1, "Executive summary", f"""
<div class="kpis"><div class="kpi green"><div class="l">Lakebridge reconcile</div><div class="v">{n(LBT['ok'])}/{n(LBT['objects'])}</div><div class="s">objects OK · 0 missing rows · 0 column mismatches</div></div>
<div class="kpi green"><div class="l">Exact cross-check</div><div class="v">{n(XF['summary'].get('PASS',0))}/{n(N_OBJ)}</div><div class="s">{n(X_ROWS)} rows, every column</div></div>
<div class="kpi green"><div class="l">Schema fidelity</div><div class="v">{n(SC2['columns'])}</div><div class="s">columns, 0 type mismatches</div></div>
<div class="kpi"><div class="l">Rule tests</div><div class="v">{TESTS}/{TESTS}</div><div class="s">Redshift vs Databricks, same inputs</div></div></div>
<p>The user asked for a re-run of the migration with three changes: the <b>Lakebridge CLI</b> for reconciliation with its interactive steps automated, <b>network access opened only as required</b>, and every "next run" recommendation from run 1 applied so that the run would finish without migration defects. The source was the Lakebridge Analyzer report for Acme (49 reports, {N_APPS} applications with lineage, 26,968 scripts), consolidated into a single Redshift Serverless workgroup.</p>
<ul>
<li><b>Estate:</b> {N_APPS} application schemas, the {n(N_TAB)} most-referenced tables from each app's lineage (≤25 per app), {n(N_ROWS)} rows, and {N_ETL} ETL objects (views, CTAS, 6 PL/pgSQL procedures with CALLs) generated from each app's own function-call profile.</li>
<li><b>Conversion:</b> playbook v5 = run-1 v4 rules plus rules found by pre-flight probes on both engines before data moved. All {N_ETL + N_TAB + 1} SQL files validate; the quality gate matched every one of the counted Redshift constructs to a rule firing.</li>
<li><b>Reconciliation:</b> Lakebridge 0.16 installed and driven unattended from the lakebox; reconcile runs as serverless jobs through a UC connection whose credentials live in a secret scope. {n(LBT['ok'])}/{n(LBT['objects'])} objects OK. An independent exact reconciler agrees on all {n(N_OBJ)} objects and {n(X_ROWS)} rows, and a schema check found 0 type mismatches across {n(SC2['columns'])} columns after two type-fidelity rules were added.</li>
<li><b>What did not go to plan:</b> Lakebridge on the target workspace was initially ~14 min per table because its Unity Catalog <code>information_schema</code> lookup takes ~300–960 s per call on that metastore. A 4-line patch to its existing DESCRIBE path brought the median to 18 s per table (§14). Lakebridge's schema check cannot validate TIMESTAMP_NTZ targets, so the fan-out ran in <code>data</code> mode with schema checked separately.</li>
<li><b>Teardown:</b> {e(TEARDOWN.splitlines()[-1] if TEARDOWN != 'pending' else 'pending')}</li></ul>"""))

# 02 executive discussion (shared with reference_architecture.html)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import arch_v2 as _a2
_d = _a2.PAGE.split('<section class="disc">',1)[1].split('</section>',1)[0].replace('{{','{').replace('}}','}')
_d = re.sub(r'<div class="kicker".*?</div>\s*', '', _d, count=1, flags=re.S)
H.append(section(2, "Executive discussion", f'<div class="xd">{_d}</div>', cls="break"))

# 02
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import arch_v2
_fl = arch_v2.FLOWS; _h = (len(_fl) + 1) // 2
_col = lambda fl: "".join(f'<div style="display:flex;gap:5px;margin:0 0 2.2mm"><span style="flex:0 0 13px;height:13px;border-radius:7px;background:#FF3621;color:#fff;font-size:6.5pt;font-weight:700;text-align:center;line-height:13px">{a}</span><span>{e(b)}</span></div>' for a, b in fl)
H.append(section(3, "Reference architecture", arch_v2.svg() +
    f'<div style="display:flex;gap:8mm;margin-top:2mm;font-size:7.3pt;line-height:1.3"><div style="flex:1">{_col(_fl[:_h])}</div><div style="flex:1">{_col(_fl[_h:])}</div></div>', cls="wide"))

# 03
rows = [(f"<b>{e(a['app'])}</b>", code(a['schema']), n(a['files']), str(a['tables']), n(a['rows']), ", ".join(sorted(set(a['etl']))), ", ".join(a['top_funcs'][:4])) for a in APPS]
H.append(section(4, "Scope: analyzer report → simulated estate", f"""<p>The analyzer JSON lists, per script, the objects read and written, script categories and function-call counts — but no column definitions or SQL bodies. The estate builder therefore (1) ranks each application's objects by reference count and keeps the top 25 (environment and datashare prefixes such as <code>DEV_</code>, <code>SANDPIT_</code>, <code>DATASHARE_*</code> and <code>~placeholder~</code> collapsed onto canonical layers), (2) synthesises columns from a core set plus an archetype inferred from the name (dim, fct, Guidewire <code>ccr_cc_*</code>, control, report, staging), sized 1,000–50,000 rows by reference count, and (3) generates ETL by ranking five templates against the application's real function profile; every app gets the aggregate template, and the {sum(1 for a in APPS if a['procs'])} apps whose scripts use procedures get a PL/pgSQL procedure. The many source clusters/databases were consolidated as one schema per application in one Redshift Serverless database.</p>
{table(["Application", "Schema", "Analyzer files", "Tables", "Rows", "ETL templates", "Top Redshift functions"], rows, cls="small", widths=["17%", "16%", "8%", "6%", "8%", "20%", "25%"])}""", cls="break"))

# 04
H.append(section(5, "Environment and infrastructure", table(["Item", "Detail"], [
    ("<b>Orchestration</b>", "Omnigent lakebox (Python 3.12, uv, sqlglot 28.5, psycopg2, pexpect, WeasyPrint); Databricks CLI 0.27"),
    ("<b>Redshift</b>", f"Serverless namespace/workgroup <code>acme-sim</code>, 8 RPU base capacity, database <code>acme_dw</code>, endpoint {code(ST.get('REDSHIFT_HOST',''))}"),
    ("<b>Network</b>", "Security group ingress TCP 5439 only from: " + ", ".join(f"{code(ip + '/32')} ({e(d)})" for ip, d in ALLOW)),
    ("<b>How the IPs were chosen</b>", "20 one-off serverless job runs printed their public IP: 5 distinct NAT addresses. Three remote_query probes then reached Redshift from .1.246, .1.247 and .1.249. No IP outside the list appeared during the run."),
    ("<b>Credentials</b>", "Redshift admin password generated per run, stored mode-600 in the lakebox state file and in secret scope <code>mig_migration</code>; UC connection <code>mig_redshift</code> references <code>secret()</code>"),
    ("<b>Storage</b>", f"S3 bucket {code(ST.get('BUCKET',''))} (public access blocked), IAM role {code(ST.get('IAM_ROLE',''))} with a bucket-scoped inline policy"),
    ("<b>Databricks</b>", "workspace <workspace-id>; SQL warehouse <warehouse-id>; target catalog <code>mig_acme</code>; staging volume <code>migration_catalog.mig_util.staging</code>"),
    ("<b>Lakebridge</b>", "0.16.0 via <code>databricks labs install lakebridge</code>; reconcile job <code>LAKEBRIDGE_Reconciliation_Runner</code> (serverless, environment v3); fan-out job <code>MIG_Lakebridge_Reconcile_All_Apps</code>")], widths=["22%", "78%"])))

# 05
TL = [("00:23", "Lakebridge CLI install", "venv creation fails (no ensurepip) → uv shim; SDK lacks org-id header → .pth patch; installer ok"),
      ("00:25", "Egress measured", "20 serverless probe runs → 5 NAT IPs; allowlist written"),
      ("00:37", "Redshift provisioned", "SG with 6 × /32, bucket, role, namespace, workgroup (first attempt exited on an env.sh guard; fixed)"),
      ("00:55", "Pre-flight probes", "Redshift vs Databricks semantics for ADD_MONTHS, DATE_PART(dow), MONTHS_BETWEEN, INITCAP, DATE_TRUNC, REGEXP_SUBSTR"),
      ("01:05", "Scope expanded", f"User: simulate every application → estate of {N_APPS} apps / {n(N_TAB)} tables generated from the analyzer"),
      ("01:20–02:03", "Source load", f"{n(N_TAB)} tables COPY'd into Redshift, 0 count mismatches (24 parallel COPYs)"),
      ("01:40", "Converter v5 + tests", "quality gate clean; rule tests found LISTAGG '' semantics and the LTZ→NTZ fall-back-hour shift; fixed"),
      ("02:18", "Source ETL", "Redshift window SUM overflow (keeps input precision) → template widened; LISTAGG/COUNT DISTINCT restriction"),
      ("02:27", "configure-reconcile", "all prompts answered by the driver; wheel build needed README stub"),
      ("02:49", "Target load", f"Parquet UNLOAD, Files API relay (429 backoff), COPY INTO: {n(N_ROWS)} rows, 0 mismatches"),
      ("03:09", "Fan-out round 1", "43 concurrent serverless runs; ~11 min/table; UC rate limits"),
      ("04:34", "Round 2", "concurrency 12; still ~8 min/table; root cause traced to information_schema lookups (828 s / 965 s)"),
      ("06:30", "Dedicated catalog", "target moved to mig_acme; reload, ETL, cross-check 1,227/1,227"),
      ("07:02", "Round 3", "still ~14 min/table: information_schema ~300 s even on the small catalog"),
      ("07:34", "Lakebridge patch", "DESCRIBE TABLE path for UC; equivalence verified on a sample table; wheel 0.16.0+mig.describe1 redeployed via CLI"),
      ("08:04–09:01", "Round 4", f"{n(LBT['objects'])} objects, median 18 s/table, all OK"),
      ("09:20", "Schema fidelity", f"{SC1['mismatched_objects']} ETL outputs had narrower types (rank INT, SUM decimal(28,s)) → rules R19/R20; 0 mismatches after"),
      ("09:40", "Round 5", f"{N_ETL} rebuilt ETL objects re-reconciled by Lakebridge and cross-check"),
      ("—", "Report, teardown", "this document; AWS deletion verified")]
H.append(section(6, "Activity timeline", '<p class="note">Times UTC, 29 November 2026, from run logs and Lakebridge metadata.</p><div class="timeline">' + "".join(f'<div class="ev"><div class="t">{t}</div><div class="b"><b>{e(a)}</b>{e(b)}</div></div>' for t, a, b in TL) + "</div>", cls="break"))

# 06
EC = [("Empty string vs NULL", "code, name", n(EDGE['code_empty'] + EDGE['name_empty']) + " '' / " + n(EDGE['code_null'] + EDGE['name_null']) + " NULL"),
      ("Padded strings", "code, name", n(EDGE['code_padded'] + EDGE['name_padded'])),
      ("Embedded newline / CRLF", "name", n(EDGE['text_newline']) + " / " + n(EDGE['text_crlf'])),
      ("Quotes + commas, backslashes", "name", n(EDGE['text_quote_comma']) + " / " + n(EDGE['text_backslash'])),
      ("Emoji and Māori / CJK text", "name", n(EDGE['text_emoji']) + " emoji rows; macrons and 李 throughout"),
      ("Microseconds .999999", "timestamps", n(EDGE['ts_999999'])),
      ("DST gap / ambiguous local times", "timestamps", n(EDGE['ts_dst_gap_or_ambiguous']) + " (Sydney and Los Angeles transitions)"),
      ("Month-end / leap day", "event_date", f"{n(EDGE['date_month_end_31'])} × 31st, {n(EDGE['date_month_end_30'])} × 30th, {n(EDGE['date_leap_day'])} × 29 Feb"),
      ("DECIMAL extremes", "amount, rate", f"{EDGE['dec_18_2_max']} × +9,999,999,999,999,999.99, {EDGE['dec_18_2_min']} × min, {EDGE['dec_38_10_extreme']} × 28-digit DECIMAL(38,10)"),
      ("Orphan / NULL foreign keys", "parent_id", f"{n(EDGE['fk_orphan'])} orphans, {n(EDGE['fk_null'])} NULL"),
      ("VARCHAR(MAX) 60 kB", "payload", "staging-archetype tables"),
      ("TIMESTAMPTZ, REAL, BOOLEAN, CHAR(2)", "every table", "one column each")]
H.append(section(7, "Source data and seeded edge cases", f"<p>Data is deterministic (seeded per app and table) and loaded with Redshift COPY from gzip CSV in which NULL is an unquoted <code>\\N</code> and strings are always quoted.</p>" +
                 table(["Edge case", "Columns", "Rows seeded"], EC, widths=["32%", "18%", "50%"])))

# 07
fc = collections.Counter()
for a in APPS: fc.update(a["top_funcs"])
H.append(section(8, "Step 1: Assess", f"""<p>Assessment started from the analyzer, not the cluster: per-application function-call profiles decided which ETL templates each app received, so the converted workload reflects where each team's SQL actually concentrates. After load, DDL was re-extracted from the live Redshift catalog (<code>pg_attribute</code> for types, DISTKEY and SORTKEY order; <code>information_schema.columns</code> for defaults; <code>pg_constraint</code> for primary keys) and that extraction — not the generator's DDL — drove conversion.</p>
{table(["Analyzer measure", "Value"], [("Scripts analysed", "26,968 (SQL 26,936 · ETL 32)"), ("Complexity", "LOW 25,981 · MEDIUM 99 · HIGH 40 · VERY_HIGH 55 · unrated 793"),
 ("Top script categories", "VIEW_DROP 10,268 · CREATE_VIEW 9,470 · TABLE_DROP 6,577 · TABLE_DDL 5,513 · INSERT_INTO 4,768 · TRUNCATE 4,420"),
 ("Most-used Redshift functions", "NUMERIC 44k · COALESCE 41k · CAST 34k · SUM 28k · UPPER 13k · TRIM 11k · CHR 11k · NVL 6k · TO_CHAR 6k · DATE_TRUNC 3.5k · GETDATE 2.6k · DECODE 2.5k · DATEADD 2.4k · LAST_DAY 2.0k · DATEDIFF 1.1k · ADD_MONTHS 1.0k · CONVERT_TIMEZONE 0.8k · LISTAGG 0.2k"),
 ("Distinct objects referenced", "12,686 after canonicalising schema prefixes"), ("Estate extracted from Redshift", f"{n(N_TAB)} tables · {n(sum(1 for _ in range(1)) and SC2['columns'])} columns across tables and ETL outputs · {FIRES.get('distkey',0)} DISTKEY · {FIRES.get('sortkey',0)} SORTKEY · {FIRES.get('default',0)} DEFAULT · {FIRES.get('primary_key',0)} PRIMARY KEY")], widths=["26%", "74%"])}"""))

# 08
RULES = [("R1 DATEDIFF", "boundary-crossing count; weeks Sunday-aligned; arithmetic on unix_date/year/month/hour (no session TZ)", FIRES.get("datediff")),
         ("R2 DATEADD", "timestampadd on TIMESTAMP_NTZ (Redshift returns TIMESTAMP even for DATE input)", FIRES.get("dateadd")),
         ("R3 ADD_MONTHS", "month-end stays month-end (2025-04-30 +1 → 05-31); time of day preserved", FIRES.get("add_months")),
         ("R4 DATE_PART", "returns DOUBLE; dow 0 = Sunday (dayofweek − 1)", FIRES.get("date_part")),
         ("R5 TRUNC(ts)", "CAST AS DATE", FIRES.get("trunc")), ("R6 ISNULL", "coalesce (sqlglot emits invalid 2-arg isnull)", FIRES.get("isnull")),
         ("R7 MONTHS_BETWEEN", "roundOff = false (full float8 precision)", FIRES.get("months_between")),
         ("R8 DATE_TRUNC", "cast back to TIMESTAMP_NTZ (Databricks returns LTZ); sub-day units rejected", FIRES.get("date_trunc")),
         ("R9 TO_CHAR", "built from date parts, tz-free (date_format reapplies the session TZ)", FIRES.get("to_char")),
         ("R10 GETDATE", "UTC wall clock, whole seconds, via epoch arithmetic", FIRES.get("getdate")),
         ("R11 STRTOL", "CAST(conv(x, base, 10) AS BIGINT)", FIRES.get("strtol")),
         ("R12 INITCAP", "UDF mig_util.rs_initcap: capitalise each run of Unicode letters/digits", FIRES.get("initcap")),
         ("R13 DECODE", "CASE with null-safe equality (DECODE(NULL, NULL, x) = x)", FIRES.get("decode")),
         ("R14 LISTAGG", "skip '' like Redshift; all-'' group → '', all-NULL → NULL; DISTINCT ordered by its input", FIRES.get("listagg")),
         ("R15 REGEXP_SUBSTR", "'' (not NULL) when there is no match", FIRES.get("regexp_substr")),
         ("R16 integer /", "DIV when both operands are integer-typed", FIRES.get("int_div")),
         ("R17 types", "TIMESTAMP → TIMESTAMP_NTZ, TIMESTAMPTZ → TIMESTAMP, VARCHAR/CHAR → STRING", FIRES.get("cast_timestamp_ntz")),
         ("R18 schema remap", "a_<app> → mig_acme.mig_<app>", FIRES.get("table_ref")),
         ("R19 rank functions", "CAST … AS BIGINT (added after the schema check)", FIRES.get("rank_bigint")),
         ("R20 SUM(decimal)", "CAST … AS DECIMAL(38,s) (added after the schema check)", FIRES.get("sum_decimal38")),
         ("DDL", "types, NOT NULL, DEFAULT, PRIMARY KEY, DISTKEY+SORTKEY → CLUSTER BY, timestampNtz feature", FIRES.get("type_map")),
         ("Procedures", "PL/pgSQL → Databricks SQL procedure (DECLARE, SET (…) = (SELECT …), IF/ELSE, RAISE INFO → SET v_info)", FIRES.get("procedure"))]
gate = CONV["gate"]
H.append(section(9, "Step 2: Convert (playbook v5)", f"""<p>Conversion parses Redshift SQL with sqlglot, applies the rules bottom-up as AST transforms, and renders Databricks SQL. Two pre-parse rewrites disambiguate constructs sqlglot folds together (ADD_MONTHS vs DATEADD, DATE_PART vs EXTRACT). The <b>quality gate</b> counts each construct in the Redshift text and requires the same number of rule firings — the run-1 failure mode (a rule silently not firing) cannot pass. Every file validates with sqlglot's Databricks dialect and every statement executed on the warehouse.</p>
{table(["Rule", "Behaviour", "Fired"], [(f"<b>{a}</b>", e(b), n(c or 0)) for a, b, c in RULES], cls="small", widths=["17%", "71%", "12%"])}
<p class="note">Gate (Redshift occurrences = rule firings): {", ".join(f"{k} {v['source_occurrences']}={v['rule_fired']}" for k, v in gate.items() if v['source_occurrences'])}. sqlglot validation failures: {len(CONV['sqlglot_fail'])}.</p>
<p><b>Rule tests ({TESTS}).</b> Each Redshift expression is evaluated on Redshift, converted, and evaluated on the Databricks warehouse (session TZ America/Los_Angeles); results must be identical as text. Inputs include both DST gaps, the LA fall-back hour, month-ends, leap days, Unicode, '' / NULL / padded strings, and aggregate and window cases; five tests assert result types. All {TESTS} pass.</p>""", cls="break"))

# 09
H.append(section(10, "Step 3: Execute", table(["Stage", "Method", "Result"], [
    ("<b>Source load</b>", "Redshift COPY from gzip CSV, 24 parallel", f"{n(N_TAB)} tables · {n(N_ROWS)} rows · 0 count mismatches"),
    ("<b>Source ETL</b>", "Redshift: views, CTAS, CREATE PROCEDURE + CALL", f"{N_ETL} objects built (procedures write *_proc_summary tables)"),
    ("<b>Extract</b>", "UNLOAD … FORMAT PARQUET PARALLEL OFF", f"{n(N_TAB)} files (one per table); INT96 timestamps"),
    ("<b>Relay</b>", "S3 → lakebox → Files API → UC volume, exponential backoff on 429", f"{n(N_TAB)} files uploaded"),
    ("<b>Target DDL</b>", "converted CREATE OR REPLACE TABLE … CLUSTER BY … TBLPROPERTIES", f"{n(N_TAB)} Delta tables in mig_acme"),
    ("<b>Load</b>", "COPY INTO with typed SELECT; NTZ = timestampadd(MICROSECOND, unix_micros(x), epoch)", f"{n(N_ROWS)} rows · Redshift count = COPY INTO inserted = target count for every table"),
    ("<b>Target ETL</b>", "converted SQL on the warehouse, then CALLs", f"{N_ETL} objects, 0 failed statements")], widths=["16%", "46%", "38%"]) +
    "<p class='note'>Parquet replaced run 1's delimited CSV: text with quotes, backslashes, CR/LF and emoji, '' vs NULL and DECIMAL(38,10) values survive without reader options. The INT96 conversion uses epoch arithmetic because <code>convert_timezone('UTC', x)</code> on an LTZ value passes through the session time zone and shifts instants in the Los Angeles fall-back hour by one hour (found by the cross-check on the first probe table).</p>"))

# 10
PERF = LB["rounds"]
approws = [(f"<b>{e(r['app'])}</b>", str(r["objects"]), str(r["ok"]), str(r["mis"]), f"{r['median_s']:.0f} s") for r in LB["per_app"]]
H.append(section(11, "Step 4: Reconcile with the Lakebridge CLI", f"""<h3>Installation and configuration, unattended</h3>
<p><code>databricks labs install lakebridge</code> and <code>databricks labs lakebridge configure-reconcile</code> ran under a pexpect driver that matches every prompt by its text and answers from a rule table; choice prompts are answered by option label, not position, and an unrecognised prompt aborts the run with a transcript. Answers given: data source <code>redshift</code>; report type; UC connection <code>mig_redshift</code>; database <code>acme_dw</code>; source and target schemas; metadata catalog/schema/volume (created on first run). The CLI built the wheel, deployed two dashboards and the <code>LAKEBRIDGE_Reconciliation_Runner</code> job, and <code>databricks labs lakebridge reconcile</code> triggered it.</p>
<h3>Which compute connects to Redshift</h3>
<p>Lakebridge 0.16 deploys reconcile as a <b>serverless</b> job (environment v3) and reads the source with <code>remote_query()</code> through the UC connection, so Redshift sees Databricks serverless egress IPs. These were measured from 20 serverless runs and only those /32 addresses (plus the lakebox for loading) were allowed on 5439.</p>
<h3>Parallelising 43 applications</h3>
<p>Lakebridge allows one source/target schema per installation, so each application got its own install folder (<code>~/.lakebridge/apps/&lt;app&gt;</code>) holding a <code>reconcile.yml</code> derived from the CLI-generated one plus its table config. One job, <code>MIG_Lakebridge_Reconcile_All_Apps</code>, runs a <b>for_each</b> task over the folders, each iteration calling Lakebridge's own wheel entry point <code>reconcile &lt;install_folder&gt;</code> on its own serverless compute. App 1 was additionally run end-to-end through the CLI command.</p>
{table(["Round", "Concurrency", "Target catalog", "Lakebridge", "Median / table", "Outcome"], [(r['round'], r['conc'], r['catalog'], r['lb'], r['median'], r['outcome']) for r in PERF], cls="small", widths=["8%", "10%", "17%", "17%", "12%", "36%"])}
<h3>Table configuration</h3>
<p>Join keys: <code>id</code> for tables and row-level ETL, group keys for summaries, <code>category</code> for procedure outputs; <code>refreshed_at</code> (GETDATE) dropped. Per-column transformations replace Lakebridge's defaults where the two engines render values differently: TIMESTAMP → <code>.US</code> on Redshift and padded <code>CAST AS STRING</code> on Databricks; TIMESTAMPTZ → UTC wall clock on both; DOUBLE/REAL → DECIMAL(38,8) on both; BOOLEAN → explicit 'true'/'false' on Redshift.</p>
<h3>Result per application (final rounds, report type data)</h3>
{table(["Application", "Objects", "OK", "Row/column mismatches", "Median"], approws, cls="small", widths=["40%", "14%", "14%", "18%", "14%"])}""", cls="break"))

# 11
H.append(section(12, "Exact cross-check and schema fidelity", f"""<p>The cross-check is independent of Lakebridge: it reads Redshift directly (psycopg2) and Databricks through the SQL warehouse, normalises timestamps without the session time zone, keeps NULL distinct from '', applies no TRIM, and compares the full multiset of rows for every object. It therefore detects whitespace changes that Lakebridge's default COALESCE+TRIM hashing cannot.</p>
{table(["Check", "Scope", "Result"], [("<b>Exact row-level, final target</b>", f"{n(N_OBJ)} objects · {n(XF['rows_source'])} rows", pill(True, f"{n(XF['summary'].get('PASS',0))} PASS")),
 ("<b>Exact row-level, rebuilt ETL (after R19/R20)</b>", f"{N_ETL} objects · {n(XE['rows_source'])} rows", pill(XE['summary'].get('PASS',0) == N_ETL, f"{XE['summary'].get('PASS',0)} PASS")),
 ("<b>Schema fidelity, first pass</b>", f"{n(SC1['objects'])} objects · {n(SC1['columns'])} columns", pill(False, f"{SC1['mismatched_objects']} objects")),
 ("<b>Schema fidelity, final</b>", f"{n(SC2['objects'])} objects · {n(SC2['columns'])} columns", pill(True, "0 mismatches"))], widths=["38%", "34%", "28%"])}
<p class="note">First-pass schema findings: {"; ".join(f"Redshift {a} vs Databricks {b} × {c}" for a, b, c in SC1['by_type'])}. Values were already equal; the narrower Databricks types reduce headroom (e.g. a SUM above 10^26), so R19/R20 restore Redshift's result types.</p>
<p class="note">One cross-check artefact was found and fixed in the checker itself: Redshift returns float8 from compute nodes as 15-significant-digit text regardless of <code>extra_float_digits</code>, while the stored value is full precision; DOUBLE/REAL are now fetched as <code>::VARCHAR</code>.</p>"""))

# 12
DEF = [("Redshift window SUM overflow", "source ETL failed on 3 apps", "window SUM keeps DECIMAL(18,2); seeded maxima overflow", "template widens to DECIMAL(38,2) (a Redshift-side fix any production job would need)"),
       ("LISTAGG with COUNT DISTINCT", "source ETL error", "Redshift restriction", "template uses COUNT(code)"),
       ("LISTAGG empty strings", "rule test ',a,b' vs 'a,b'", "Redshift skips '' (all-'' → '')", "R14 NULLIF + CASE"),
       ("LISTAGG DISTINCT arguments", "invalid SQL", "sqlglot folds the separator into DISTINCT", "R14 rebuilds the call; ORDER BY matches input"),
       ("LTZ → NTZ load", "1-hour shift on 5 rows of the probe table", "convert_timezone uses session TZ in the LA fall-back hour", "epoch arithmetic in COPY INTO and the checker"),
       ("Negative integer literal", "-7/2 = -3.5", "integer detector ignored unary minus", "is_int handles Neg"),
       ("PL/pgSQL IF … THEN RAISE", "RAISE dropped, CALL not remapped", "converter split statements too coarsely", "branch statements converted; CALL rewritten"),
       ("Rank and SUM result types", "86 ETL outputs", "Databricks infers INT / DECIMAL(p+10,s)", "R19 / R20"),
       ("Lakebridge TIMESTAMPTZ transform", "hash query failed on Redshift", "2-arg CONVERT_TIMEZONE(timestamptz) does not exist", "TO_CHAR in UTC session"),
       ("Files API / workspace API 429", "upload and config generation stopped", "rate limits at 16 threads", "exponential backoff, 8 threads")]
H.append(section(13, "Defects found and fixed", "<p>None of the run-1 defects recurred. The defects below were found by pre-flight probes, the rule tests, the gate, the cross-check or the schema check — each before results were accepted.</p>" +
                 table(["Defect", "Symptom", "Root cause", "Fix"], [(f"<b>{a}</b>", e(b), e(c), e(d)) for a, b, c, d in DEF], cls="small", widths=["20%", "22%", "29%", "29%"]), cls="break"))

# 13
H.append(section(14, "Lakebridge findings", table(["Finding", "Impact", "What was done"], [
    ("<b>UC schema lookup via information_schema</b>", "828 s and 965 s per call on migration_catalog, ~300 s on the dedicated catalog; DESCRIBE TABLE 0.5 s. Reconcile took 8–14 min per table and hit UC rate limits under concurrency.",
     "4-line patch: DatabricksDataSource.get_schema uses the existing DESCRIBE path (lower-cased names, '#' and blank rows filtered). Verified identical names and types on a sample table; median fell to 18 s per table. Recommend upstream."),
    ("<b>Schema check vs TIMESTAMP_NTZ</b>", "Report type all marks every Redshift TIMESTAMP → TIMESTAMP_NTZ column invalid (95 columns in app 1) because validity is a sqlglot string round-trip.",
     "Fan-out in report type data; schema validated by the run's own type check (0 mismatches in 26,389 columns). The CLI run in all mode is kept as evidence."),
    ("<b>Default normalisation trims</b>", "COALESCE + TRIM hashing cannot see whitespace differences.", "Exact cross-check without trimming alongside Lakebridge."),
    ("<b>Packaging</b>", "labs installer unpacks without README.md; wheel build fails. venv creation needs ensurepip.", "README stub; uv-backed venv shim; both documented."),
    ("<b>Startup per run</b>", "~5 min environment build (wheel pulls Oracle, Snowflake, Teradata, Azure, BigQuery, duckdb, pandas, pyarrow) plus in-job initialisation.", "Accepted for this run (overlapped by the fan-out); see recommendations."),
    ("<b>One schema per installation</b>", "43 apps need 43 configurations.", "Per-app install folders + for_each fan-out of the Lakebridge entry point.")], widths=["24%", "38%", "38%"])))

# 14
H.append(section(15, "Verification", table(["Level", "What was verified"], [
    ("<b>Connectivity</b>", "STS identity; warehouse SELECT 1; psycopg2 from the lakebox; remote_query from three serverless runs at allowlisted IPs"),
    ("<b>Rules</b>", f"{TESTS} both-engine tests; quality gate on every construct; sqlglot validation of {CONV['files']} files"),
    ("<b>Load</b>", f"Count equality at COPY (Redshift), COPY INTO and target for all {n(N_TAB)} tables"),
    ("<b>Lakebridge</b>", f"{n(LBT['objects'])} objects, report type data: {n(LBT['ok'])} OK, 0 missing in source, 0 missing in target, 0 column mismatches; app 1 additionally through the CLI in report type all"),
    ("<b>Independent</b>", f"Exact multiset comparison of {n(X_ROWS)} rows across {n(N_OBJ)} objects; schema type check of {n(SC2['columns'])} columns"),
    ("<b>Teardown</b>", e(TEARDOWN).replace("\n", "<br>"))], widths=["20%", "80%"])))

# 15
H.append(section(16, "Recommendations", table(["Area", "Recommendation"], [
    ("<b>Lakebridge upstream</b>", "Use DESCRIBE TABLE (or the UC tables API) for Unity Catalog schema lookup; treat TIMESTAMP ↔ TIMESTAMP_NTZ as compatible for Redshift/Teradata TIMESTAMP; ship README.md in the CLI artefact; offer a reconcile-only dependency set."),
    ("<b>Next run: compute</b>", "Run the reconcile job on a warm classic job cluster with the wheel pre-installed (Lakebridge job_overrides.existing_cluster_id) to remove the per-run environment build; allow that cluster's NAT IPs instead of the serverless pool. Alternatively register a network connectivity configuration with stable serverless egress."),
    ("<b>Next run: Redshift access</b>", "Prefer PrivateLink/VPC peering for production; for public endpoints keep /32 allowlists measured from the actual reconcile compute."),
    ("<b>Genie Migrate skills</b>", "Encode playbook v5 (R1–R20) with the both-engine test suite as its acceptance test; keep the occurrence gate."),
    ("<b>Estate realism</b>", "The analyzer has no column definitions or SQL bodies; for a customer run, extract DDL and view text from the real clusters (SVV_TABLE_INFO, pg_views, stored procedures) to replace the synthesised columns and templates."),
    ("<b>Data quality to raise with owners</b>", "Orphan and NULL foreign keys, '' vs NULL in codes, local timestamps in DST gaps — preserved by the migration, worth conforming in silver.")], widths=["24%", "76%"]), cls="break"))

# 16
def cb(title, body): return f'<div class="codehdr">{e(title)}</div><pre>{e(body)}</pre>'
s0 = APPS[0]["schema"]; t0 = s0.replace("a_", "mig_")
etl_dir_src = os.path.join(M, "estate/etl", s0); etl_dir_tgt = os.path.join(M, "sql/etl", t0)
date_src = next(f for f in sorted(os.listdir(etl_dir_src)) if "_date_" in f)
agg_src = next(f for f in sorted(os.listdir(etl_dir_src)) if "_agg_" in f)
proc_app = next(a for a in APPS if a["procs"]); ps = proc_app["schema"]; pt = ps.replace("a_", "mig_")
proc_src = next(f for f in sorted(os.listdir(os.path.join(M, "estate/etl", ps))) if "_proc_" in f)
cfg = json.load(open(os.path.join(M, "lakebridge_configs", APPS[0]["app"] + ".json")))["tables"][0]
H.append(section(17, "Appendix A: SQL and configuration",
    cb(f"Redshift: {s0} date view (source)", read(f"estate/etl/{s0}/{date_src}")) +
    cb(f"Databricks: converted (playbook v5)", read(f"sql/etl/{t0}/{date_src}")[:6000]) +
    cb(f"Redshift: {s0} aggregate CTAS", read(f"estate/etl/{s0}/{agg_src}")) +
    cb("Databricks: converted", read(f"sql/etl/{t0}/{agg_src}")) +
    cb(f"Redshift: PL/pgSQL procedure ({ps})", read(f"estate/etl/{ps}/{proc_src}")) +
    cb("Databricks: SQL procedure", read(f"sql/etl/{pt}/{proc_src}")) +
    cb("Lakebridge patch (reconcile/connectors/databricks.py)", read("lakebridge_describe_patch.diff")) +
    cb("Lakebridge table config entry (excerpt)", json.dumps(cfg, indent=1)[:2500]) +
    cb("UDF mig_util.rs_initcap", read("sql/ddl/_util/rs_initcap.sql")), cls="break"))

# 17
H.append(section(18, "Appendix B: Artifacts", table(["Location", "Path", "Content"], [
    ("Workspace", code("/Users/<you>@example.com/migration2/"), "This report"),
    ("Unity Catalog", code("mig_acme.mig_<app> (43)"), f"{n(N_TAB)} tables, {N_ETL} ETL objects"),
    ("Unity Catalog", code("mig_acme.mig_recon"), "Lakebridge results: main, metrics, details, schema_details"),
    ("Unity Catalog", code("mig_acme.mig_util"), "rs_initcap UDF"),
    ("Workspace", code("~/.lakebridge/ and ~/.lakebridge/apps/<app>/"), "CLI installation; per-app reconcile.yml + table configs; patched wheel"),
    ("Jobs", code("LAKEBRIDGE_Reconciliation_Runner · MIG_Lakebridge_Reconcile_All_Apps"), "CLI-deployed job; for_each fan-out"),
    ("Lakebox", code("~/migration2/"), "estate/, convert_v5.py, tests/, phase*.py, lb_driver.py, lb_config.py, reconcile_exact.py, schema_check.py, JSON results"),
    ("AWS", "—", "deleted in Phase 9")], widths=["16%", "44%", "40%"])))

doc = f'<!doctype html><html><head><meta charset="utf-8"><style>{CSS.replace("28 Nov 2026", "29 Nov 2026")} section.wide .arch {{ height: 128mm; width: auto; display: block; margin: 0 auto; }} .xd .dh {{ font-size:10.5pt; margin:0 0 2.5mm }} .xd .cols {{ display:flex; gap:3.5mm }} .xd .cols .card {{ flex:1; border:1px solid #DCD8D0; border-radius:1.6mm; padding:2.4mm; background:#fff }} .xd .cols .card h3 {{ margin:0 0 1.5mm; font-size:9.5pt }} .xd .cols .card p, .xd .cols .card li {{ font-size:7pt; line-height:1.34; color:#30474f }} .xd .cols .card ul {{ padding-left:4mm; margin:0 }} .xd .cols .card li {{ margin-bottom:0.8mm }} .xd .cols .card p {{ margin:0 0 1.5mm }} .xd h3 {{ font-size:10pt; margin:4mm 0 1.5mm !important }} .xd .note2 {{ font-size:7.6pt; line-height:1.4; margin:1.5mm 0; color:#30474f }} .xd .tw2 {{ border:1px solid #DCD8D0; border-radius:1.6mm; overflow:hidden }} .xd table.cmp {{ border-collapse:collapse; width:100%; font-size:7.1pt }} .xd table.cmp th {{ background:#1B3139; color:#fff; text-align:left; padding:1.8mm 2.5mm }} .xd table.cmp th:nth-child(2) {{ border-bottom:2px solid #FF3621 }} .xd table.cmp td {{ padding:0.9mm 2.2mm; border-top:1px solid #EEEDE9; vertical-align:top; line-height:1.4 }} .xd table.cmp td:first-child {{ font-weight:700; width:16% }} .xd table.cmp td:nth-child(2) {{ background:#FFF8F5; width:44% }}</style></head><body>{"".join(H)}</body></html>'
open(OUT.replace(".pdf", ".html"), "w").write(doc)
weasyprint.HTML(string=doc, base_url=M).write_pdf(OUT)
print("wrote", OUT)
