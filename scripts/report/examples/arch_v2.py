"""Reference architecture (run 2) as a single SVG: orthogonal, edge-anchored arrows only.
Used by the standalone HTML page and the PDF activity report.
python arch_v2.py <out.html>   -> writes the standalone branded HTML page"""
import sys, html
e = html.escape

NAVY, LAVA, OAT, OAT2, SLATE, LINE = "#1B3139", "#FF3621", "#F9F7F4", "#EEEDE9", "#5A6F77", "#DCD8D0"
AWS, AWS2 = "#232F3E", "#2F3D4F"
LOGO_PATHS = ('<path d="M20 4 L36 13 L20 22 L4 13 Z" fill="#FF3621"/>'
              '<path d="M4 19 L20 28 L36 19 L36 24 L20 33 L4 24 Z" fill="#FF3621" opacity="0.9"/>'
              '<path d="M4 29 L20 38 L36 29 L36 31 L20 40 L4 31 Z" fill="#FF3621" opacity="0.8"/>')

class B:
    """box with edge anchors"""
    def __init__(s, x, y, w, h): s.x, s.y, s.w, s.h = x, y, w, h
    @property
    def l(s): return s.x
    @property
    def r(s): return s.x + s.w
    @property
    def t(s): return s.y
    @property
    def b(s): return s.y + s.h

def panel(x, y, w, h, fill, stroke=None, title="", sub="", dark=False, logo=False):
    out = [f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="12" fill="{fill}"' + (f' stroke="{stroke}" stroke-width="1.6"' if stroke else "") + "/>"]
    tx = x + 20
    if logo:
        out.append(f'<g transform="translate({x+18},{y+16}) scale(0.55)">{LOGO_PATHS}</g>'); tx = x + 46
    out.append(f'<text x="{tx}" y="{y+32}" font-size="15" font-weight="700" fill="{"#fff" if dark else NAVY}">{e(title)}</text>')
    if sub: out.append(f'<text x="{x+w-20}" y="{y+32}" font-size="10.5" text-anchor="end" fill="{"#C9D1D9" if dark else SLATE}">{e(sub)}</text>')
    return "".join(out)

def card(bx, title, lines, fill="#fff", tc=NAVY, sc=SLATE, stroke=LINE, tag=None):
    out = [f'<rect x="{bx.x}" y="{bx.y}" width="{bx.w}" height="{bx.h}" rx="8" fill="{fill}"' + (f' stroke="{stroke}" stroke-width="1.2"' if stroke else "") + "/>"]
    out.append(f'<text x="{bx.x+14}" y="{bx.y+22}" font-size="12.5" font-weight="700" fill="{tc}">{e(title)}</text>')
    if tag:
        tw = 7 * len(tag) + 14
        out.append(f'<rect x="{bx.r-tw-10}" y="{bx.y+9}" width="{tw}" height="17" rx="8.5" fill="{LAVA}"/>'
                   f'<text x="{bx.r-10-tw/2}" y="{bx.y+21}" font-size="9" font-weight="700" fill="#fff" text-anchor="middle">{e(tag)}</text>')
    for i, ln in enumerate(lines):
        out.append(f'<text x="{bx.x+14}" y="{bx.y+40+i*14}" font-size="10.3" fill="{sc}">{e(ln)}</text>')
    return "".join(out)

def badge(cx, cy, num):
    return (f'<circle cx="{cx}" cy="{cy}" r="10" fill="{LAVA}" stroke="#fff" stroke-width="2"/>'
            f'<text x="{cx}" y="{cy+3.8}" font-size="10.5" font-weight="700" fill="#fff" text-anchor="middle">{num}</text>')

def harrow(x1, x2, y, num=None, label=None, label_above=True, color=LAVA):
    """horizontal arrow; tip lands exactly on x2"""
    out = [f'<line x1="{x1}" y1="{y}" x2="{x2}" y2="{y}" stroke="{color}" stroke-width="2.2" marker-end="url(#tip)"/>']
    mx = (x1 + x2) / 2
    if num: out.append(badge(mx, y, num))
    if label:
        ly = y - 15 if label_above else y + 23
        out.append(f'<text x="{mx}" y="{ly}" font-size="9.8" font-weight="600" fill="{NAVY}" text-anchor="middle">{e(label)}</text>')
    return "".join(out)

def varrow(x, y1, y2, num=None, label=None, side="right", color=LAVA, ly=None):
    """vertical arrow; tip lands exactly on y2"""
    out = [f'<line x1="{x}" y1="{y1}" x2="{x}" y2="{y2}" stroke="{color}" stroke-width="2.2" marker-end="url(#tip)"/>']
    my = (y1 + y2) / 2 if ly is None else ly
    if num: out.append(badge(x, my, num))
    if label:
        if side == "right": out.append(f'<text x="{x+16}" y="{my+3.5}" font-size="9.8" font-weight="600" fill="{NAVY}">{e(label)}</text>')
        else: out.append(f'<text x="{x-16}" y="{my+3.5}" font-size="9.8" font-weight="600" fill="{NAVY}" text-anchor="end">{e(label)}</text>')
    return "".join(out)

def svg(facts=None):
    f = {"apps": 43, "tables": "1,007", "etl": 220, "ips": ["203.0.113.10", "203.0.113.10", "203.0.113.10", "203.0.113.10", "203.0.113.10"], "lakebox_ip": "203.0.113.10"}
    if facts: f.update(facts)
    W, H = 1400, 900
    s = [f'<svg class="arch" viewBox="0 0 {W} {H}" xmlns="http://www.w3.org/2000/svg" font-family="DM Sans, Helvetica, Arial, sans-serif">',
         # refX at the tip: the arrowhead's point sits exactly on the line end (box edge)
         f'<defs><marker id="tip" viewBox="0 0 10 10" refX="10" refY="5" markerWidth="5.5" markerHeight="5.5" orient="auto"><path d="M0,0 L10,5 L0,10 z" fill="{LAVA}"/></marker></defs>',
         f'<rect x="0" y="0" width="{W}" height="{H}" fill="#fff"/>']
    # ---------------- panels
    LBX = (30, 70, 360, 800)
    s.append(panel(*LBX, fill="#FFF6F2", stroke=LAVA, title="Lakebox · migration agent", sub="Omnigent sandbox", logo=True))
    s.append(panel(440, 70, 930, 330, fill=AWS, title="Amazon Web Services", sub="account <aws-account-id> · us-west-2 · created and deleted in this run", dark=True))
    s.append(panel(440, 440, 930, 430, fill=NAVY, title="Databricks · workspace", sub="Unity Catalog · serverless jobs · SQL warehouse", dark=True, logo=True))
    for x, t in [(30, "ORCHESTRATION"), (440, "SOURCE"), (440 + 930, "")]:
        if t: s.append(f'<text x="{x}" y="52" font-size="10" letter-spacing="2" font-weight="700" fill="{SLATE}">{t}</text>')
    s.append(f'<text x="440" y="432" font-size="10" letter-spacing="2" font-weight="700" fill="{SLATE}">TARGET</text>')
    # ---------------- lakebox cards (x 55..365)
    L1 = B(55, 110, 310, 72); L2 = B(55, 280, 310, 262); L3 = B(55, 590, 310, 72); L5 = B(55, 690, 310, 82); L4 = B(55, 795, 310, 58)
    s.append(card(L1, "Estate builder · source loader", ["Analyzer JSON → 43 schemas, 1,007 tables, 220 ETL", "psycopg2 · SSL · :5439 (also cross-check reads)"]))
    s.append(card(L2, "Parquet relay", ["aws s3 sync unload/ → lakebox", "Files API PUT → UC volume", "one file per table · 429 backoff", "", "No AWS keys inside Databricks SQL;", "the volume is the hand-off point."]))
    s.append(card(L3, "Converter v5 · SQL client", ["sqlglot AST + 30 rule families · quality gate", "Statement Execution API: DDL · COPY INTO · ETL"]))
    s.append(card(L5, "Exact cross-check", ["Full row multiset · no TRIM · NULL ≠ ''", "tz-neutral timestamps · schema type check", "1,227 / 1,227 objects · 26,389 columns"]))
    s.append(card(L4, "Lakebridge CLI driver", ["pexpect: install · configure-reconcile · reconcile"], tag="CLI"))
    # ---------------- AWS cards
    A1 = B(470, 110, 330, 90); A2 = B(470, 280, 330, 90); A3 = B(880, 110, 470, 90)
    s.append(card(A1, "Redshift Serverless · acme-sim", ["one workgroup for all 43 apps · 8 RPU", "db acme_dw · schemas a_<app>"], fill=AWS2, tc="#fff", sc="#C9D1D9", stroke=None))
    s.append(card(A2, "S3 bucket · IAM role", ["seed/ (CSV) · unload/ (Parquet)", "role scoped to this bucket only · public access blocked"], fill=AWS2, tc="#fff", sc="#C9D1D9", stroke=None))
    s.append(card(A3, "Security group · TCP 5439 only", [f"{len(f['ips'])} × /32 Databricks serverless egress: " + ", ".join(f["ips"][:3]) + ",",
                                                        ", ".join(f["ips"][3:]) + f"  +  lakebox {f['lakebox_ip']}/32 · no 0.0.0.0/0"], fill=AWS2, tc="#fff", sc="#C9D1D9", stroke=None))
    # ---------------- Databricks cards: col1 x 470..800, col2 x 880..1280, lane x 1320
    D1 = B(470, 485, 330, 72); D2 = B(470, 600, 330, 72); D3 = B(470, 725, 330, 70)
    D4 = B(880, 485, 400, 192); D5 = B(880, 725, 470, 128)
    dk = dict(fill="#24414B", tc="#fff", sc="#BFD0D5", stroke=None)
    s.append(card(D1, "UC volume · staging", ["migration_catalog.mig_util.staging", "Parquet landing zone for COPY INTO"], **dk))
    s.append(card(D2, "SQL warehouse", ["<warehouse-id> · session TZ America/Los_Angeles", "DDL · COPY INTO typed SELECT · ETL · reads"], **dk))
    s.append(card(D3, "UC connection · secret scope", ["mig_redshift → remote_query()", "user / password = secret('mig_migration', …)"], **dk))
    s.append(card(D4, "Catalog mig_acme (migration target)", ["43 schemas mig_<app> · Delta · TIMESTAMP_NTZ", "CLUSTER BY from DISTKEY + SORTKEY", "1,007 tables · 220 ETL objects (views, CTAS,", "  SQL procedures)", "mig_util · rs_initcap UDF", "mig_recon · Lakebridge results + dashboards"], **dk))
    s.append(card(D5, "Serverless jobs · Lakebridge reconcile", ["LAKEBRIDGE_Reconciliation_Runner (deployed by the CLI)", "for_each × 43 per-app install folders · concurrency 20",
                                                                  "wheel 0.16.0 + DESCRIBE patch · report type data", "1,227 / 1,227 objects OK · median 18 s / table"], tag="SERVERLESS", **dk))
    # ---------------- flows (all orthogonal, endpoints on edges)
    s.append(harrow(L1.r, A1.l, 146, 1))
    s.append(varrow(635, A1.b, A2.t, 2))
    s.append(harrow(A2.l, L2.r, 325, 3))
    s.append(harrow(L2.r, D1.l, 521, 4))
    s.append(harrow(D1.r, D4.l, 521, 5))
    s.append(harrow(L3.r, D2.l, 636, 6))
    s.append(harrow(D2.r, D4.l, 636, 7))
    s.append(harrow(L4.r, D5.l, 824, 8))
    s.append(varrow(1080, D5.t, D4.b, 9))
    s.append(harrow(D5.l, D3.r, 760, 10))
    s.append(varrow(1320, D5.t, A3.b, 11, ly=420))
    s.append(harrow(A3.l, A1.r, 155, 12))
    s.append("</svg>")
    return "".join(s)

FLOWS = [("1", "Provision, run DDL, COPY seed data and the source ETL on Redshift (psycopg2, SSL); the cross-check reads Redshift the same way."),
         ("2", "UNLOAD every table to S3 as Parquet, one file per table."),
         ("3", "Sync the Parquet files to the lakebox."),
         ("4", "Upload them to the Unity Catalog staging volume with the Files API."),
         ("5", "COPY INTO each converted Delta table with a typed SELECT (INT96 → TIMESTAMP_NTZ via epoch arithmetic)."),
         ("6", "Converted DDL, COPY INTO and ETL statements are submitted to the SQL warehouse (Statement Execution API)."),
         ("7", "The warehouse writes the 1,007 tables and 220 ETL objects and serves the cross-check reads."),
         ("8", "The Lakebridge CLI (installed and configured unattended) deploys the reconcile job; one for_each run covers all 43 apps."),
         ("9", "Each serverless run reads the target schema and data and writes results to mig_recon."),
         ("10", "It queries Redshift with remote_query() through the UC connection; credentials come from the secret scope."),
         ("11", "Traffic leaves Databricks serverless egress towards Redshift on TCP 5439."),
         ("12", "The security group admits only the measured /32 addresses into the workgroup.")]

PAGE = """<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Reference architecture · Acme Redshift → Databricks (run 2)</title>
<link rel="preconnect" href="https://fonts.googleapis.com"><link href="https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;600;700&family=DM+Mono&display=swap" rel="stylesheet">
<style>
:root {{ --navy:#1B3139; --lava:#FF3621; --oat:#F9F7F4; --oat2:#EEEDE9; --slate:#5A6F77; --line:#DCD8D0; }}
* {{ box-sizing:border-box }} body {{ margin:0; font-family:'DM Sans', Helvetica, Arial, sans-serif; color:var(--navy); background:var(--oat); }}
header {{ background:var(--navy); color:#fff; padding:22px 40px; display:flex; align-items:center; gap:14px; border-bottom:4px solid var(--lava) }}
header svg {{ width:30px; height:30px }} header .brand {{ font-weight:700; font-size:20px; letter-spacing:-.2px }}
header .sep {{ width:1px; height:26px; background:#3c5560; margin:0 6px }} header .t {{ font-size:15px; color:#C9D1D9 }}
main {{ max-width:1480px; margin:0 auto; padding:28px 40px 48px }}
.kicker {{ color:var(--lava); font-weight:700; letter-spacing:2px; font-size:12px; text-transform:uppercase }}
h1 {{ font-size:30px; margin:6px 0 6px; letter-spacing:-.4px }} .lede {{ color:var(--slate); max-width:980px; line-height:1.5; margin:0 0 20px }}
.frame {{ background:#fff; border:1px solid var(--line); border-radius:14px; padding:14px; box-shadow:0 1px 2px rgba(27,49,57,.06) }}
.arch {{ width:100%; height:auto; display:block }}
.grid {{ display:grid; grid-template-columns: 1.4fr 1fr; gap:22px; margin-top:22px }}
.card {{ background:#fff; border:1px solid var(--line); border-radius:12px; padding:18px 20px }}
.card h2 {{ font-size:15px; margin:0 0 12px }}
ol.flows {{ list-style:none; padding:0; margin:0; counter-reset:f }}
ol.flows li {{ display:flex; gap:12px; align-items:flex-start; padding:7px 0; border-top:1px solid var(--oat2); font-size:14px; line-height:1.45 }}
ol.flows li:first-child {{ border-top:none }}
ol.flows b {{ flex:0 0 24px; height:24px; border-radius:12px; background:var(--lava); color:#fff; font-size:12px; display:flex; align-items:center; justify-content:center }}
dl {{ margin:0; display:grid; grid-template-columns:auto 1fr; gap:8px 16px; font-size:14px }} dt {{ color:var(--slate) }} dd {{ margin:0; font-weight:600 }}
code {{ font-family:'DM Mono', monospace; font-size:12.5px; background:var(--oat2); padding:1px 5px; border-radius:4px }}
footer {{ color:var(--slate); font-size:12px; margin-top:26px; display:flex; justify-content:space-between }}
.dh {{ font-size:22px; margin:6px 0 16px; letter-spacing:-.2px }}
.cols {{ display:grid; grid-template-columns:repeat(3, 1fr); gap:18px }}
.cols .card h3 {{ margin:0 0 8px; font-size:15px }} .cols .card p, .cols .card li {{ font-size:13.6px; line-height:1.55; color:#30474f }}
.cols .card ul {{ padding-left:18px; margin:0 }} .cols .card li {{ margin-bottom:6px }}
.note2 {{ color:#30474f; font-size:13.6px; line-height:1.55; max-width:1250px }}
.tw2 {{ background:#fff; border:1px solid var(--line); border-radius:12px; overflow:hidden }}
table.cmp {{ border-collapse:collapse; width:100%; font-size:13.4px }}
table.cmp th {{ background:var(--navy); color:#fff; text-align:left; padding:10px 14px }} table.cmp th:nth-child(2) {{ border-bottom:3px solid var(--lava) }}
table.cmp td {{ padding:9px 14px; border-top:1px solid var(--oat2); vertical-align:top; line-height:1.45 }}
table.cmp td:first-child {{ font-weight:700; width:16% }} table.cmp td:nth-child(2) {{ background:#FFF8F5; width:44% }}
@media (max-width: 1100px) {{ .cols {{ grid-template-columns:1fr }} }}
@media print {{ body {{ background:#fff }} header {{ -webkit-print-color-adjust:exact; print-color-adjust:exact }} }}
</style></head><body>
<header><svg viewBox="0 0 40 40">{logo}</svg><span class="brand">databricks</span><span class="sep"></span><span class="t">Autonomous migration · Reference architecture</span></header>
<main><div class="kicker">Run 2 · Acme Redshift estate</div>
<h1>Redshift → Databricks, reconciled with the Lakebridge CLI</h1>
<p class="lede">Acme runs 43 applications on Redshift across many clusters, with SQL that depends on Redshift-specific date, string-aggregation and type behaviour. Migrating them means converting that SQL so it returns the same results on Databricks, and proving that every table and ETL output matches its source. An agent in a Databricks lakebox converts the workload with a tested rule playbook, and Lakebridge reconciles every object against Redshift, with an independent row-level check confirming the result.</p>
<section class="disc">
<div class="kicker" style="margin-top:8px">Executive discussion</div>
<h2 class="dh">Redshift to Databricks migration with Lakebridge reconciliation, run from a lakebox</h2>
<div class="cols">
<div class="card"><h3>Approach</h3>
<p>Omnigent orchestrates a migration agent in a <b>lakebox</b>, a Databricks-hosted sandbox. The agent drives the full Redshift → Databricks lifecycle against live systems: it provisions the source, extracts and converts the DDL and ETL, moves the data, reconciles, reports and tears down. It plans each phase, acts through standard tools (AWS CLI, psycopg2, the Databricks CLI and APIs, sqlglot), checks the result, and fixes its own errors before moving on. Your team owns the decisions that matter: credentials, cloud spend, scope, and any change to a tool.</p>
<p><b>Reconciliation.</b> The agent installs and configures the Lakebridge CLI without manual input and runs reconcile as Databricks serverless jobs, one per application, reading Redshift through a Unity Catalog connection. An independent exact reconciler runs alongside it as a second check.</p></div>
<div class="card"><h3>Results on the Acme estate</h3>
<ul>
<li><b>Scope.</b> We turned the Acme Analyzer report (43 applications) into one consolidated Redshift cluster with 1,007 tables, 1.46 M rows and 220 ETL objects, and migrated all of it.</li>
<li><b>Verification.</b> Lakebridge reconciled 1,227 of 1,227 objects with zero mismatches. Our cross-check matched 1,784,716 rows and 26,389 column types, and 398 rule tests ran on both engines.</li>
<li><b>Network.</b> The agent identified the compute that actually connects (serverless egress) and opened port 5439 to those <span style="white-space:nowrap">/32</span> addresses only. Credentials never left a secret scope.</li>
<li><b>Defects.</b> Pre-flight probes, rule tests, a rule-firing gate and a schema check found the Redshift-versus-Databricks differences (LISTAGG, ADD_MONTHS, DST hours, result types) before we accepted results.</li></ul></div>
<div class="card"><h3>Considerations for production</h3>
<ul>
<li><b>Lakebridge performance.</b> On the target workspace, Lakebridge's Unity Catalog schema lookup took 5–15 minutes per table. We patched it to use DESCRIBE TABLE (four lines), which cut the median to 18 seconds; we recommend the fix upstream. Lakebridge's schema check does not yet accept TIMESTAMP_NTZ targets, so we validate types separately.</li>
<li><b>Duration.</b> The run took about nine hours end to end, most of it diagnosing the Lakebridge performance issue. After the fix, Lakebridge reconciled all 1,227 objects in 70 minutes.</li>
<li><b>Source structure.</b> The Analyzer report carries no column definitions or SQL bodies; for production we pull DDL, view text and procedures directly from Redshift.</li>
<li><b>Production setup.</b> Use PrivateLink or VPC peering instead of public allowlists, run reconcile on a warm job cluster, and ship playbook v5 as Genie Migrate skills with the test suite as the acceptance gate.</li></ul></div></div>

<h3 style="margin:26px 0 8px">How this compares with Devin</h3>
<p class="note2">Devin (Cognition) is an autonomous AI software engineer that works in its own sandboxed machine with a shell, editor and browser. We compare against that publicly described operating model, not against any specific Devin-based migration deployment.</p>
<div class="tw2"><table class="cmp"><thead><tr><th>Dimension</th><th>Databricks autonomous migration (this run)</th><th>Devin-style autonomous engineer</th></tr></thead><tbody>
<tr><td>Operating model</td><td>The agent works in an isolated sandbox and loops plan → act → observe → fix, with tools and a persistent session</td><td>The agent works in an isolated cloud VM and loops plan → act → observe → fix</td></tr>
<tr><td>Human role</td><td>Your team approves credentials, cloud resources, scope and tool changes; the agent asks explicit questions at each gate</td><td>Engineers assign tasks, review and steer; the agent asks when it is blocked</td></tr>
<tr><td>Where it runs</td><td>Inside the Databricks environment: lakebox, workspace identity, Unity Catalog governance, serverless jobs</td><td>On a vendor-hosted VM that reaches your systems through the credentials and network access you grant it</td></tr>
<tr><td>Primary output</td><td>A migrated, running workload in Unity Catalog, plus reconciliation evidence and an audit report</td><td>Code changes (commits and pull requests) that your engineers review and deploy</td></tr>
<tr><td>Definition of done</td><td>Lakebridge and an exact cross-check prove the data equal, row by row and type by type</td><td>Tests pass and reviewers approve; data parity extends only as far as the task's tests</td></tr>
<tr><td>Domain knowledge</td><td>A migration playbook (v5 rules), Lakebridge, and Redshift and Databricks semantics probed on both engines</td><td>General-purpose engineering; you supply migration knowledge through instructions or the repository</td></tr>
<tr><td>Learning across runs</td><td>Omnigent memory and an explicit playbook carried run 1's defects into run 2's rules</td><td>Session knowledge and repository notes</td></tr></tbody></table></div>
<p class="note2"><b>Summary:</b> both use the same agent loop with human approval points. The differences are where the agent runs (inside Databricks here), what it produces (a migrated workload rather than code changes), and how completion is measured (Lakebridge and an exact reconciler confirm the data matches).</p>
</section>
<div class="kicker" style="margin-top:34px">Reference architecture</div>
<div class="frame" style="margin-top:10px">{svg}</div>
<div class="grid"><div class="card"><h2>Numbered flows</h2><ol class="flows">{flows}</ol></div>
<div class="card"><h2>Key facts</h2><dl>
<dt>Source</dt><dd>Redshift Serverless <code>acme-sim</code> · 8 RPU · <code>acme_dw</code></dd>
<dt>Target</dt><dd><code>mig_acme.mig_&lt;app&gt;</code> (43 schemas)</dd>
<dt>Scope</dt><dd>1,007 tables · 1,464,300 rows · 220 ETL objects</dd>
<dt>Network</dt><dd>TCP 5439 from 5 serverless egress /32s + lakebox /32</dd>
<dt>Credentials</dt><dd>secret scope <code>mig_migration</code> via UC connection <code>mig_redshift</code></dd>
<dt>Reconcile compute</dt><dd>Serverless jobs (environment v3), for_each × 43, concurrency 20</dd>
<dt>Lakebridge</dt><dd>0.16.0 + DESCRIBE schema-lookup patch</dd>
<dt>Result</dt><dd>1,227 / 1,227 objects · 0 mismatches</dd>
<dt>Cross-check</dt><dd>1,784,716 rows exact · 26,389 column types</dd>
</dl></div></div>

<footer><span>Databricks Autonomous Migration Agent · 29 November 2026</span><span>Logo mark approximated for internal use</span></footer>
</main></body></html>"""

if __name__ == "__main__":
    out = sys.argv[1]
    open(out, "w").write(PAGE.format(logo=LOGO_PATHS, svg=svg(), flows="".join(f"<li><b>{a}</b><span>{e(b)}</span></li>" for a, b in FLOWS)))
    print("wrote", out)
