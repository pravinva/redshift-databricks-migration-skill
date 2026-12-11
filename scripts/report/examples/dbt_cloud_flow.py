"""Deployment flow when the customer uses CI (e.g. Jenkins) to push the dbt project to dbt Cloud, instead of a Databricks
job running dbt directly. Same diagram style as arch_v2.py (orthogonal, edge-anchored arrows, numbered flows).
python dbt_cloud_flow.py <out.html>   -> writes the standalone branded HTML page

Scripts behind each box: dbt_scaffold.py / dbt_refit.py (convert), reconcile_exact.py / reconcile_hash.py / lb_*.py
(prove it before the PR), git_pr.py (branch + pull request), dbt_cloud_job.py generate (job as code) and
dbt_cloud_job.py trigger/status/artifacts (run it, read results back). See SKILL.md and deploy.yml.example."""
import sys, html
e = html.escape

NAVY, LAVA, OAT, OAT2, SLATE, LINE = "#1B3139", "#FF3621", "#F9F7F4", "#EEEDE9", "#5A6F77", "#DCD8D0"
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


def panel(x, y, w, h, fill, stroke=None, title="", sub="", dark=False, logo=False, dashed=False):
    da = ' stroke-dasharray="7 5"' if dashed else ""
    out = [f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="12" fill="{fill}"' + (f' stroke="{stroke}" stroke-width="1.6"{da}' if stroke else "") + "/>"]
    tx = x + 20
    if logo:
        out.append(f'<g transform="translate({x + 18},{y + 16}) scale(0.55)">{LOGO_PATHS}</g>'); tx = x + 46
    out.append(f'<text x="{tx}" y="{y + 32}" font-size="15" font-weight="700" fill="{"#fff" if dark else NAVY}">{e(title)}</text>')
    if sub: out.append(f'<text x="{x + w - 20}" y="{y + 32}" font-size="10.5" text-anchor="end" fill="{"#C9D1D9" if dark else SLATE}">{e(sub)}</text>')
    return "".join(out)


def card(bx, title, lines, fill="#fff", tc=NAVY, sc=SLATE, stroke=LINE, tag=None):
    out = [f'<rect x="{bx.x}" y="{bx.y}" width="{bx.w}" height="{bx.h}" rx="8" fill="{fill}"' + (f' stroke="{stroke}" stroke-width="1.2"' if stroke else "") + "/>"]
    out.append(f'<text x="{bx.x + 14}" y="{bx.y + 22}" font-size="12.5" font-weight="700" fill="{tc}">{e(title)}</text>')
    if tag:
        tw = 7 * len(tag) + 14
        out.append(f'<rect x="{bx.r - tw - 10}" y="{bx.y + 9}" width="{tw}" height="17" rx="8.5" fill="{LAVA}"/>'
                   f'<text x="{bx.r - 10 - tw / 2}" y="{bx.y + 21}" font-size="9" font-weight="700" fill="#fff" text-anchor="middle">{e(tag)}</text>')
    for i, ln in enumerate(lines):
        out.append(f'<text x="{bx.x + 14}" y="{bx.y + 40 + i * 14}" font-size="10.3" fill="{sc}">{e(ln)}</text>')
    return "".join(out)


def badge(cx, cy, num):
    return (f'<circle cx="{cx}" cy="{cy}" r="10" fill="{LAVA}" stroke="#fff" stroke-width="2"/>'
            f'<text x="{cx}" y="{cy + 3.8}" font-size="10.5" font-weight="700" fill="#fff" text-anchor="middle">{num}</text>')


def harrow(x1, x2, y, num=None, label=None, label_above=True, color=LAVA, dashed=False):
    da = ' stroke-dasharray="6 5"' if dashed else ""
    out = [f'<line x1="{x1}" y1="{y}" x2="{x2}" y2="{y}" stroke="{color}" stroke-width="2.2" marker-end="url(#tip)"{da}/>']
    mx = (x1 + x2) / 2
    if num: out.append(badge(mx, y, num))
    if label:
        ly = y - 15 if label_above else y + 23
        out.append(f'<text x="{mx}" y="{ly}" font-size="9.8" font-weight="600" fill="{NAVY}" text-anchor="middle">{e(label)}</text>')
    return "".join(out)


def varrow(x, y1, y2, num=None, label=None, side="right", color=LAVA, ly=None, dashed=False):
    da = ' stroke-dasharray="6 5"' if dashed else ""
    out = [f'<line x1="{x}" y1="{y1}" x2="{x}" y2="{y2}" stroke="{color}" stroke-width="2.2" marker-end="url(#tip)"{da}/>']
    my = (y1 + y2) / 2 if ly is None else ly
    if num: out.append(badge(x, my, num))
    if label:
        if side == "right": out.append(f'<text x="{x + 16}" y="{my + 3.5}" font-size="9.8" font-weight="600" fill="{NAVY}">{e(label)}</text>')
        else: out.append(f'<text x="{x - 16}" y="{my + 3.5}" font-size="9.8" font-weight="600" fill="{NAVY}" text-anchor="end">{e(label)}</text>')
    return "".join(out)


def svg(facts=None):
    f = {"models": 180, "procs": 12, "job_name": "dbt_claims_deploy_wave_2", "env": "PLT"}
    if facts: f.update(facts)
    W, H = 1400, 800
    s = [f'<svg class="arch" viewBox="0 0 {W} {H}" xmlns="http://www.w3.org/2000/svg" font-family="DM Sans, Helvetica, Arial, sans-serif">',
         f'<defs><marker id="tip" viewBox="0 0 10 10" refX="10" refY="5" markerWidth="5.5" markerHeight="5.5" orient="auto"><path d="M0,0 L10,5 L0,10 z" fill="{LAVA}"/></marker></defs>',
         f'<rect x="0" y="0" width="{W}" height="{H}" fill="#fff"/>']
    # ---------------- panels
    LBX = (30, 70, 330, 650)
    REPO = (400, 70, 330, 170); CI = (750, 70, 330, 170); SCHED = (1100, 70, 270, 170)
    CLOUD = (400, 270, 970, 220)
    DBX = (400, 530, 970, 190)
    s.append(panel(*LBX, fill="#FFF6F2", stroke=LAVA, title="Lakebox · migration agent", logo=True))
    s.append(panel(*REPO, fill=NAVY, title="Git repository", sub="Bitbucket / GitHub", dark=True))
    s.append(panel(*CI, fill=NAVY, title="CI pipeline", sub="e.g. Jenkins", dark=True))
    s.append(panel(*SCHED, fill=NAVY, title="Scheduler", sub="e.g. Control-M", dark=True))
    s.append(panel(*CLOUD, fill="#FFF3EF", stroke=LAVA, title="dbt Cloud", sub=f"environment: {f['env']}"))
    s.append(panel(*DBX, fill="#24414B", title="Databricks workspace (target execution)", sub="Unity Catalog · SQL warehouse", dark=True))
    s.append(f'<text x="30" y="52" font-size="10" letter-spacing="2" font-weight="700" fill="{SLATE}">ORCHESTRATION</text>')
    s.append(f'<text x="400" y="52" font-size="10" letter-spacing="2" font-weight="700" fill="{SLATE}">DELIVERY (CI/CD)</text>')
    s.append(f'<text x="400" y="252" font-size="10" letter-spacing="2" font-weight="700" fill="{SLATE}">DEPLOY</text>')
    s.append(f'<text x="400" y="512" font-size="10" letter-spacing="2" font-weight="700" fill="{SLATE}">EXECUTE</text>')
    # ---------------- lakebox cards (x 55..375)
    L1 = B(55, 110, 300, 92); L2 = B(55, 222, 300, 120); L3 = B(55, 362, 300, 92); L4 = B(55, 474, 300, 92); L5 = B(55, 586, 300, 110)
    s.append(card(L1, "Convert", ["discover.py → convert_v5.py → dbt_scaffold.py", "dbt_refit.py: customer conventions (dbt_conventions*.yml)"]))
    s.append(card(L2, "Prove it, before the PR", ["dbt build --target staging (local dbt-databricks)",
                                                           "reconcile_exact.py · reconcile_columns.py", "reconcile_hash.py --algo sha256 (SHA-256 / MD5)",
                                                           "Lakebridge CLI (lb_*.py)"], tag="GATE"))
    s.append(card(L3, "Generate the dbt Cloud job", ["dbt_cloud_job.py generate", "jobs-as-code YAML, or Terraform (dbtcloud_job)",
                                                     "written into the project: dbt_cloud/jobs.yml"]))
    s.append(card(L4, "Open the pull request", ["git_pr.py --branch migration/wave-2", "clone → branch → copy (keeps the customer's",
                                                "Jenkinsfile / .sqlfluff) → commit → push → PR"]))
    s.append(card(L5, "After merge: read results back", ["dbt_cloud_job.py find / status / artifacts",
                                                          "pulls run_results.json from the dbt Cloud run",
                                                          "dbt_results.py → the same report as a local run"]))
    # ---------------- repo cards
    R1 = B(420, 110, 290, 60); R2 = B(420, 182, 290, 46)
    s.append(card(R1, "migration/wave-2 branch", [f"~{f['models']} models, {f['procs']} procs changed", "never force-pushed; reuses an open PR branch"], fill="#24414B", tc="#fff", sc="#BFD0D5", stroke=None))
    s.append(card(R2, "main (base branch)", ["updated only by the merged pull request"], fill="#24414B", tc="#fff", sc="#BFD0D5", stroke=None))
    # ---------------- CI cards
    C1 = B(770, 110, 290, 106)
    s.append(card(C1, "Pull-request checks", ["sqlfluff lint · dbt deps · dbt parse",
                                               "dbt build --select state:modified+", "dbt_project_evaluator · merge gate"], fill="#24414B", tc="#fff", sc="#BFD0D5", stroke=None))
    # ---------------- scheduler card
    S1 = B(1120, 110, 230, 106)
    s.append(card(S1, "Triggers the run", ["POST /jobs/{id}/run/", "(dbt Cloud API, not a cron", "inside the job itself)"], fill="#24414B", tc="#fff", sc="#BFD0D5", stroke=None))
    # ---------------- dbt Cloud cards
    D1 = B(420, 310, 290, 150); D2 = B(730, 310, 290, 150); D3 = B(1040, 310, 310, 150)
    s.append(card(D1, "Job definition", [f"{f['job_name']}", "triggers: github_webhook / schedule / on_merge = false", "the scheduler is the only trigger", "deploy.yml → dbt_cloud: account / project / environment"]))
    s.append(card(D2, "Execute steps", ["dbt deps", "dbt build --select tag:wave_2", "dbt run-operation deploy_procedures_wave_2", "dbt run-operation run_procedure_calls_wave_2"]))
    s.append(card(D3, "Run", ["dbt Cloud's own Databricks connection", f"environment: {f['env']} · a Databricks SQL warehouse", "no Databricks job created for this run", "artifacts: run_results.json, manifest.json"]))
    # ---------------- Databricks target cards
    T1 = B(420, 570, 460, 110); T2 = B(900, 570, 450, 110)
    s.append(card(T1, "SQL warehouse", ["dbt Cloud's connection runs every dbt model and macro", "procedures deployed and called the same as a local build"], fill="#1B3139", tc="#fff", sc="#C9D1D9", stroke=None))
    s.append(card(T2, "Unity Catalog", ["target schemas updated in place", "the same objects reconcile_exact.py and reconcile_hash.py", "already proved match Redshift"], fill="#1B3139", tc="#fff", sc="#C9D1D9", stroke=None))
    # ---------------- flows (all orthogonal, endpoints on edges)
    s.append(varrow(L1.x + 150, L1.b, L2.t, 1))
    s.append(varrow(L2.x + 150, L2.b, L3.t, 2))
    s.append(varrow(L3.x + 150, L3.b, L4.t, 3))
    s.append(harrow(L4.r, R1.l, R1.t + 30, 4, "push + open PR"))
    s.append(harrow(R1.r, C1.l, C1.t + 30, 5, "CI runs on the PR"))
    s.append(harrow(C1.l, R2.r, (R2.t + R2.b) // 2, 6, "pass → approve"))
    s.append(varrow(R2.x + 145, R2.b, D1.t, 7, "merge → deploy"))
    s.append(varrow(S1.x + 115, S1.b, D1.t, 8, "run-now (API)", side="left"))
    s.append(harrow(D1.r, D2.l, D1.y + 75, 9))
    s.append(harrow(D2.r, D3.l, D2.y + 75, 10))
    seam_x = (T1.r + T2.l) // 2
    s.append(varrow(seam_x, CLOUD[1] + CLOUD[3], DBX[1], 11))
    s.append(harrow(T1.r, T2.l, T1.y + 55, 12))
    # flow 13: dbt Cloud's Run card -> back to the lakebox, routed through the clear margin to the right and below
    # everything (never through another panel) so the label can't land on top of another card's text
    lane_x, bottom_y = W - 10, H - 30
    ret_y = D3.y + D3.h * 0.7
    s.append(f'<path d="M{D3.r},{ret_y} L{lane_x},{ret_y} L{lane_x},{bottom_y} L{L5.x + 150},{bottom_y} L{L5.x + 150},{L5.b}" '
             f'fill="none" stroke="{LAVA}" stroke-width="2.2" stroke-dasharray="6 5" marker-end="url(#tip)"/>')
    s.append(badge(lane_x, bottom_y - 40, 13))
    s.append(f'<text x="{lane_x - 10}" y="{bottom_y - 10}" font-size="9.8" font-weight="600" fill="{NAVY}" text-anchor="end">read results back</text>')
    s.append("</svg>")
    return "".join(s)


FLOWS = [("1", "Convert and scaffold the dbt project (unchanged from a Databricks-job delivery)."),
         ("2", "Build locally into a staging catalog and reconcile against Redshift: exact cross-check, column statistics, "
               "the SHA-256/MD5 hash comparison, and Lakebridge. This gate runs before any code leaves the lakebox."),
         ("3", "Generate the dbt Cloud job definition as code (jobs-as-code YAML or Terraform) inside the project."),
         ("4", "git_pr.py clones the repository, creates or reuses the feature branch, copies in the reconciled project "
               "(keeping the customer's own Jenkinsfile, lint config and anything else listed in repo.keep_from_template), "
               "commits, pushes, and opens the pull request."),
         ("5", "The CI pipeline runs its own checks on the pull request: lint, parse, an incremental build, "
               "the project evaluator."),
         ("6", "A passing pipeline, plus any required reviewers, is the merge gate."),
         ("7", "Merging to the base branch is what dbt Cloud deploys from; nothing is pushed straight to it."),
         ("8", "The scheduler calls the dbt Cloud API to run the job. All of the job's own triggers (webhook, schedule, "
               "on-merge) are off, so nothing runs except when asked."),
         ("9", "The job runs its execute steps in order: dbt deps, then the wave's build."),
         ("10", "Procedures for that wave are deployed and called with dbt run-operation, the same macros a Databricks-job "
               "delivery would run."),
         ("11", "dbt Cloud's own Databricks connection, not a Databricks job, runs every step on a SQL warehouse."),
         ("12", "The warehouse writes Unity Catalog: the same target schemas already proved to match Redshift."),
         ("13", "dbt_cloud_job.py reads run_results.json and manifest.json back from the run, so the report (test pass "
                "rate, failures, timings) looks the same whether dbt ran in a Databricks job or in dbt Cloud.")]

PAGE = """<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Deployment flow · Redshift to dbt Cloud on Databricks</title>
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
.callout {{ background:#FFF3EF; border-left:4px solid var(--lava); border-radius:0 10px 10px 0; padding:14px 18px; margin:18px 0; font-size:14px; line-height:1.5 }}
.callout b {{ color:var(--lava) }}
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
@media (max-width: 1100px) {{ .cols {{ grid-template-columns:1fr }} }}
@media print {{ body {{ background:#fff }} header {{ -webkit-print-color-adjust:exact; print-color-adjust:exact }} }}
</style></head><body>
<header><svg viewBox="0 0 40 40">{logo}</svg><span class="brand">databricks</span><span class="sep"></span><span class="t">Autonomous migration · Deployment flow</span></header>
<main><div class="kicker">When the customer deploys dbt through CI / dbt Cloud</div>
<h1>Redshift to dbt Cloud on Databricks, with no Databricks job in production</h1>
<p class="lede">Some customers don't let a migration tool create the production Databricks job that runs dbt: dbt deploys
through their existing pipeline, from a pull request to a CI check to a dbt Cloud job, and their own scheduler starts it.
The skill's conversion, local build and reconciliation stay exactly the same; only the last two steps change: generate a
dbt Cloud job definition instead of a Databricks job, and open a pull request instead of uploading workspace files.</p>

<div class="callout"><b>No Databricks job runs the dbt project.</b> Databricks jobs are still used during the migration,
for Lakebridge reconcile, but in production dbt Cloud runs the project directly against a Databricks SQL warehouse through
its own connection. The job's own triggers are left off (<code>github_webhook</code>, <code>schedule</code>,
<code>on_merge</code> all <code>false</code>); the customer's scheduler calls the dbt Cloud API to start a run, the same way
it would have called a Databricks job.</p></div>

<section class="disc">
<div class="kicker" style="margin-top:8px">What changes, and what doesn't</div>
<h2 class="dh">Three things move; everything upstream of them is unchanged</h2>
<div class="cols">
<div class="card"><h3>Unchanged</h3>
<p>Discovery, the wave plan, column lineage, conversion (<code>convert_v5.py</code>, <code>dbt_scaffold.py</code>,
<code>dbt_refit.py</code>) and every reconciliation check (<code>reconcile_exact.py</code>,
<code>reconcile_columns.py</code>, <code>reconcile_hash.py</code>, Lakebridge) run exactly as before, against a local build
in a staging catalog. The project is proved correct before any code leaves the lakebox.</p></div>
<div class="card"><h3>New: <code>dbt_cloud_job.py</code></h3>
<ul>
<li><b>generate</b> writes the job definition as code (jobs-as-code YAML, or Terraform's <code>dbtcloud_job</code>) into the
project, one job per wave, with its own triggers turned off.</li>
<li><b>find / trigger / status / artifacts</b> talk to the dbt Cloud API once the job exists, so the skill can still run it
and pull back <code>run_results.json</code> for the report. The API token comes only from the environment.</li></ul></div>
<div class="card"><h3>New: <code>git_pr.py</code></h3>
<ul>
<li>Clones the customer's repository, creates or reuses a feature branch (never the base branch, never a force-push), copies
in the reconciled project, and opens the pull request on Bitbucket Server, Bitbucket Cloud or GitHub.</li>
<li>Files matching <code>repo.keep_from_template</code> (the customer's <code>Jenkinsfile</code>, <code>.sqlfluff</code>,
pre-commit config) are never overwritten; <code>--template</code> seeds a brand-new repository from the customer's template.</li></ul></div>
</div>
</section>

<div class="kicker" style="margin-top:34px">Deployment flow</div>
<div class="frame" style="margin-top:10px">{svg}</div>
<div class="grid"><div class="card"><h2>Numbered flows</h2><ol class="flows">{flows}</ol></div>
<div class="card"><h2>Key facts</h2><dl>
<dt>Config file</dt><dd><code>deploy.yml</code> (copy <code>deploy.yml.example</code>): <code>repo</code>, <code>ci</code>,
<code>scheduler</code>, <code>dbt_cloud</code> sections</dd>
<dt>Generate the job</dt><dd><code>dbt_cloud_job.py generate --project dbt/&lt;name&gt; --wave N</code></dd>
<dt>Open the PR</dt><dd><code>git_pr.py --project dbt/&lt;name&gt; --branch migration/wave-N --title "..."</code></dd>
<dt>Credentials</dt><dd><code>BITBUCKET_TOKEN</code> / <code>GITHUB_TOKEN</code> / <code>DBT_CLOUD_TOKEN</code>, environment only</dd>
<dt>Trigger (test only)</dt><dd><code>dbt_cloud_job.py trigger --job-id N --wait</code></dd>
<dt>Read results</dt><dd><code>dbt_cloud_job.py artifacts --run-id N --path run_results.json</code></dd>
<dt>Databricks job for dbt</dt><dd>none; dbt Cloud's own connection runs the warehouse SQL</dd>
<dt>Still a Databricks job</dt><dd>Lakebridge reconcile (migration-time only)</dd>
</dl></div></div>

<footer><span>Databricks Autonomous Migration Agent · deployment via CI and dbt Cloud</span><span>Logo mark approximated for internal use</span></footer>
</main></body></html>"""

if __name__ == "__main__":
    out = sys.argv[1]
    open(out, "w").write(PAGE.format(logo=LOGO_PATHS, svg=svg(), flows="".join(f"<li><b>{a}</b><span>{e(b)}</span></li>" for a, b in FLOWS)))
    print("wrote", out)
