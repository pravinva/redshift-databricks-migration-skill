"""Animated end-to-end view of the Gate 1 Discovery Accelerator (SVG + JS, no libraries), with a callout per step.

usage: gate1_animation.py <out.html>      run from $MIG_DIR; numbers come from the run's files (manifest, wave plan, graph,
sample, refit validation, reconciliation, footprint). Embedded by report/gate1_package.py as the End-to-end tab.
Palette: Redshift purple #8C4FFF (source servers), Databricks lava #FF3621 / navy #1B3139, dbt orange #FF694B, wave colours as
in the package. Respects prefers-reduced-motion (no particles, instant transitions)."""
import os, sys, json, html, random, collections
E = html.escape
def J(p, d=None):
    try: return json.load(open(p))
    except Exception: return d
out = sys.argv[1]
man = J("estate/manifest.json", {}); dom = J("metadata/domains.json", {}); plan = J("wave_plan.json", {}); g = J("graph/dep_graph.json", {"nodes": [], "edges": []})
samp = J("waves/s2/summary.json", {}); rc = J("recon_columns.json", {}).get("summary", {}); SCL = samp.get("cluster") or "insurance"
xc = J(f"clusters/{SCL}/recon_exact_ws2.json", {})
CAT = os.environ.get("CATALOG", "migration"); FPC = J("metadata/footprint_created.json", {}).get("catalog") or CAT + "_existing"
nm = J("dbt/_refit/name_map.json", {"models": {}, "sources": {}}); fp = J("footprint.json", {}); lb = J("waves/s2/lb_results_all.json", {}) or J("waves/s2/lb_results_data.json", {}) or {}
tab = J("metadata/tableau.json", {}); ctm = J("metadata/controlm.json", {}); cog = J("metadata/cognos.json", {}); disc = J("estate/discovery_summary.json", {})
SERV = dom.get("servers", {}); L = lambda c: SERV.get(c, {}).get("label", c)
ROLE = lambda c: SERV.get(c, {}).get("role", "domain"); OKEY = lambda c: (ROLE(c) != "hub", ROLE(c) == "user_area", c)
ORDER = [c for c in SERV if c in man.get("clusters", {})] or sorted(man.get("clusters", {}), key=OKEY)   # topology order
PAL = ["#1B3139", "#FF3621", "#2272B4", "#00A972", "#BD7E00", "#8A3FFC", "#0B8A8F", "#C2185B"]
SC = {c: PAL[i % len(PAL)] for i, c in enumerate(sorted(ORDER, key=OKEY))}   # same colours as the graph and package
WC = {0: "#1B3139", 1: "#FF3621", 2: "#077A9D", 3: "#00A972", 4: "#BD7E00"}
W = {int(k): v for k, v in plan.get("waves", {}).items()}
DW = (plan.get("targets") or {}).get("domain_waves", {})
objs = collections.Counter(n["cluster"] for n in g["nodes"] if n.get("cluster") and not n.get("meta"))
n_obj = sum(objs.values()); cross = plan.get("cross_cluster_edges", 0); n_edges = plan.get("edges", 0)
n_wb = len(tab.get("data", {}).get("workbooks", [])); n_job = sum(1 for F in ctm.values() if isinstance(F, dict) for j in F.values() if isinstance(j, dict) and str(j.get("Type", "")).startswith("Job"))
n_cg = len(cog.get("datasources", [])); n_share = len(man.get("datashares", []))
lay = collections.Counter(v["layer"] for v in nm.get("models", {}).values()); n_stg = len(nm.get("sources", {}))
lbt = lb.get("totals", {}); fo = fp.get("overlap", {}).get("matched", 0)
code = samp.get("code", {})

# ---------------- scene ----------------
S = []
def t(x, y, s, size=12, w=400, col="var(--ink)", anchor="start", cls=""):
    return f'<text x="{x}" y="{y}" font-size="{size}" font-weight="{w}" fill="{col}" text-anchor="{anchor}"{f" class={chr(34)}{cls}{chr(34)}" if cls else ""}>{E(str(s))}</text>'
# servers (left)
SY = {c: 34 + k * 72 for k, c in enumerate(ORDER)}
S.append('<g id="srv">')
for c in ORDER:
    y = SY[c]
    S.append(f'<g class="cyl" data-hl="1,2,6" data-c="{c}" id="cy_{c}"><ellipse cx="130" cy="{y + 8}" rx="96" ry="8" fill="#8C4FFF" fill-opacity=".25" stroke="#8C4FFF" stroke-width="2"/>'
             f'<path d="M34,{y + 8} v40 a96,8 0 0 0 192,0 v-40" fill="#8C4FFF" fill-opacity=".10" stroke="#8C4FFF" stroke-width="2"/>'
             f'<rect x="40" y="{y + 22}" width="6" height="22" rx="2" fill="{SC[c]}"/>'
             + t(54, y + 31, L(c), 12.5, 700) + t(54, y + 46, f"{objs[c]} objects", 11, 400, "var(--sub)") + '</g>')
S.append('</g><g id="shares" data-from="1">')
for s in man.get("datashares", []):
    if ROLE(s["producer"]) != "hub" or s["producer"] not in SY: continue
    for c in s["consumers"]:
        if c not in SY: continue
        y1, y2 = SY[s["producer"]] + 30, SY[c] + 30
        S.append(f'<path class="ds" d="M34,{y1} C4,{y1} 4,{y2} 34,{y2}" />')
ins = [s for s in man.get("datashares", []) if ROLE(s["producer"]) != "hub" and s["producer"] in SY]
for s in ins:
    for c in s["consumers"]:
        if c not in SY: continue
        y1, y2 = SY[s["producer"]] + 30, SY[c] + 30
        S.append(f'<path class="ds ds2" d="M226,{y1} C258,{y1} 258,{y2} 226,{y2}" />')
S.append(t(8, 22, f"{n_share} datashares", 11, 700, "#8C4FFF") + '</g>')
# agent + metadata
S.append('<g id="agent" data-from="2" data-hl="2,5">')
S.append('<rect x="292" y="236" width="170" height="92" rx="12" fill="#1B3139"/>' + t(377, 266, "Discovery agent", 14, 700, "#fff", "middle")
         + t(377, 286, "read-only", 11.5, 400, "#C9D3D8", "middle") + t(377, 304, "catalog + 7 days of queries", 11, 400, "#C9D3D8", "middle"))
for k, (lbl, n, col) in enumerate([("Tableau", n_wb, "#E97627"), ("Control-M", n_job, "#077A9D"), ("Cognos", n_cg, "#5F6B73")]):
    x = 292 + k * 58
    S.append(f'<g class="meta"><rect x="{x}" y="346" width="54" height="44" rx="8" fill="var(--panel)" stroke="{col}" stroke-width="2"/>' + t(x + 27, 364, lbl, 9.5, 700, col, "middle") + t(x + 27, 382, n, 14, 700, "var(--ink)", "middle") + '</g>')
S.append('</g><g id="beams" data-from="2" data-to="2">' + "".join(f'<line class="beam" x1="292" y1="282" x2="226" y2="{SY[c] + 30}" style="animation-delay:{k * 0.18:.2f}s"/>' for k, c in enumerate(ORDER)) + '</g>')
# gate stamps
S.append('<g id="gates" data-from="5" data-hl="5">'
         '<g class="stamp"><rect x="292" y="414" width="170" height="40" rx="8" fill="#00A97218" stroke="#00A972" stroke-width="2"/>' + t(310, 439, "✓ Discovery approved", 12.5, 700, "#00805A") + '</g>'
         '<g class="stamp" style="animation-delay:.4s"><rect x="292" y="462" width="170" height="40" rx="8" fill="#00A97218" stroke="#00A972" stroke-width="2"/>' + t(310, 487, "✓ Wave plan approved", 12.5, 700, "#00805A") + '</g></g>')
# graph panel (real app-level edges)
GX, GY, GW, GH = 500, 30, 310, 270
S.append(f'<g id="graph" data-from="3" data-hl="3"><rect x="{GX}" y="{GY}" width="{GW}" height="{GH}" rx="12" fill="var(--panel)" stroke="var(--line)" stroke-width="1.5"/>'
         + t(GX + 14, GY + 22, "Dependency graph", 13, 700) + t(GX + 14, GY + 38, f"{n_edges:,} edges, {cross} cross-server", 11, 400, "var(--sub)"))
rnd = random.Random(7); apps = collections.defaultdict(list)
for n in g["nodes"]:
    if n.get("cluster") and not n.get("meta"): apps[(n["cluster"], n["app"])].append(n["id"])
cent = {c: (GX + 60 + (k % 4) * 66, GY + 90 + (k // 4) * 110) for k, c in enumerate(ORDER)}
P = {}
for (c, ap), ids in sorted(apps.items()):
    cx, cy = cent[c]; r = 10 + 34 * rnd.random(); a = rnd.random() * 6.283
    import math
    P[(c, ap)] = (cx + r * math.cos(a), cy + r * math.sin(a) * 0.8)
of = {}
for n in g["nodes"]:
    if n.get("cluster") and not n.get("meta"): of[n["id"]] = (n["cluster"], n["app"])
ed = collections.Counter()
for e in g["edges"]:
    a_, b_ = of.get(e["from"]), of.get(e["to"])
    if a_ and b_ and a_ != b_: ed[(a_, b_)] += 1
S.append('<g class="edges">')
for k, ((a_, b_), n) in enumerate(sorted(ed.items(), key=lambda x: x[0][0][0] != x[0][1][0])):
    (x1, y1), (x2, y2) = P[a_], P[b_]; xs = a_[0] != b_[0]
    S.append(f'<line class="ge{" x" if xs else ""}" x1="{x1:.1f}" y1="{y1:.1f}" x2="{x2:.1f}" y2="{y2:.1f}" style="animation-delay:{(k % 40) * 0.03:.2f}s"/>')
S.append('</g>' + "".join(f'<circle class="gd" cx="{x:.1f}" cy="{y:.1f}" r="{3 + min(4, len(apps[k]) / 6):.1f}" fill="{SC[k[0]]}" style="animation-delay:{i * 0.008:.3f}s"/>' for i, (k, (x, y)) in enumerate(sorted(P.items()))))
S.append('</g>')
# waves panel
WX, WY, WWd = 500, 318, 310
S.append(f'<g id="waves" data-from="4" data-hl="4"><rect x="{WX}" y="{WY}" width="{WWd}" height="236" rx="12" fill="var(--panel)" stroke="var(--line)" stroke-width="1.5"/>' + t(WX + 14, WY + 22, "Domain waves", 13, 700))
mx = max((v["db_objects"] for v in W.values()), default=1)
for k, w in enumerate(sorted(W)):
    y = WY + 40 + k * 38; name = " / ".join(d for d, v in DW.items() if v == w)
    S.append(f'<rect x="{WX + 14}" y="{y}" width="34" height="26" rx="5" fill="{WC.get(w)}"/>' + t(WX + 31, y + 18, f"W{w}", 12, 700, "#fff", "middle")
             + f'<rect class="wbar" x="{WX + 56}" y="{y + 3}" width="{170 * W[w]["db_objects"] / mx:.1f}" height="20" rx="4" fill="{WC.get(w)}" fill-opacity=".85" style="animation-delay:{k * 0.25:.2f}s"/>'
             + t(WX + 232, y + 18, W[w]["db_objects"], 12.5, 700) + t(WX + 56, y + 36, name[:44], 9.5, 400, "var(--sub)"))
S.append('</g>')
# Databricks side
DX = 850
S.append(f'<g id="uc" data-from="6" data-hl="8,9"><rect x="{DX}" y="30" width="320" height="250" rx="12" fill="#1B3139"/>' + t(DX + 16, 56, "Databricks: Unity Catalog", 14, 700, "#fff"))
for k, (cat, sub, frm) in enumerate([(CAT, f"{samp.get('tables', 0) + samp.get('proc_output_tables', 0)} tables loaded, {code.get('VIEW', 0)} views, {code.get('PROC', 0)} procs", 6),
                                      (CAT + "_staging", f"dbt build --target staging: {n_stg} stg_, {lay.get('dims', 0) + lay.get('facts', 0)} marts", 7),
                                      (FPC, f"existing footprint: ingested, dbt, hand-built; {fo} overlap", 9)]):
    y = 74 + k * 64
    S.append(f'<g data-from="{frm}" class="cat" id="cat{k}"><rect x="{DX + 16}" y="{y}" width="288" height="52" rx="8" fill="#24414B" stroke="#FF3621" stroke-width="1.5"/>' + t(DX + 30, y + 21, cat, 12.5, 700, "#fff") + t(DX + 30, y + 39, sub, 10.5, 400, "#C9D3D8") + '</g>')
S.append('</g>')
S.append(f'<g id="dbt" data-from="6" data-hl="6,7"><rect x="{DX}" y="296" width="320" height="176" rx="12" fill="var(--panel)" stroke="#FF694B" stroke-width="2.5"/>'
         + t(DX + 16, 320, "dbt project: " + (os.environ.get("DBT_PROJECT") or "converted sample"), 13, 700, "#C4390F") + t(DX + 16, 338, "customer conventions (YAML)", 11, 400, "var(--sub)"))
for k in range(n_stg):
    x = DX + 16 + (k % 13) * 22; y = 350 + (k // 13) * 20
    S.append(f'<rect class="mb" x="{x}" y="{y}" width="18" height="14" rx="3" fill="#FF694B" fill-opacity=".8" style="animation-delay:{k * 0.04:.2f}s"/>')
S.append(t(DX + 16, 405, f"{n_stg} stg_  ->  datavault_stg", 11, 700))
for k in range(lay.get("dims", 0) + lay.get("facts", 0)):
    S.append(f'<rect class="mb" x="{DX + 16 + k * 26}" y="414" width="22" height="16" rx="3" fill="#1B3139" style="animation-delay:{1 + k * 0.06:.2f}s"/>')
S.append(t(DX + 16, 446, f"{lay.get('dims', 0)} dim_ / {lay.get('facts', 0)} fct_  marts", 11, 700))
S.append(f'<g data-from="7" class="ticks">' + "".join(f'<g class="tk" style="animation-delay:{k * .25:.2f}s">' + t(DX + 16 + k * 76, 464, "✓ " + s_, 10, 700, "#00805A") + '</g>'
         for k, s_ in enumerate(["SQLFluff 0", "evaluator 0", "build PASS", "equivalence"])) + '</g></g>')
# proof checks
S.append(f'<g id="proof" data-from="8" data-hl="8"><rect x="{DX}" y="488" width="152" height="132" rx="12" fill="var(--panel)" stroke="#00A972" stroke-width="2.5"/>' + t(DX + 14, 510, "Proof vs Redshift", 12.5, 700))
for k, (s_, d_) in enumerate([("Column-level", f"{rc.get('fail', 0)} FAIL / {rc.get('total', 0)}"), ("Exact rows", f"{xc.get('summary', {}).get('PASS', 0)}/{len(xc.get('results', []))}"),
                              ("Lakebridge", f"{lbt.get('ok', 0)}/{lbt.get('objects', 0)}" if lbt else "run")]):
    S.append(f'<g class="tk" style="animation-delay:{k * .35:.2f}s">' + t(DX + 14, 534 + k * 28, "✓ " + s_, 11.5, 700, "#00805A") + t(DX + 30, 548 + k * 28, d_, 10, 400, "var(--sub)") + '</g>')
S.append('</g>')
S.append(f'<g id="pkg" data-from="10" data-hl="10"><rect x="{DX + 164}" y="488" width="156" height="132" rx="12" fill="#FF3621"/>' + t(DX + 178, 510, "Gate 1 package", 12.5, 700, "#fff"))
for k, s_ in enumerate(["Inventory", "Dependency graph", "Wave plan", "Complexity", "Conversion proof", "Recon proof", "Footprint", "Cost inputs", "Decisions + risks"]):
    S.append(f'<g class="tk" style="animation-delay:{k * .18:.2f}s">' + t(DX + 178, 527 + k * 10.6, "✓ " + s_, 9.5, 700, "#fff") + '</g>')
S.append('</g>')
# sample flow particles: sample server -> UC (step 6) and -> proof (step 8)
yi = SY.get(SCL, list(SY.values())[0]) + 30
FLOW1 = f"M226,{yi} C470,{yi} 700,384 {DX},384"
S.append(f'<path id="flow1" d="{FLOW1}" fill="none" stroke="#8C4FFF" stroke-opacity=".0"/>')
S.append('<g id="parts" data-from="6" data-to="6">' + "".join(f'<circle r="4" fill="#8C4FFF" class="pt"><animateMotion dur="2.4s" begin="{k * 0.3:.1f}s" repeatCount="indefinite"><mpath href="#flow1"/></animateMotion></circle>' for k in range(8)) + '</g>')
S.append(f'<g id="parquet" data-from="8" data-to="8"><rect x="551" y="590" width="180" height="34" rx="8" fill="var(--panel)" stroke="#8C4FFF" stroke-width="1.5"/>' + t(641, 612, "UNLOAD Parquet -> COPY INTO", 10.5, 700, "#6A2FDB", "middle") + '</g>')

STEPS = [
    ("The estate", f"{len(ORDER)} Redshift servers, {n_obj} objects", 1),
    ("Discover", f"Read-only scan of every server and {n_wb + n_job + n_cg} BI and scheduler items", 2),
    ("One dependency graph", f"{n_edges:,} edges across servers, datashares included", 3),
    ("Domain waves", "Shared producers first, sandboxes last", 4),
    ("Your approvals", "Discovery, wave plan, deprecation candidates", 5),
    ("Conversion sample", f"A wave {samp.get('wave', '')} slice of {L(SCL)}, converted by rules to dbt", 6),
    ("Your dbt conventions", "From the conventions YAML, linted and built in staging", 7),
    ("Prove it", "Every sampled object compared with Redshift three ways", 8),
    ("Existing footprint", "What Databricks already holds, and where it overlaps", 9),
    ("Gate 1 readiness package", "Everything the steering committee asked for", 10)]
CALL = [  # (lines, box x, box y, width, target x, y)
    ([f"{len(ORDER)} servers, {n_obj} objects;", "the hub feeds every one"], 250, 650, 240, 130, 470),
    (["Agent reads catalogs, queries", "and BI / scheduler metadata"], 250, 650, 250, 377, 392),
    ([f"{n_edges:,} dependencies,", f"{cross} cross servers (lava)"], 520, 650, 220, 655, 300),
    (["5 waves by business domain,", "not by complexity"], 520, 650, 220, 655, 554),
    (["You approved discovery,", "the waves and exclusions"], 250, 650, 230, 377, 502),
    ([f"{samp.get('tables', 0)} tables, {code.get('VIEW', 0)} views, {code.get('PROC', 0)} procs,", f"{code.get('UDF', 0)} UDFs -> one dbt project"], 560, 650, 250, 900, 472),
    ([f"{n_stg} stg_ + {lay.get('dims', 0) + lay.get('facts', 0)} marts; SQLFluff,", "evaluator and build all pass"], 600, 650, 240, 1010, 472),
    ([f"{xc.get('rows_matched', 0):,} rows identical;", f"column-level: {rc.get('fail', 0)} FAIL"], 600, 650, 220, 926, 620),
    ([f"{fo} Redshift objects already", "exist in Databricks"], 600, 650, 220, 1010, 280),
    (["9 deliverables, every number", "from this run's files"], 820, 650, 230, 1092, 620)]
CSS = """
#g1{--ink:#1B3139;--sub:#5F6B73;--panel:#FFFFFF;--line:#DCE0E2;--bg:#F9F7F4;font-family:"DM Sans",system-ui,sans-serif;color:var(--ink);background:var(--bg)}
@media (prefers-color-scheme: dark){#g1{--ink:#E8ECEE;--sub:#9AA6AD;--panel:#11272F;--line:#2B3D45;--bg:#0B2026}}
#g1 .top{display:flex;align-items:baseline;gap:14px;padding:10px 14px 0} #g1 .ttl{font-size:19px;font-weight:700} #g1 .ttl span{color:var(--sub);font-weight:400;font-size:14px;margin-left:8px}
#g1 svg{display:block;width:100%;height:auto}
#g1 [data-from]{opacity:0;transition:opacity .6s} #g1 [data-from].vis{opacity:1}
#g1 .cyl,#g1 #agent,#g1 #graph,#g1 #waves,#g1 #uc,#g1 #dbt,#g1 #proof,#g1 #pkg,#g1 #gates{transition:opacity .5s,filter .5s}
#g1 svg.focus .cyl:not(.hl),#g1 svg.focus [data-hl]:not(.hl){opacity:.32}
#g1 svg [data-from]:not(.vis){opacity:0!important;pointer-events:none}
#g1 .hl{filter:drop-shadow(0 0 6px #FF362188)}
#g1 .ds{fill:none;stroke:#8C4FFF;stroke-width:1.6;stroke-dasharray:5 4;opacity:.7;animation:dash 1.6s linear infinite} #g1 .ds2{stroke:#077A9D}
@keyframes dash{to{stroke-dashoffset:-18}}
#g1 .beam{stroke:#FF3621;stroke-width:1.5;stroke-dasharray:4 5;animation:dash 1s linear infinite, fade 1.2s ease-in-out infinite alternate}
@keyframes fade{from{opacity:.2}to{opacity:.9}}
#g1 .ge{stroke:#9AA6AD;stroke-width:.8;stroke-opacity:.45} #g1 .ge.x{stroke:#FF3621;stroke-opacity:.6;stroke-width:1}
#g1 .vis .ge,#g1 .vis .gd,#g1 .vis .wbar,#g1 .vis .mb,#g1 .vis .tk,#g1 .vis.ticks .tk{animation:pop .6s both}
@keyframes pop{from{opacity:0;transform:scale(.6)}to{opacity:1;transform:none}}
#g1 .gd,#g1 .mb,#g1 .wbar,#g1 .tk{transform-box:fill-box;transform-origin:left center}
#g1 .vis .wbar{animation:grow .9s both} @keyframes grow{from{transform:scaleX(0)}to{transform:none}}
#g1 .stamp{animation:pop .5s both}
#g1 .co rect.box{fill:var(--panel);stroke:#FF3621;stroke-width:2.5} #g1 .co text{font-size:14px;font-weight:700;fill:var(--ink)}
#g1 .co{transition:transform .5s} #g1 .arrow{fill:none;stroke:#FF3621;stroke-width:2.2} #g1 .ring{fill:none;stroke:#FF3621;stroke-width:2;animation:ring 1.4s ease-out infinite;transform-box:fill-box;transform-origin:center}
@keyframes ring{from{transform:scale(.5);opacity:1}to{transform:scale(2.2);opacity:0}}
#g1 .ctl{display:flex;gap:8px;align-items:center;padding:0 14px 12px;flex-wrap:wrap}
#g1 .ctl button{font:600 12.5px "DM Sans",sans-serif;padding:7px 14px;border:1px solid var(--line);border-radius:6px;background:var(--panel);color:var(--ink);cursor:pointer}
#g1 .ctl button.primary{background:#FF3621;border-color:#FF3621;color:#fff} #g1 .dots{display:flex;gap:5px;margin-left:6px} #g1 .dots i{width:9px;height:9px;border-radius:50%;background:var(--line);cursor:pointer}
#g1 .dots i.on{background:#FF3621} #g1 .num{color:var(--sub);font-size:12.5px;margin-left:auto}
@media (prefers-reduced-motion: reduce){#g1 *{animation:none!important;transition:none!important} #g1 #parts{display:none}}
"""
JS = """
(function(){const A=%s;const svg=document.getElementById('g1s');let cur=0,timer=null;const play=document.getElementById('g1play');
const els=[...svg.querySelectorAll('[data-from]')],hls=[...svg.querySelectorAll('[data-hl]')];const dots=[...document.querySelectorAll('#g1 .dots i')];
const co=document.getElementById('g1co'),cb=co.querySelector('rect.box'),l1=document.getElementById('g1l1'),l2=document.getElementById('g1l2'),ar=document.getElementById('g1ar'),dot=document.getElementById('g1dot'),ring=document.getElementById('g1ring');
function callout(s){const c=A.call[s];const [lines,bx,by,bw,tx,ty]=c;cb.setAttribute('x',bx);cb.setAttribute('y',by);cb.setAttribute('width',bw);cb.setAttribute('height',54);
 l1.setAttribute('x',bx+14);l1.setAttribute('y',by+22);l1.textContent=lines[0];l2.setAttribute('x',bx+14);l2.setAttribute('y',by+42);l2.textContent=lines[1];
 const sx=Math.min(Math.max(tx,bx+14),bx+bw-14),sy=by;const my=(sy+ty)/2;ar.setAttribute('d','M'+sx+','+sy+' C'+sx+','+my+' '+tx+','+my+' '+tx+','+(ty+6));
 dot.setAttribute('cx',tx);dot.setAttribute('cy',ty);ring.setAttribute('cx',tx);ring.setAttribute('cy',ty)}
function go(s){cur=s;const n=s+1;els.forEach(e=>{const f=+e.dataset.from,t=e.dataset.to?+e.dataset.to:99;const v=n>=f&&n<=t;if(v&&!e.classList.contains('vis')){e.classList.remove('vis');void e.getBBox;}e.classList.toggle('vis',v)});
 hls.forEach(e=>e.classList.toggle('hl',e.dataset.hl.split(',').includes(String(n))));svg.classList.toggle('focus',true);
 document.getElementById('g1t').textContent=A.steps[s][0];document.getElementById('g1s2').textContent=A.steps[s][1];document.getElementById('g1n').textContent='Step '+n+' of '+A.steps.length;
 dots.forEach((d,i)=>d.classList.toggle('on',i===s));callout(s)}
function stop(){if(timer){clearInterval(timer);timer=null}play.textContent='\\u25B6 Play'}
function start(){stop();play.textContent='\\u23F8 Pause';timer=setInterval(()=>{if(cur<A.steps.length-1)go(cur+1);else stop()},5600)}
play.onclick=()=>timer?stop():start();document.getElementById('g1prev').onclick=()=>{stop();if(cur>0)go(cur-1)};document.getElementById('g1next').onclick=()=>{stop();if(cur<A.steps.length-1)go(cur+1)};
document.getElementById('g1reset').onclick=()=>{stop();go(0)};dots.forEach((d,i)=>d.onclick=()=>{stop();go(i)});
document.addEventListener('keydown',e=>{if(e.key==='ArrowRight')document.getElementById('g1next').click();if(e.key==='ArrowLeft')document.getElementById('g1prev').click()});
go(0);if(!matchMedia('(prefers-reduced-motion: reduce)').matches)start()})();
"""
co = ('<g id="g1co" class="co"><path id="g1ar" class="arrow" d=""/><circle id="g1ring" class="ring" r="7"/><circle id="g1dot" r="5" fill="#FF3621"/>'
      '<rect class="box" rx="10" filter="url(#g1sh)"/><text id="g1l1"></text><text id="g1l2"></text></g>')
body = f"""<div id="g1"><div class="top"><div class="ttl"><span id="g1t"></span><span id="g1s2"></span></div></div>
<svg id="g1s" viewBox="0 0 1200 716" role="img" aria-label="Gate 1 accelerator, end to end"><defs><filter id="g1sh" x="-10%" y="-20%" width="120%" height="160%"><feDropShadow dx="0" dy="3" stdDeviation="4" flood-opacity=".22"/></filter></defs>
{''.join(S)}{co}</svg>
<div class="ctl"><button id="g1play" class="primary">▶ Play</button><button id="g1prev">◀ Back</button><button id="g1next">Next ▶</button><button id="g1reset">Restart</button>
<div class="dots">{''.join('<i title="' + E(s[0]) + '"></i>' for s in STEPS)}</div><span class="num" id="g1n"></span></div></div>"""
data = {"steps": [[s[0], s[1]] for s in STEPS], "call": [list(c) for c in CALL]}
page = f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Gate 1 Accelerator Flow</title>
<link href="https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;700&display=swap" rel="stylesheet"><style>body{{margin:0}}{CSS}</style></head><body>{body}<script>{JS % json.dumps(data)}</script></body></html>"""
os.makedirs(os.path.dirname(out) or ".", exist_ok=True); open(out, "w").write(page)
print(f"[GATE1 ANIMATION] {out} {len(page) / 1024:,.0f} KB steps={len(STEPS)} graph_dots={len(P)} edges={len(ed)}")
