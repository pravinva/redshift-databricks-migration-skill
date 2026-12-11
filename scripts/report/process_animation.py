"""Animated end-to-end view of a multi-server Redshift -> dbt on Databricks migration (SVG + JS, no libraries).

build(n) -> {"css", "html", "js"}: fragments scoped under #e2e, embedded as a workbook tab by consolidated.py.
standalone(n, title) -> full HTML page.  n = numbers from the run (see consolidated.py: anim_numbers).

Palette: Databricks lava #FF3621 / navy #1B3139 / oat #F9F7F4, dbt orange #FF694B, Redshift purple --rs #8C4FFF (AWS Analytics icon colour)
for the source servers; --cust (customer accent colour) is defined but unused. Ten stages (three are detail panels: dbt project, dbt build + tests, testing layers); respects
prefers-reduced-motion (no particles, instant transitions).
"""
import json, random

STAGES = [   # (title, subtitle, base scene level 0-7, detail panel, ms on screen)
    ("Three Redshift servers", "The estate today", 0, "", 5200),
    ("Discover", "Read-only catalog scan, 7 days of query history, BI and scheduler metadata", 1, "", 5200),
    ("Map dependencies, plan waves", "One graph across every server, ordered so nothing moves before what it needs", 2, "", 5200),
    ("Convert to dbt", "Playbook rules, no hand edits, every statement compiled with EXPLAIN", 3, "", 5200),
    ("Create the dbt project", "How one Redshift object becomes a dbt model, and what the project contains", 3, "proj", 11000),
    ("Move the data", "UNLOAD to Parquet, COPY INTO Delta in Unity Catalog", 4, "", 5200),
    ("Build with dbt jobs", "The Databricks job runs dbt: each model is built after its parents, then tested", 5, "dag", 11000),
    ("Prove it", "Lakebridge and a row-for-row cross-check against Redshift", 6, "", 5200),
    ("Testing at every layer", "What is checked, when, and what each check proves", 6, "tests", 11000),
    ("Go live", "Reports repointed, jobs replaced, tests signed off, the customer's CI/CD runs the project", 7, "", 6000),
]

CALLOUTS = [   # (two short lines, box x, box y, box width, arrow target x, y); y 642+ is the callout strip under the scene
    (["3 Redshift servers", "1,233 objects to move"], 226, 250, 200, 192, 300),
    (["Agent scans each catalog", "and 7 days of queries, read-only"], 440, 250, 240, 420, 300),
    (["Dependencies set the order:", "3 waves, unused objects retired"], 590, 196, 250, 548, 300),
    (["Rules convert every object;", "EXPLAIN checks it compiles"], 745, 642, 250, 870, 462),
    (["Each object becomes one", "model file in this project"], 14, 642, 204, 250, 340),
    (["Redshift writes Parquet to S3,", "Delta loads it from there"], 300, 642, 260, 600, 590),
    (["Each model builds after its", "parents, then its tests run"], 14, 642, 204, 266, 300),
    (["Every object compared", "with Redshift, row by row"], 760, 642, 250, 1000, 472),
    (["10 checks: before, during", "and after the build"], 14, 642, 204, 252, 300),
    (["the customer's CI/CD now", "runs the dbt project"], 560, 642, 240, 700, 530),
]

CSS = r"""
#e2e{--lava:#FF3621;--navy:#1B3139;--oat:#F9F7F4;--dbt:#FF694B;--rs:#8C4FFF;--cust:#00A19A;--w1:#FF3621;--w2:#077A9D;--w3:#00A972;--grey:#9AA6AD;
 --ink:#1B3139;--sub:#5F6B73;--panel:#FFFFFF;--line:#DCE0E2;--uc:#1B3139;--ucfill:#24414B;font-family:"DM Sans",system-ui,sans-serif;color:var(--ink)}
@media (prefers-color-scheme: dark){:root:not([data-theme="light"]) #e2e{--ink:#E8ECEE;--sub:#9AA6AD;--panel:#11272F;--line:#2B3D45;--uc:#0B1B21;--ucfill:#1D3640}}
:root[data-theme="dark"] #e2e{--ink:#E8ECEE;--sub:#9AA6AD;--panel:#11272F;--line:#2B3D45;--uc:#0B1B21;--ucfill:#1D3640}
#e2e .stage{background:var(--panel);border:1px solid var(--line);border-radius:12px;overflow:hidden}
#e2e .top{display:flex;justify-content:space-between;align-items:flex-end;gap:16px;padding:16px 20px 4px;flex-wrap:wrap}
#e2e .ttl{min-width:0} #e2e .ttl small{display:block;color:var(--lava);font-weight:700;font-size:12px;letter-spacing:.08em;text-transform:uppercase}
#e2e .ttl b{display:block;font-size:24px;line-height:1.2} #e2e .ttl span{color:var(--sub);font-size:13px}
#e2e .big{text-align:right} #e2e .big b{display:block;font-size:34px;line-height:1;font-variant-numeric:tabular-nums;color:var(--lava)}
#e2e .big span{color:var(--sub);font-size:13px}
#e2e svg{display:block;width:100%;height:auto}
#e2e svg text{font-family:"DM Sans",system-ui,sans-serif;fill:var(--ink)}
#e2e .bar{display:flex;align-items:center;gap:10px;padding:10px 20px 16px;flex-wrap:wrap}
#e2e .bar button.pp{font:600 13px "DM Sans",sans-serif;border:0;border-radius:6px;background:var(--lava);color:#fff;padding:8px 14px;cursor:pointer;min-width:92px}
#e2e .dots{display:flex;gap:6px;flex:1;min-width:240px}
#e2e .dots button{flex:1;height:8px;border:0;border-radius:4px;background:var(--line);cursor:pointer;padding:0;position:relative}
#e2e .dots button.done{background:var(--navy)} #e2e .dots button.cur{background:var(--lava)}
:root[data-theme="dark"] #e2e .dots button.done{background:#5F6B73}
#e2e .legend{display:flex;gap:14px;flex-wrap:wrap;color:var(--sub);font-size:12px;padding:0 20px 14px}
#e2e .legend i{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:5px;vertical-align:-1px}
#e2e .a{opacity:0;transition:opacity .8s ease, transform .8s ease}
#e2e .draw{stroke-dasharray:var(--len,600);stroke-dashoffset:var(--len,600);transition:stroke-dashoffset 1.6s ease}
#e2e .pop{transform-box:fill-box;transform-origin:center;transform:scale(.3)}
#e2e .gone{opacity:0!important}
__REACH__
#e2e .hub-ring{transform-box:fill-box;transform-origin:center;animation:e2epulse 2.4s ease-out infinite;opacity:0}
#e2e.r2 .hub-ring{opacity:1}
@keyframes e2epulse{0%{transform:scale(.8);opacity:.7}100%{transform:scale(1.6);opacity:0}}
#e2e .beam{stroke-dasharray:6 8;animation:e2edash 1s linear infinite}
@keyframes e2edash{to{stroke-dashoffset:-28}}
#e2e .node{transition:transform 1.4s cubic-bezier(.6,.05,.3,1), fill .8s, opacity .8s}
#e2e .cell{transition:fill .5s}
#e2e .chip{transition:opacity .2s}
#e2e .ov{opacity:0;transition:opacity .6s;pointer-events:none}
#e2e[data-ov="proj"] .ov-proj,#e2e[data-ov="dag"] .ov-dag,#e2e[data-ov="tests"] .ov-tests{opacity:1}
#e2e .ov [data-d]{transition:opacity .45s}
#e2e .co{transition:transform .7s cubic-bezier(.4,.1,.2,1),opacity .4s} #e2e .co-arrow{transition:d .7s cubic-bezier(.4,.1,.2,1)}
#e2e .co-ring{transform-box:fill-box;transform-origin:center;animation:e2eping 1.8s ease-out infinite}
@keyframes e2eping{0%{transform:scale(.6);opacity:.9}100%{transform:scale(2.2);opacity:0}}
#e2e .top .ttl span{display:none}
#e2e svg text.mono{font-family:"DM Mono",ui-monospace,monospace}
@media (prefers-reduced-motion: reduce){#e2e *{transition:none!important;animation:none!important}}
"""

def _reach_css():
    out = []
    for i in range(1, 9):
        out.append(f"#e2e.r{i} .a{i}{{opacity:1}} #e2e.r{i} .a{i}.pop{{transform:scale(1)}} #e2e.r{i} .draw.a{i}{{stroke-dashoffset:0}}")
        out.append(f"#e2e.r{i} .h{i}{{opacity:0!important}}")
    return "\n".join(out)

def _cyl(x, y, w, h, label, sub, cls):
    rx, ry = w / 2, 12
    return (f'<g class="a a1 pop {cls}">'
            f'<path d="M{x},{y + ry} v{h} a{rx},{ry} 0 0 0 {w},0 v-{h}" fill="var(--rs)" opacity=".18"/>'
            f'<path d="M{x},{y + ry} v{h} a{rx},{ry} 0 0 0 {w},0 v-{h}" fill="none" stroke="var(--rs)" stroke-width="2.5"/>'
            f'<ellipse cx="{x + rx}" cy="{y + ry}" rx="{rx}" ry="{ry}" fill="var(--rs)"/>'
            f'<path d="M{x},{y + ry + h / 2} a{rx},{ry} 0 0 0 {w},0" fill="none" stroke="var(--rs)" stroke-width="1.5" opacity=".6"/>'
            f'<text x="{x + rx}" y="{y + ry + h / 2 - 4}" text-anchor="middle" font-size="15" font-weight="700">{label}</text>'
            f'<text x="{x + rx}" y="{y + ry + h / 2 + 22}" text-anchor="middle" font-size="12.5" style="fill:var(--sub)">{sub}</text></g>')

def _pill(x, y, w, label, color, cls, sub=""):
    return (f'<g class="{cls}"><rect x="{x}" y="{y}" width="{w}" height="34" rx="17" fill="var(--panel)" stroke="{color}" stroke-width="2"/>'
            f'<circle cx="{x + 17}" cy="{y + 17}" r="6" fill="{color}"/>'
            f'<text x="{x + 30}" y="{y + 22}" font-size="13" font-weight="700">{label}<tspan font-weight="400" style="fill:var(--sub)"> {sub}</tspan></text></g>')

def build(n):
    rnd = random.Random(7)
    S = n["servers"]                           # [(name, objects)]
    ys = [150, 300, 450]
    svg = ['<svg viewBox="0 0 1200 700" role="img" aria-label="Animated migration from three Redshift servers to dbt on Databricks">',
           '<defs><marker id="e2earr" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">'
           '<path d="M0,0 L10,5 L0,10 z" fill="var(--lava)"/></marker>'
           '<filter id="e2eshadow" x="-10%" y="-20%" width="120%" height="150%"><feDropShadow dx="0" dy="3" stdDeviation="4" flood-color="#1B3139" flood-opacity=".22"/></filter><filter id="e2eglow"><feGaussianBlur stdDeviation="3" result="b"/><feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge></filter></defs>']
    # --- column captions
    for x, t, c in [(135, "REDSHIFT", "var(--rs)"), (360, "AGENT (LAKEBOX)", "var(--navy)"), (615, "DEPENDENCY GRAPH", "var(--sub)"), (870, "dbt", "var(--dbt)"), (1070, "DATABRICKS", "var(--lava)")]:
        svg.append(f'<text class="a a1" x="{x}" y="96" text-anchor="middle" font-size="11.5" font-weight="700" letter-spacing="1.5" style="fill:{c}">{t}</text>')
    # --- BI / scheduler pills (top) and their old connections to Redshift
    pills = [(40, "Tableau", "#E97627", n["tableau"]), (220, "Control-M", "#0F6CBD", n["controlm"]), (400, "Cognos", "#5F6B73", n["cognos"])]
    for x, lab, col, cnt in pills:
        svg.append(_pill(x, 22, 160, lab, col, "a a1", f"{cnt}"))
    svg.append('<path class="a a2 h8 beam" d="M120,56 C120,90 110,110 110,150" fill="none" stroke="#E97627" stroke-width="2"/>')
    svg.append('<path class="a a2 h8 beam" d="M300,56 C300,100 180,110 170,150" fill="none" stroke="#0F6CBD" stroke-width="2"/>')
    # --- servers
    for (name, cnt), y in zip(S, ys):
        svg.append(_cyl(80, y - 40, 110, 70, name, f"{cnt:,} objects", ""))
    # --- agent hub
    svg.append('<g class="a a2 pop"><circle class="hub-ring" cx="360" cy="300" r="52" fill="none" stroke="var(--lava)" stroke-width="3"/>'
               '<rect x="300" y="240" width="120" height="120" rx="22" fill="var(--navy)"/>'
               '<path d="M335,318 l25,-15 25,15 M335,303 l25,-15 25,15 M335,288 l25,-15 25,15" fill="none" stroke="var(--lava)" stroke-width="5" stroke-linejoin="round"/>'
               '<text x="360" y="345" text-anchor="middle" font-size="12" font-weight="700" style="fill:#fff">Agent</text></g>')
    for y in ys:
        svg.append(f'<path class="a a2 h3 beam" d="M192,{y} C260,{y} 260,300 298,300" fill="none" stroke="var(--rs)" stroke-width="2.5"/>')
    svg.append('<path class="a a2 h3 beam" d="M480,56 C480,160 420,200 400,240" fill="none" stroke="#5F6B73" stroke-width="2"/>')
    # --- dependency graph nodes (positions set by JS)
    svg.append('<g id="e2eedges" class="a a3 h4"></g><g id="e2enodes"></g>')
    for i, (lab, col) in enumerate([("Wave 1", "var(--w1)"), ("Wave 2", "var(--w2)"), ("Wave 3", "var(--w3)"), ("Retire", "var(--grey)")]):
        svg.append(f'<text class="a wl" x="{510 + i * 72}" y="470" text-anchor="middle" font-size="12" font-weight="700" style="fill:{col}">{lab}</text>')
        svg.append(f'<text class="a wl" x="{510 + i * 72}" y="488" text-anchor="middle" font-size="12" style="fill:var(--sub)">{n["waves"][i]:,}</text>')
    # --- dbt project block
    svg.append('<g class="a a4 pop"><rect x="800" y="140" width="140" height="320" rx="14" fill="var(--panel)" stroke="var(--dbt)" stroke-width="3"/>'
               '<rect x="800" y="140" width="140" height="44" rx="14" fill="var(--dbt)"/><rect x="800" y="168" width="140" height="16" fill="var(--dbt)"/>'
               '<text x="870" y="169" text-anchor="middle" font-size="18" font-weight="700" style="fill:#fff">dbt project</text>')
    rf = n.get("refit")
    bars = [("stage", rf["stage"]), ("bre", rf["bre"]), ("marts", rf["marts"])] if rf else [("staging", n["dbt_views"]), ("marts", n["dbt_tables"])]
    for j, (lab, cnt) in enumerate(bars):
        y = 205 + j * (45 if rf else 70)
        svg.append(f'<text x="818" y="{y}" font-size="12.5" font-weight="700">{lab}</text><text x="922" y="{y}" text-anchor="end" font-size="12.5" style="fill:var(--sub)" class="cnt" data-to="{cnt}">0</text>'
                   f'<rect x="818" y="{y + 10}" width="104" height="12" rx="6" fill="var(--line)"/><rect class="fillbar" x="818" y="{y + 10}" width="0" height="12" rx="6" fill="var(--dbt)" data-w="104"/>')
    svg.append('<g id="e2erules"></g>'
               '<g class="a ex"><circle cx="870" cy="415" r="22" fill="var(--w3)"/><path d="M859,415 l8,8 14,-16" fill="none" stroke="#fff" stroke-width="4" stroke-linecap="round" stroke-linejoin="round"/>'
               '<text x="870" y="452" text-anchor="middle" font-size="11.5" font-weight="700">EXPLAIN</text></g></g>')
    # --- Unity Catalog panel
    svg.append('<g class="a a4 pop"><rect x="980" y="110" width="180" height="360" rx="16" fill="var(--uc)"/>'
               '<path d="M1006,142 l14,-8 14,8 M1006,152 l14,-8 14,8" fill="none" stroke="var(--lava)" stroke-width="3.5" stroke-linejoin="round"/>'
               '<text x="1044" y="150" font-size="14" font-weight="700" style="fill:#fff">Unity Catalog</text>')
    k = 0
    for r in range(9):
        for c in range(6):
            svg.append(f'<rect class="cell" data-i="{k}" x="{998 + c * 26}" y="{172 + r * 26}" width="20" height="20" rx="4" fill="var(--ucfill)"/>'); k += 1
    svg.append('<g class="a jobs">' + "".join(
        f'<rect x="{998 + i * 52}" y="414" width="44" height="22" rx="11" fill="var(--dbt)"/><text x="{1020 + i * 52}" y="429" text-anchor="middle" font-size="11" font-weight="700" style="fill:#fff">W{i + 1}</text>'
        for i in range(3)) + '<text x="1070" y="456" text-anchor="middle" font-size="11.5" style="fill:#C9D3D8">Databricks jobs</text></g></g>')
    # --- data pipeline (bottom) Redshift -> S3 -> UC
    svg.append('<path id="e2epipe" class="a a5 draw" style="--len:1400" d="M135,495 V560 H620 H1070 V472" fill="none" stroke="var(--line)" stroke-width="10" stroke-linecap="round" stroke-linejoin="round"/>')
    svg.append('<g class="a a5 h8 pop"><path d="M592,536 h56 l-7,48 h-42 z" fill="var(--panel)" stroke="var(--sub)" stroke-width="2.5"/><ellipse cx="620" cy="536" rx="28" ry="7" fill="var(--panel)" stroke="var(--sub)" stroke-width="2.5"/>'
               '<text x="620" y="610" text-anchor="middle" font-size="12" font-weight="700">S3 · Parquet</text></g>')
    svg.append('<text class="a a5 h8" x="380" y="548" text-anchor="middle" font-size="12" style="fill:var(--sub)">UNLOAD to Parquet files</text>')
    svg.append('<text class="a a5 h8" x="620" y="626" text-anchor="middle" font-size="10.5" style="fill:var(--sub)">transit only: one prefix per server</text>')
    svg.append('<text class="a a5 h8" x="900" y="548" text-anchor="middle" font-size="12" style="fill:var(--sub)">COPY INTO Delta</text>')
    if n.get("refit"):                           # step 8: the customer's orchestration chain
        chain = [("Pull request", "#0052CC"), ("CI", "#D24939"), ("dbt Cloud job", "#FF694B"), ("Databricks", "#FF3621")]
        g = ['<g class="a a8 pop">']
        for i, (t, c) in enumerate(chain):
            x = 300 + i * 150
            g.append(f'<rect x="{x}" y="500" width="126" height="28" rx="14" fill="{c}"/><text x="{x + 63}" y="519" text-anchor="middle" font-size="12" font-weight="700" style="fill:#fff">{t}</text>')
            if i < 3: g.append(f'<path d="M{x + 128},514 h18" stroke="var(--sub)" stroke-width="2" marker-end="url(#e2earr)"/>')
        g.append('<text x="600" y="545" text-anchor="middle" font-size="11.5" style="fill:var(--sub)">Control-M schedules the dbt Cloud job</text></g>')
        svg.append("".join(g))
    svg.append('<g id="e2eparts"></g>')
    # --- proof: compare links and ticks
    for y in ys:
        svg.append(f'<path class="a a7 h8 beam" d="M192,{y - 10} C500,{y - 120} 800,{y - 140} 980,{y + 0}" fill="none" stroke="var(--w3)" stroke-width="2" opacity=".9"/>')
    tick = lambda cx, cy, cls: (f'<g class="a {cls} pop"><circle cx="{cx}" cy="{cy}" r="16" fill="var(--w3)" filter="url(#e2eglow)"/>'
                                f'<path d="M{cx - 7},{cy} l5,5 10,-11" fill="none" stroke="#fff" stroke-width="3.5" stroke-linecap="round" stroke-linejoin="round"/></g>')
    for y in ys: svg.append(tick(196, y - 32, "a7"))
    svg.append(tick(1000, 118, "a7"))
    # --- go live: Tableau and Control-M repointed to Databricks
    svg.append('<path class="a a8 draw" style="--len:1100" d="M120,22 C120,0 1135,0 1135,108" fill="none" stroke="#E97627" stroke-width="3" marker-end="url(#e2earr)"/>')
    svg.append('<path class="a a8 draw" style="--len:900" d="M300,22 C300,8 1150,8 1150,108" fill="none" stroke="#0F6CBD" stroke-width="3" marker-end="url(#e2earr)"/>')
    svg.append('<g class="a a8 pop"><rect x="20" y="575" width="230" height="52" rx="12" fill="var(--navy)"/>'
               f'<text x="135" y="598" text-anchor="middle" font-size="14" font-weight="700" style="fill:#fff">{n["pass"]} tests pass · 0 fail</text>'
               f'<text x="135" y="616" text-anchor="middle" font-size="11.5" style="fill:#C9D3D8">{n["tab_ready"]}/{n["tab_total"]} Tableau workbooks ready</text></g>')
    svg.append('<g class="a a8 pop"><rect x="950" y="575" width="230" height="52" rx="12" fill="var(--lava)"/>'
               f'<text x="1065" y="598" text-anchor="middle" font-size="14" font-weight="700" style="fill:#fff">${n["cost"]:,.0f} run cost</text>'
               f'<text x="1065" y="616" text-anchor="middle" font-size="11.5" style="fill:#fff">{n["elapsed"]} end to end</text></g>')
    svg += _overlays(n)
    svg.append('<g id="e2eco-arrow-g"><path id="e2eco-arrow" class="co-arrow" d="M0,0" fill="none" stroke="var(--lava)" stroke-width="2.5" marker-end="url(#e2earr)"/>'
               '<circle id="e2eco-dot" r="5" fill="var(--lava)"/><circle id="e2eco-ring" class="co-ring" r="6" fill="none" stroke="var(--lava)" stroke-width="2"/></g>'
               '<g id="e2eco" class="co"><rect id="e2eco-box" x="0" y="0" width="220" height="52" rx="12" fill="var(--panel)" stroke="var(--lava)" stroke-width="2.5" filter="url(#e2eshadow)"/>'
               '<text id="e2eco-1" x="14" y="22" font-size="14" font-weight="700"></text><text id="e2eco-2" x="14" y="41" font-size="13" style="fill:var(--sub)"></text></g>')
    svg.append("</svg>")

    html = ('<div id="e2e"><div class="stage"><div class="top"><div class="ttl"><small id="e2en">Step 1 of 8</small><b id="e2et"></b><span id="e2es"></span></div>'
            '<div class="big"><b id="e2eb">&nbsp;</b><span id="e2ec">&nbsp;</span></div></div>' + "".join(svg) +
            '<div class="bar"><button class="pp" id="e2epp" type="button">&#9654; Play</button><div class="dots" id="e2ed">' +
            "".join(f'<button type="button" aria-label="Step {i + 1}: {t[0]}" title="{t[0]}"></button>' for i, t in enumerate(STAGES)) +
            '</div></div><div class="legend"><span><i style="background:var(--rs)"></i>Redshift (source)</span><span><i style="background:var(--navy)"></i>Agent</span>'
            '<span><i style="background:var(--dbt)"></i>dbt</span><span><i style="background:var(--lava)"></i>Databricks</span>'
            '<span><i style="background:var(--w1)"></i>Wave 1</span><span><i style="background:var(--w2)"></i>Wave 2</span><span><i style="background:var(--w3)"></i>Wave 3 / verified</span>'
            '<span><i style="background:var(--grey)"></i>Retire</span></div></div></div>')

    big = [(f'{n["objects"]:,}', "objects on 3 servers"),
           (f'{n["objects"]:,}', f'objects found · {n["bi_items"]} BI and job items · 7 days of query history'),
           (" / ".join(f"{w:,}" for w in n["waves"][:3]), f'objects per wave · {n["waves"][3]} retired (unused)'),
           ((f'{n["refit"]["stage"] + n["refit"]["bre"] + n["refit"]["marts"]:,}', f'dbt models, customer conventions (stg_ · bre_ · dim_/fct_) · EXPLAIN {n["explain_ok"]:,}/{n["explain_ok"]:,}')
            if n.get("refit") else (f'{n["models"]}', f'dbt models · 0 hand edits · EXPLAIN {n["explain_ok"]:,}/{n["explain_ok"]:,}')),
           (f'{n["models_total"]:,}', f'models in one dbt project · {n["sources"]:,} sources · {n["checks"]["dbt_tests"]:,} tests in YAML · created in Phase 3'),
           (f'{n["tables"]:,}', f'tables · {n["rows_src"] / 1e6:.2f} M rows loaded to Delta'),
           (f'{n["checks"]["dbt_tests"]:,}', f'dbt tests run inside dbt build · {n["models_total"]:,} models · 0 failures'),
           (f'{n["rows_match"]:,}', f'rows identical · {n["lb_ok"]:,}/{n["lb_ok"]:,} objects reconciled'),
           ("10", "layers of checks · from SQL style to row-for-row proof · 0 open failures"),
           (f'{n["pass"]}', f'tests pass · ${n["cost"]:,.0f} · {n["elapsed"]}')]
    assert len(big) == len(STAGES)
    assert len(CALLOUTS) == len(STAGES)
    js_data = {"stages": [{"t": t, "s": s, "l": lv, "o": ov, "d": ms, "b": b, "c": c, "co": co} for (t, s, lv, ov, ms), (b, c), co in zip(STAGES, big, CALLOUTS)],
               "nodes": _nodes(rnd, n["waves"]), "edges": None}
    js = "(()=>{const A=" + json.dumps(js_data) + ";" + JS + "})();"
    return {"css": CSS.replace("__REACH__", _reach_css()), "html": html, "js": js}

def _t(x, y, txt, size=12, w=400, col="var(--ink)", mono=False, anchor="start", d=None):
    import html as _h
    return (f'<text x="{x}" y="{y}" font-size="{size}" font-weight="{w}" text-anchor="{anchor}"' + (' class="mono"' if mono else "")
            + f' style="fill:{col}"' + (f' data-d="{d}"' if d is not None else "") + f'>{_h.escape(str(txt))}</text>')

def _overlays(n):
    """Detail panels drawn over the centre of the scene (servers and Unity Catalog stay visible)."""
    c = n["checks"]; X, Y, Wd, Ht = 226, 106, 740, 524
    frame = lambda key, title: [f'<g class="ov ov-{key}"><rect x="{X}" y="{Y}" width="{Wd}" height="{Ht}" rx="16" fill="var(--panel)" stroke="var(--dbt)" stroke-width="2.5"/>',
                                _t(X + 20, Y + 28, title, 12, 700, "var(--dbt)")]
    out = []
    # ---------- 1. create the dbt project
    g = frame("proj", "INSIDE THE dbt PROJECT")
    boxes = [(246, "var(--rs)", "1  Redshift view (as stored)", ["CREATE VIEW a_pica.claim_clean_v", "SELECT NVL(parent_id, -1),", "  DATEADD(day, 30, event_date),", "  DECODE(status_cd, 1, 'New', ..)", "FROM a_pica.src_cc_claim t"], 0),
             (494, "var(--navy)", "2  Converted SQL (playbook rules)", ["coalesce(parent_id, -1),", "date_add(day, 30, event_date),", "case when status_cd = 1 ...", "-- rules R1-R23, no hand edits", "-- EXPLAIN: compiles on Databricks"], 1200),
             (742, "var(--dbt)", "3  dbt model (a .sql file)", ["{{ config(materialized='view') }}", "with claim as (", "  select * from", "  {{ ref('stg_pica__src_cc_claim') }}", "), final as ( converted SQL )", "select * from final"], 2400)]
    for x, colr, head, lines, d in boxes:
        g.append(f'<g data-d="{d}"><rect x="{x}" y="146" width="212" height="150" rx="10" fill="var(--panel)" stroke="{colr}" stroke-width="2"/>'
                 f'<rect x="{x}" y="146" width="212" height="24" rx="10" fill="{colr}"/><rect x="{x}" y="160" width="212" height="10" fill="{colr}"/>'
                 + _t(x + 10, 162, head, 10.5, 700, "#fff") + "".join(_t(x + 10, 188 + j * 18, l, 9, 400, "var(--ink)", True) for j, l in enumerate(lines)) + "</g>")
    for x, lab, d in [(461, "rules", 900), (709, "scaffold", 2100)]:
        g.append(f'<g data-d="{d}"><path d="M{x},236 h28" stroke="var(--lava)" stroke-width="2.5" marker-end="url(#e2earr)"/>' + _t(x + 15, 226, lab, 9, 700, "var(--sub)", anchor="middle") + "</g>")
    tree = [("dbt-claims-migration/", "the repository", ""),
            ("  dbt_project.yml", "schemas per layer, vars, on-run hooks", ""),
            ("  packages.yml", "dbt_utils, expectations, elementary, evaluator", ""),
            ("  models/sources/<domain>/", "loaded base tables (read only)", f'{n["sources"]:,}'),
            ("  models/stage/<domain>/stg_*", "one view per source table", f'{n["refit"]["stage"]:,}' if n.get("refit") else ""),
            ("  models/<domain>/bre/bre_*", "single-table views / CTAS", f'{n["refit"]["bre"]:,}' if n.get("refit") else ""),
            ("  models/marts/dims | facts", "joins: fct_ aggregate, dim_ otherwise", f'{n["refit"]["marts"]:,}' if n.get("refit") else ""),
            ("  models/**/_<model>.yml", "description + key tests per model", f'{c["dbt_tests"]:,}'),
            ("  macros/procedures, udfs", "procedures, CALL harness, UDF", "6")]
    g.append(_t(246, 330, "WHAT THE PROJECT CONTAINS", 10.5, 700, "var(--sub)", d=3400))
    for j, (f, why, cnt) in enumerate(tree):
        y = 352 + j * 27; d = 3600 + j * 420
        g.append(f'<g data-d="{d}"><rect x="246" y="{y - 15}" width="470" height="22" rx="5" fill="var(--dbt)" fill-opacity="{0.16 if j else 0.3}"/>'
                 + _t(254, y, f, 10, 700 if j == 0 else 500, "var(--ink)", True) + _t(478, y, why, 9.4, 400, "var(--sub)")
                 + (_t(708, y, cnt, 11, 700, "var(--dbt)", anchor="end") if cnt else "") + "</g>")
    steps = [("1", "Phase 3, per wave", ["convert_v5 converts the SQL,", "dbt_scaffold writes the project"]),
             ("2", "After the load", ["EXPLAIN compiles every", "statement on the warehouse"]),
             ("3", "Refit", ["customer layers and names,", "import CTEs, SQLFluff"]),
             ("4", "Deploy", ["workspace files; the", "Databricks job runs dbt"])]
    g.append(_t(736, 330, "WHEN IT IS CREATED", 10.5, 700, "var(--sub)", d=3400))
    for j, (num_, head, txt) in enumerate(steps):
        y = 352 + j * 62; d = 4200 + j * 900
        g.append(f'<g data-d="{d}"><circle cx="748" cy="{y - 4}" r="11" fill="var(--dbt)"/>' + _t(748, y, num_, 11, 700, "#fff", anchor="middle")
                 + _t(766, y - 2, head, 11, 700) + "".join(_t(766, y + 15 + k * 14, ln, 9.4, 400, "var(--sub)") for k, ln in enumerate(txt)) + "</g>")
    out += g + ["</g>"]
    # ---------- 2. dbt build: job steps + DAG with tests
    g = frame("dag", "INSIDE THE DATABRICKS dbt JOB")
    job = ["dbt deps", "dbt parse", "dbt build", "deploy procedures", "CALL harness"]
    for j, t in enumerate(job):
        x = 246 + j * 142; d = j * 350
        g.append(f'<g data-d="{d}"><rect x="{x}" y="146" width="128" height="30" rx="15" fill="var(--dbt)"/>' + _t(x + 64, 166, f"{j + 1}  {t}", 11, 700, "#fff", anchor="middle") + "</g>")
        if j < 4: g.append(f'<path data-d="{d}" d="M{x + 129},161 h11" stroke="var(--sub)" stroke-width="2"/>')
    colsx = [(250, "Sources", "var(--rs)", n["sources"]), (430, "Stage stg_", "#00A19A", n["refit"]["stage"] if n.get("refit") else n["dbt_views"]),
             (610, "BRE bre_", "#BD7E00", n["refit"]["bre"] if n.get("refit") else 0), (790, "Marts dim_ / fct_", "#00A972", n["refit"]["marts"] if n.get("refit") else n["dbt_tables"])]
    names = [["src_cc_claim", "ccr_cc_policy", "dim_contact", "fct_claim_txn", "int_pic_hist", "rpt_motor"],
             ["stg_pica__src_cc_claim", "stg_pica__ccr_cc_policy", "stg_pica__dim_contact", "stg_pica__fct_claim_txn", "stg_pica__int_pic_hist", "stg_pica__rpt_motor"],
             ["bre_pica__claim_clean_v", "bre_pica__policy_dates_v", "bre_pica__hist_text_v", "bre_pica__txn_summary"],
             ["fct_pica__claim_summary", "dim_pica__contact", "fct_pica__motor_dates_v"]]
    pos = {}
    for ci, (x, head, colr, cnt) in enumerate(colsx):
        g.append(_t(x, 206, head, 11.5, 700, colr, d=1000) + _t(x + 160, 206, f"{cnt:,}", 11.5, 700, colr, anchor="end", d=1000))
        for ri, nm in enumerate(names[ci]):
            y = 222 + ri * 42; pos[(ci, ri)] = (x, y)
            g.append(f'<rect x="{x}" y="{y}" width="160" height="26" rx="6" fill="var(--panel)" stroke="{colr}" stroke-width="1.5" stroke-dasharray="4 3"/>')
            built = 1300 + ci * 1500 + ri * 120
            g.append(f'<g data-d="{built}"><rect x="{x}" y="{y}" width="160" height="26" rx="6" fill="{colr}" fill-opacity=".18" stroke="{colr}" stroke-width="2"/></g>')
            g.append(_t(x + 8, y + 17, nm if len(nm) <= 24 else nm[:23] + "…", 9.4, 500, "var(--ink)", True))
            if ci:                                   # tests run right after the model is built
                for ti, tl in enumerate(["u", "nn"] if ci < 3 or ri else ["key"]):
                    tx = x + 132 - ti * 22 if ci < 3 or ri else x + 118
                    g.append(f'<g data-d="{built + 450}"><rect x="{tx}" y="{y + 28}" width="{20 if tl != "key" else 36}" height="12" rx="6" fill="var(--w3)"/>'
                             + _t(tx + (10 if tl != "key" else 18), y + 37, tl, 8, 700, "#fff", anchor="middle") + "</g>")
    edges = [((0, k), (1, k)) for k in range(6)] + [((1, 0), (2, 0)), ((1, 1), (2, 1)), ((1, 4), (2, 2)), ((1, 3), (2, 3)), ((1, 0), (3, 0)), ((1, 1), (3, 0)), ((1, 2), (3, 1)), ((1, 5), (3, 2))]
    for (a, b) in edges:
        (x1, y1), (x2, y2) = pos[a], pos[b]
        g.insert(3, f'<path data-d="{1000}" d="M{x1 + 160},{y1 + 13} C{x1 + 175},{y1 + 13} {x2 - 15},{y2 + 13} {x2},{y2 + 13}" fill="none" stroke="var(--sub)" stroke-opacity=".45"/>')
    g.append(f'<g data-d="6500"><rect x="246" y="482" width="700" height="58" rx="10" fill="var(--w3)" fill-opacity=".12" stroke="var(--w3)" stroke-width="1.5"/>'
             + _t(262, 504, f'{n["models_total"]:,} models built   ·   {c["dbt_tests"]:,} tests passed   ·   0 failures   ·   {c["build_s"]:,} s', 13, 700)
             + _t(262, 526, "dbt build runs each model after its parents and its tests right after it; a failing test skips everything downstream", 10.5, 400, "var(--sub)") + "</g>")
    g.append(_t(246, 566, "u = unique   nn = not_null   key = dbt_utils.unique_combination_of_columns   (tests are declared in each model's _<model>.yml)", 10, 400, "var(--sub)", d=7000))
    g.append(_t(246, 590, "Also in the run: elementary records results; dbt_project_evaluator checks layering, naming, docs and test coverage.", 10, 400, "var(--sub)", d=7600))
    out += g + ["</g>"]
    # ---------- 3. testing layers
    g = frame("tests", "TESTING AT EVERY LAYER")
    when_c = {"Before build": "var(--navy)", "After load": "var(--rs)", "In dbt build": "var(--dbt)", "After build": "var(--w3)", "After refit": "#077A9D", "Sign-off": "var(--lava)"}
    rows = [("Before build", "SQLFluff lint", "style: lower case, import CTEs, layout", f'{c["sqlfluff_files"]:,} files · 0 violations'),
            ("Before build", "dbt parse", "project compiles; every ref() resolves", "0 errors"),
            ("After load", "EXPLAIN", "each statement compiles on Databricks", f'{n["explain_ok"]:,} / {n["explain_ok"]:,}'),
            ("In dbt build", "dbt tests", "key unique + not null on every model", f'{c["dbt_tests"]:,} pass'),
            ("In dbt build", "dbt_project_evaluator", "layering, naming, docs, test coverage", f'{c["eval_rules"]} rules · 0'),
            ("After build", "Lakebridge", "counts + data per object vs Redshift", f'{n["lb_ok"]:,} objects OK'),
            ("After build", "Exact cross-check", "every row, both directions vs Redshift", f'{n["rows_match"]:,} rows'),
            ("After build", "Column reconciliation", f'{c["recon_metrics"]:,} column metrics, both engines', f'{c["recon_pass"]} · {c["recon_warn"]} warn · {c["recon_acc"]} accepted'),
            ("After refit", "Equivalence", "refit project = reconciled objects", f'{c["equiv"]:,} identical'),
            ("Sign-off", "Test strategy scorecard", "40 tests across 7 perspectives", f'{n["pass"]} pass · 0 fail')]
    g.append(_t(246, 158, "WHEN", 10, 700, "var(--sub)") + _t(382, 158, "CHECK", 10, 700, "var(--sub)") + _t(548, 158, "WHAT IT PROVES", 10, 700, "var(--sub)") + _t(946, 158, "THIS RUN", 10, 700, "var(--sub)", anchor="end"))
    for j, (w, chk, proves, res) in enumerate(rows):
        y = 186 + j * 43; d = 500 + j * 850
        g.append(f'<g data-d="{d}"><rect x="240" y="{y - 20}" width="712" height="36" rx="8" fill="{when_c[w]}" fill-opacity=".07" stroke="{when_c[w]}" stroke-opacity=".5"/>'
                 f'<rect x="246" y="{y - 13}" width="106" height="22" rx="11" fill="{when_c[w]}"/>' + _t(299, y + 2, w, 10, 700, "#fff", anchor="middle")
                 + f'<circle cx="368" cy="{y - 1}" r="8" fill="var(--w3)"/><path d="M364,{y - 1} l3,3 6,-6" fill="none" stroke="#fff" stroke-width="2"/>'
                 + _t(382, y + 3, chk, 12, 700) + _t(548, y + 3, proves, 10, 400, "var(--sub)")
                 + _t(946, y + 3, res, 11, 700, "var(--ink)", anchor="end") + "</g>")
    out += g + ["</g>"]
    return out

def _nodes(rnd, waves):
    """~72 dots in the graph area; wave share proportional to the run; scattered then sorted into wave columns."""
    tot = sum(waves); N = 72
    counts = [max(3, round(N * w / tot)) for w in waves]
    out = []
    for wi, cnt in enumerate(counts):
        for j in range(cnt):
            sx, sy = 480 + rnd.random() * 270, 130 + rnd.random() * 310        # scattered
            col, row = j % 3, j // 3
            tx, ty = 490 + wi * 72 + col * 20, 440 - row * 20                  # wave column (stacked up)
            out.append([round(sx), round(sy), tx, ty, wi])
    rnd.shuffle(out)
    return out

JS = r"""
const R=document.getElementById('e2e');if(!R)return;
const RM=matchMedia('(prefers-reduced-motion: reduce)').matches, NS='http://www.w3.org/2000/svg';
const $=id=>document.getElementById(id), mk=(t,a)=>{const e=document.createElementNS(NS,t);for(const k in a)e.setAttribute(k,a[k]);return e};
const col=['var(--w1)','var(--w2)','var(--w3)','var(--grey)'];
const G=$('e2enodes'),E=$('e2eedges'),P=$('e2eparts');
const nodes=A.nodes.map(d=>{const c=mk('circle',{r:6,cx:0,cy:0,class:'node'});c.style.fill='var(--sub)';c.style.transform=`translate(${d[0]}px,${d[1]}px)`;c.style.opacity=0;G.appendChild(c);return c});
for(let i=0;i<A.nodes.length;i++){const a=A.nodes[i];let best=null,bd=1e9;for(let j=0;j<A.nodes.length;j++){if(j===i)continue;const b=A.nodes[j],d=(a[0]-b[0])**2+(a[1]-b[1])**2;if(d<bd&&j>i){bd=d;best=b}}
 if(best&&bd<5200)E.appendChild(mk('line',{x1:a[0],y1:a[1],x2:best[0],y2:best[1],stroke:'var(--sub)','stroke-width':1.3,'stroke-opacity':.45}))}
const rules=$('e2erules');['R4','R10','R15','R21','R22','R23'].forEach((r,i)=>{const g=mk('g',{class:'chip'});g.style.opacity=0;
 g.appendChild(mk('rect',{x:812+(i%3)*42,y:340+Math.floor(i/3)*24,width:38,height:19,rx:9.5,fill:'var(--navy)'}));const t=mk('text',{x:831+(i%3)*42,y:353+Math.floor(i/3)*24,'text-anchor':'middle','font-size':10.5,'font-weight':700});
 t.style.fill='#fff';t.textContent=r;g.appendChild(t);rules.appendChild(g)});
const cells=[...R.querySelectorAll('.cell')], pipe=$('e2epipe');
let timers=[],raf=[],cur=-1,playing=false,auto=null;
const later=(f,ms)=>{const t=setTimeout(f,RM?0:ms);timers.push(t)};
function clear(){timers.forEach(clearTimeout);timers=[];raf.forEach(cancelAnimationFrame);raf=[];P.innerHTML=''}
function count(el,to,ms){if(RM){el.textContent=to.toLocaleString();return}const t0=performance.now();const f=t=>{const k=Math.min(1,(t-t0)/ms);el.textContent=Math.round(to*(1-Math.pow(1-k,3))).toLocaleString();if(k<1)raf.push(requestAnimationFrame(f))};raf.push(requestAnimationFrame(f))}
function grow(b,to,ms){const t0=performance.now();const f=t=>{const k=Math.min(1,(t-t0)/ms);b.setAttribute('width',to*(1-Math.pow(1-k,3)));if(k<1)raf.push(requestAnimationFrame(f))};raf.push(requestAnimationFrame(f))}
function bigText(i){const s=A.stages[i];$('e2en').textContent='Step '+(i+1)+' of '+A.stages.length;$('e2et').textContent=s.t;$('e2es').textContent=s.s;
 const b=$('e2eb'),m=s.b.match(/^[\d,]+$/);$('e2ec').textContent=s.c;if(m&&!RM){count(b,+s.b.replace(/,/g,''),1400)}else b.textContent=s.b}
function particles(ms){if(RM)return;const L=pipe.getTotalLength();const t0=performance.now();let spawned=0;const list=[];
 const f=t=>{const el=t-t0;while(spawned<Math.min(54,el/55)){const w=spawned<30?0:spawned<46?1:2;const c=mk('circle',{r:5,fill:col[w]});P.appendChild(c);list.push([c,t]);spawned++}
  list.forEach(([c,st])=>{const k=(t-st)/1500;if(k>1){c.remove();return}const p=pipe.getPointAtLength(L*k);c.setAttribute('cx',p.x);c.setAttribute('cy',p.y)});
  if(el<ms+1600)raf.push(requestAnimationFrame(f))};raf.push(requestAnimationFrame(f))}
function setBase(i){                        // jump straight to the end state of base scene level i (used for seeking)
 for(let k=1;k<=8;k++)R.classList.toggle('r'+k,k<=i+1);
 nodes.forEach((c,j)=>{const d=A.nodes[j];const sorted=i>=2;c.style.opacity=i>=2?(i>=3&&d[4]===3?.25:1):0;c.style.transform=`translate(${sorted?d[2]:d[0]}px,${sorted?d[3]:d[1]}px)`;c.style.fill=sorted?col[d[4]]:'var(--sub)'});
 R.querySelectorAll('.wl').forEach(e=>e.style.opacity=i>=2?1:0);E.style.transition='opacity .8s';E.style.opacity=i>=2?0:'';
 R.querySelectorAll('.fillbar').forEach(b=>b.setAttribute('width',i>=3?b.dataset.w:0));R.querySelectorAll('.cnt').forEach(e=>e.textContent=i>=3?(+e.dataset.to).toLocaleString():'0');
 rules.querySelectorAll('.chip').forEach(g=>g.style.opacity=i>=3?1:0);R.querySelector('.ex').style.opacity=i>=3?1:0;
 cells.forEach((c,j)=>c.style.fill=i>=5&&j>=40?'var(--dbt)':i>=4&&j<40?col[j<22?0:j<34?1:2]:'var(--ucfill)');R.querySelector('.jobs').style.opacity=i>=5?1:0}
function callout(s){const [lines,bx,by,bw,tx,ty]=A.stages[s].co,bh=52;
 $('e2eco-1').textContent=lines[0];$('e2eco-2').textContent=lines[1]||'';$('e2eco-box').setAttribute('width',bw);
 $('e2eco').style.transform=`translate(${bx}px,${by}px)`;
 const cx=Math.max(bx,Math.min(tx,bx+bw)),cy=Math.max(by,Math.min(ty,by+bh));          // nearest point on the box edge
 const sx=(cx===tx&&cy===ty)?bx+bw:cx, sy=(cx===tx&&cy===ty)?by+bh/2:cy;
 const ex=tx-(tx-sx)*0.06, ey=ty-(ty-sy)*0.06;
 $('e2eco-arrow').setAttribute('d',`M${sx},${sy} Q${(sx+ex)/2},${Math.min(sy,ey)-18} ${ex},${ey}`);
 ['e2eco-dot','e2eco-ring'].forEach(id=>{$(id).setAttribute('cx',tx);$(id).setAttribute('cy',ty)})}
function panel(i,animate){const k=A.stages[i].o||'';R.dataset.ov=k;R.querySelectorAll('.ov [data-d]').forEach(e=>e.style.opacity=0);if(!k)return;
 R.querySelectorAll('.ov-'+k+' [data-d]').forEach(e=>{if(!animate||RM)e.style.opacity=1;else later(()=>{e.style.opacity=1},+e.dataset.d)})}
function go(s,animate){clear();cur=s;[...$('e2ed').children].forEach((b,k)=>{b.className=k<s?'done':k===s?'cur':''});bigText(s);callout(s);
 const i=A.stages[s].l, pi=s>0?A.stages[s-1].l:-1;
 if(!animate||RM){setBase(i);panel(s,false);return}
 panel(s,true);
 if(i===pi){setBase(i);return}                // detail panel over an unchanged scene
 setBase(Math.max(0,i-1));for(let k=1;k<=8;k++)R.classList.toggle('r'+k,k<=i);   // previous level's end state
 later(()=>R.classList.add('r'+(i+1)),30);
 if(i===2){E.style.opacity='';nodes.forEach((c,j)=>later(()=>{c.style.opacity=1},j*18));
  later(()=>{nodes.forEach((c,j)=>{const d=A.nodes[j];c.style.fill=col[d[4]];c.style.transform=`translate(${d[2]}px,${d[3]}px)`});R.querySelectorAll('.wl').forEach(e=>e.style.opacity=1);E.style.opacity=0},2300)}
 if(i===3){nodes.forEach((c,j)=>{if(A.nodes[j][4]===3)c.style.opacity=.25});
  R.querySelectorAll('.fillbar').forEach(b=>later(()=>grow(b,+b.dataset.w,2200),400));R.querySelectorAll('.cnt').forEach(e=>later(()=>count(e,+e.dataset.to,2200),400));
  rules.querySelectorAll('.chip').forEach((g,k)=>later(()=>{g.style.opacity=1},500+k*260));later(()=>{R.querySelector('.ex').style.opacity=1},2600)}
 if(i===4){particles(3200);cells.slice(0,40).forEach((c,j)=>later(()=>{c.style.fill=col[j<22?0:j<34?1:2]},1400+j*70))}
 if(i===5){R.querySelector('.jobs').style.transition='opacity .6s';later(()=>{R.querySelector('.jobs').style.opacity=1},200);cells.slice(40).forEach((c,j)=>later(()=>{c.style.fill='var(--dbt)'},600+j*160))}
}
const pp=$('e2epp');
function stop(){playing=false;clearTimeout(auto);pp.innerHTML='&#9654; Play'}
function tick(){if(!playing)return;if(cur>=A.stages.length-1){stop();pp.innerHTML='&#8635; Replay';return}go(cur+1,true);auto=setTimeout(tick,RM?3500:(A.stages[cur].d||5200))}
function play(){if(cur>=A.stages.length-1)cur=-1;playing=true;pp.textContent='Pause';tick()}
pp.onclick=()=>playing?stop():play();
[...$('e2ed').children].forEach((b,k)=>b.onclick=()=>{stop();go(k,true)});
go(0,false);
let seen=false;const io=new IntersectionObserver(es=>{es.forEach(e=>{if(e.isIntersecting&&!seen){seen=true;later(play,600)}})},{threshold:.35});io.observe(R);
"""

def standalone(n, title="Migration end to end"):
    f = build(n)
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>{title}</title>
<link rel="preconnect" href="https://fonts.googleapis.com"><link href="https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;700&display=swap" rel="stylesheet">
<style>:root{{--bg:#F9F7F4}} @media (prefers-color-scheme: dark){{:root:not([data-theme="light"]){{--bg:#0B2026}}}} :root[data-theme="dark"]{{--bg:#0B2026}}
body{{margin:0;background:var(--bg);padding:24px 16px}} .wrap{{max-width:1240px;margin:0 auto}}{f["css"]}</style></head>
<body><div class="wrap">{f["html"]}</div><script>{f["js"]}</script></body></html>"""
