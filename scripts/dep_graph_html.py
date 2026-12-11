"""Render the wave plan as a self-contained HTML page: wave x server summary, and a dependency graph of migration units
(application x wave) with the cross-wave dependencies between them. Called by build_dep_graph.py; no external scripts."""
import html, json, math, collections

CL_COLORS = ["#2272B4", "#00A972", "#BD7E00", "#8A3FFC", "#E0484A", "#0B8A8F"]

def render(plan, N, E, SOFT, path):
    clusters = sorted({n["cluster"] for n in N.values() if n.get("cluster")})
    col = {c: CL_COLORS[i % len(CL_COLORS)] for i, c in enumerate(clusters)}
    def unit(i):
        n = N[i]; w = n.get("wave") or 0
        if n.get("meta"): return ({"TABLEAU": "Tableau", "CONTROLM": "Control-M", "COGNOS": "Cognos"}.get(n["kind"].split("_")[0], n["kind"]), w, None)
        return (n["app"], w, n["cluster"])
    units = collections.defaultdict(list)
    for i in N:
        if N[i].get("wave") or (not N[i].get("meta") and N[i].get("usage_status") == "UNOBSERVED_IN_WINDOW"): units[unit(i)].append(i)
    links = collections.Counter()
    for f, ts in E.items():
        for t in ts:
            if f in N and t in N:
                uf, ut = unit(f), unit(t)
                if uf != ut and uf in units and ut in units and uf[1] != ut[1] and uf[1] and ut[1]: links[(ut, uf)] += 1   # dependency -> consumer
    cols = [1, 2, 3, 0]; X = {1: 30, 2: 330, 3: 630, 0: 930}; BW, BH, GAP, TOP = 230, 20, 5, 70
    pos = {}
    for w in cols:
        us = sorted((u for u in units if u[1] == w), key=lambda u: (u[2] is None, u[2] or "", u[0]))
        for k, u in enumerate(us): pos[u] = (X[w], TOP + k * (BH + GAP))
    H = max([y for _, y in pos.values()] + [TOP]) + BH + 40
    svg = [f'<svg viewBox="0 0 1190 {H}" width="100%" role="img" aria-label="Dependency graph of migration units by wave">']
    head = {1: "Wave 1", 2: "Wave 2", 3: "Wave 3", 0: "Deprecation candidates"}
    for w in cols:
        cnt = sum(len(v) for u, v in units.items() if u[1] == w)
        svg.append(f'<text x="{X[w]}" y="30" class="colh">{head[w]}</text><text x="{X[w]}" y="48" class="colsub">{cnt} objects, {sum(1 for u in units if u[1] == w)} units</text>')
    mx = max(links.values()) if links else 1
    for (ut, uf), n in sorted(links.items(), key=lambda x: x[1]):
        (x1, y1), (x2, y2) = pos[ut], pos[uf]
        x1 += BW; y1 += BH / 2; y2 += BH / 2; dx = (x2 - x1) / 2
        svg.append(f'<path class="lk" data-a="{html.escape(ut[0])}|{ut[1]}" data-b="{html.escape(uf[0])}|{uf[1]}" fill="none" stroke="#5F6B73" stroke-opacity="0.28" d="M{x1},{y1} C{x1 + dx},{y1} {x2 - dx},{y2} {x2},{y2}" '
                   f'stroke-width="{0.6 + 2.4 * math.log1p(n) / math.log1p(mx):.2f}"><title>{n} dependencies: {html.escape(uf[0])} (wave {uf[1]}) on {html.escape(ut[0])} (wave {ut[1]})</title></path>')
    for u, (x, y) in pos.items():
        ids = units[u]; c = u[2]; fill = col.get(c, "#5F6B73")
        kinds = collections.Counter(N[i]["kind"] for i in ids)
        tip = f"{u[0]} | wave {u[1] or '-'} | {c or 'BI / scheduler'} | " + ", ".join(f"{v} {k.lower()}" for k, v in kinds.most_common())
        svg.append(f'<g class="nd" data-k="{html.escape(u[0])}|{u[1]}"><rect x="{x}" y="{y}" width="{BW}" height="{BH}" rx="3" fill="{fill}" fill-opacity="0.14" stroke="{fill}"/>'
                   f'<rect x="{x}" y="{y}" width="4" height="{BH}" rx="1" fill="{fill}"/>'
                   f'<text x="{x + 10}" y="{y + 14}" class="nl">{html.escape(u[0][:30])}</text><text x="{x + BW - 8}" y="{y + 14}" class="nc" text-anchor="end">{len(ids)}</text>'
                   f'<title>{html.escape(tip)}</title></g>')
    svg.append("</svg>")
    W = plan["waves"]
    rows = "".join(f"<tr><th>{c}</th>" + "".join(f"<td>{W[w]['by_cluster'].get(c, 0)}</td>" for w in (1, 2, 3)) + "</tr>" for c in clusters)
    rows += "<tr class='tot'><th>Total</th>" + "".join(f"<td>{W[w]['db_objects']} ({W[w]['share']:.0%})</td>" for w in (1, 2, 3)) + "</tr>"
    rows += "<tr><th>Target</th>" + "".join(f"<td>{plan['targets'][f'wave{w}']:.0%}</td>" for w in (1, 2, 3)) + "</tr>"
    bi = "".join(f"<tr><th>Wave {w}</th><td>{', '.join(f'{v} {k.replace(chr(95), chr(32)).lower()}' for k, v in sorted(W[w]['bi_and_jobs'].items())) or '-'}</td><td>{W[w]['auto']}</td><td>{W[w]['manual']}</td></tr>" for w in (1, 2, 3))
    legend = "".join(f'<span class="lg"><i style="background:{col[c]}"></i>{c}</span>' for c in clusters) + '<span class="lg"><i style="background:#5F6B73"></i>BI / scheduler</span>'
    kpi = [("Database objects", plan["db_objects"]), ("In scope", plan["in_scope_db_objects"]), ("Deprecation candidates", len(plan["deprecation_candidates"])),
           ("Dependency edges", plan["edges"]), ("Cycles (SCCs)", len(plan["sccs_multi"])), ("Wave-order violations", plan["dependency_violations"])]
    page = f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Migration Wave Plan</title><link href="https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;700&display=swap" rel="stylesheet">
<style>
:root{{--bg:#F9F7F4;--card:#FFFFFF;--ink:#1B3139;--sub:#5F6B73;--line:#DCE0E2;--accent:#FF3621;--link:#1B3139}}
@media (prefers-color-scheme: dark){{:root:not([data-theme="light"]){{--bg:#0F1B20;--card:#16262D;--ink:#E8ECEE;--sub:#9AA6AD;--line:#2B3D45;--link:#C9D3D8}}}}
:root[data-theme="dark"]{{--bg:#0F1B20;--card:#16262D;--ink:#E8ECEE;--sub:#9AA6AD;--line:#2B3D45;--link:#C9D3D8}}
body{{margin:0;background:var(--bg);color:var(--ink);font-family:"DM Sans",system-ui,sans-serif;font-size:14px}}
main{{max-width:1240px;margin:0 auto;padding:24px 16px}} h1{{font-size:24px;margin:0 0 4px}} .lede{{color:var(--sub);margin:0 0 20px;max-width:900px}}
.kpis{{display:flex;flex-wrap:wrap;gap:10px;margin-bottom:20px}} .kpi{{flex:1 1 150px}}
.kpi{{background:var(--card);border:1px solid var(--line);border-radius:6px;padding:10px 12px}} .kpi b{{display:block;font-size:22px}} .kpi span{{color:var(--sub);font-size:12px}}
.card{{background:var(--card);border:1px solid var(--line);border-radius:6px;padding:16px;margin-bottom:16px;overflow-x:auto}}
h2{{font-size:16px;margin:0 0 10px}} table{{border-collapse:collapse;width:100%}} th,td{{text-align:left;padding:6px 10px;border-bottom:1px solid var(--line)}}
td{{font-variant-numeric:tabular-nums}} tr.tot td,tr.tot th{{font-weight:700}} .lg{{margin-right:14px;color:var(--sub);font-size:12px}} .lg i{{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:5px;vertical-align:-1px}}
svg text{{fill:var(--ink);font-family:"DM Sans",system-ui,sans-serif}} .colh{{font-weight:700;font-size:15px}} .colsub{{fill:var(--sub);font-size:12px}} .nl{{font-size:11.5px}} .nc{{font-size:11px;fill:var(--sub)}}
.lk{{stroke:var(--sub)}} .lk.on{{stroke:var(--accent);stroke-opacity:.9}} .nd{{cursor:pointer}} svg{{min-width:1000px}}
.dim .lk:not(.on){{stroke-opacity:.06}}
</style></head><body><main>
<h1>Migration wave plan</h1>
<p class="lede">The estate spans {len(clusters)} Redshift servers ({", ".join(clusters)}) plus Tableau, Control-M and Cognos. Each wave contains every dependency its objects need, so nothing in a wave reads from a server that hasn't migrated yet. Hover over a unit to see its dependencies.</p>
<div class="kpis">{"".join(f'<div class="kpi"><b>{v:,}</b><span>{k}</span></div>' for k, v in kpi)}</div>
<div class="card"><h2>Database objects per wave and server</h2><table><tr><th></th><th>Wave 1</th><th>Wave 2</th><th>Wave 3</th></tr>{rows}</table></div>
<div class="card"><h2>Reports, jobs and the auto / manual split</h2><table><tr><th></th><th>BI and scheduler objects</th><th>Automated</th><th>Manual</th></tr>{bi}</table></div>
<div class="card"><h2>Dependency graph of migration units (application x wave)</h2><p>{legend}</p>{"".join(svg)}
<p class="lede">A line joins a unit in a later wave to a unit it depends on in an earlier wave; thicker lines carry more dependencies. Scheduler order (Control-M flows and events) is a soft constraint and isn't drawn.</p></div>
</main><script>
const svg=document.querySelector('svg');
svg.querySelectorAll('.nd').forEach(g=>{{const k=g.dataset.k;
 g.addEventListener('mouseenter',()=>{{svg.classList.add('dim');svg.querySelectorAll('.lk').forEach(p=>{{if(p.dataset.a===k||p.dataset.b===k)p.classList.add('on')}})}});
 g.addEventListener('mouseleave',()=>{{svg.classList.remove('dim');svg.querySelectorAll('.lk.on').forEach(p=>p.classList.remove('on'))}});}});
</script></body></html>"""
    open(path, "w").write(page)
