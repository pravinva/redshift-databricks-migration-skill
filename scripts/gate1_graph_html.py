"""Interactive dependency graph for domain-based wave plans (Gate 1 package): nodes coloured by server, cross-server
dependencies highlighted, server topology with datashares. Called by build_dep_graph.py --domain-waves; self-contained HTML.

render(plan, N, E, SOFT, path, labels=None, datashares=None)
  labels      {server: display name} (e.g. hub-prod); default: server ids
  roles       {server: hub | domain | user_area}: hubs are drawn left, user areas right (default: all domain)
  datashares  manifest["datashares"] entries [{share, producer, schemas, consumers}]"""
import html, json, math, collections

PALETTE = ["#1B3139", "#FF3621", "#2272B4", "#00A972", "#BD7E00", "#8A3FFC", "#0B8A8F", "#C2185B", "#5F6B73"]
E_ = html.escape

def render(plan, N, E, SOFT, path, labels=None, datashares=None, roles=None):
    labels = labels or {}; roles = roles or {}; R = lambda c: roles.get(c, "domain")
    clusters = sorted({n["cluster"] for n in N.values() if n.get("cluster")}, key=lambda c: (R(c) != "hub", R(c) == "user_area", c))
    col = {c: PALETTE[i % len(PALETTE)] for i, c in enumerate(clusters)}
    L = lambda c: labels.get(c, c)
    waves = sorted({n["wave"] for n in N.values() if n.get("wave") is not None})
    def unit(i):
        n = N[i]; w = n.get("wave")
        if w is None: w = "dep" if not n.get("meta") else None
        if n.get("meta"): return ({"TABLEAU": "Tableau", "CONTROLM": "Control-M", "COGNOS": "Cognos"}.get(n["kind"].split("_")[0], n["kind"]), w, None)
        return (n["app"], w, n["cluster"])
    units = collections.defaultdict(list)
    for i in N:
        u = unit(i)
        if u[1] is not None: units[u].append(i)
    links = collections.Counter(); xlinks = collections.Counter(); pair = collections.Counter()
    for f, ts in E.items():
        for t in ts:
            uf, ut = unit(f), unit(t)
            if uf == ut or uf not in units or ut not in units: continue
            links[(ut, uf)] += 1
            cf, ct = N[f].get("cluster"), N[t].get("cluster")
            if cf and ct and cf != ct: xlinks[(ut, uf)] += 1; pair[(ct, cf)] += 1
    cols = waves + ["dep"]; CW = 236; X = {w: 20 + k * (CW + 26) for k, w in enumerate(cols)}; BW, BH, GAP, TOP = CW, 20, 5, 70
    pos = {}
    for w in cols:
        us = sorted((u for u in units if u[1] == w), key=lambda u: (u[2] is None, clusters.index(u[2]) if u[2] in clusters else 99, u[0]))
        for k, u in enumerate(us): pos[u] = (X[w], TOP + k * (BH + GAP))
    WID = X[cols[-1]] + CW + 20; H = max([y for _, y in pos.values()] + [TOP]) + BH + 40
    dom = plan.get("targets", {}).get("domain_waves", {})
    wname = {w: " / ".join(d for d, v in dom.items() if v == w) for w in waves}
    svg = [f'<svg id="g" viewBox="0 0 {WID} {H}" width="{WID}" role="img" aria-label="Dependency graph of applications by wave, coloured by server">']
    for w in cols:
        ids = [i for u, v in units.items() if u[1] == w for i in v]
        head = f"Wave {w}" if w != "dep" else "Deprecation candidates"
        sub = (wname.get(w, "") if w != "dep" else "unused, no consumers")[:40]
        svg.append(f'<text x="{X[w]}" y="26" class="colh">{E_(head)}</text><text x="{X[w]}" y="44" class="colsub">{E_(sub)}</text>'
                   f'<text x="{X[w]}" y="60" class="colsub">{len(ids)} objects</text>')
    mx = max(links.values()) if links else 1
    for (ut, uf), n in sorted(links.items(), key=lambda x: (x[0] in xlinks, x[1])):
        (x1, y1), (x2, y2) = pos[ut], pos[uf]
        cross = (ut, uf) in xlinks
        if x1 == x2: xa, xb = x1 + BW, x2 + BW; c1 = xa + 40; c2 = xb + 40     # same column: loop on the right
        elif x1 < x2: xa, xb = x1 + BW, x2; c1 = xa + (xb - xa) / 2; c2 = c1
        else: xa, xb = x1, x2 + BW; c1 = xa - (xa - xb) / 2; c2 = c1
        ya, yb = y1 + BH / 2, y2 + BH / 2
        svg.append(f'<path class="lk{" x" if cross else ""}" data-a="{E_(ut[0])}|{ut[1]}" data-b="{E_(uf[0])}|{uf[1]}" d="M{xa},{ya} C{c1},{ya} {c2},{yb} {xb},{yb}" '
                   f'stroke-width="{0.7 + 2.6 * math.log1p(n) / math.log1p(mx):.2f}"><title>{n} dependencies: {E_(uf[0])} (wave {uf[1]}) on {E_(ut[0])} (wave {ut[1]})'
                   f'{" - crosses servers" if cross else ""}</title></path>')
    for u, (x, y) in pos.items():
        ids = units[u]; c = u[2]; fill = col.get(c, "#9AA6AD")
        kinds = collections.Counter(N[i]["kind"] for i in ids)
        tip = f"{u[0]} | wave {u[1]} | {L(c) if c else 'BI / scheduler'} | " + ", ".join(f"{v} {k.lower()}" for k, v in kinds.most_common())
        svg.append(f'<g class="nd" data-k="{E_(u[0])}|{u[1]}" data-c="{c or "meta"}"><rect x="{x}" y="{y}" width="{BW}" height="{BH}" rx="3" fill="{fill}" fill-opacity="0.13" stroke="{fill}"/>'
                   f'<rect x="{x}" y="{y}" width="5" height="{BH}" rx="1" fill="{fill}"/>'
                   f'<text x="{x + 11}" y="{y + 14}" class="nl">{E_(u[0][:31])}</text><text x="{x + BW - 8}" y="{y + 14}" class="nc" text-anchor="end">{len(ids)}</text>'
                   f'<title>{E_(tip)}</title></g>')
    svg.append("</svg>")
    # ---------------- server topology ----------------
    TW, TH = 1180, 360; sp = {}
    dh = [c for c in clusters if R(c) == "hub"]; sandbox = [c for c in clusters if R(c) == "user_area"]; mid = [c for c in clusters if c not in dh + sandbox]
    for k, c in enumerate(dh): sp[c] = (40, TH / 2 - 34 + k * 90)
    for k, c in enumerate(mid): sp[c] = (470, 20 + k * (TH - 40) / max(1, len(mid)))
    for k, c in enumerate(sandbox): sp[c] = (930, TH / 2 - 34 + k * 90)
    nobj = collections.Counter(n["cluster"] for n in N.values() if n.get("cluster") and not n.get("meta"))
    top = [f'<svg viewBox="0 0 {TW} {TH}" width="100%" role="img" aria-label="Servers and datashares">',
           '<defs><marker id="ah" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="var(--sub)"/></marker></defs>']
    box = {c: (200, 42) for c in clusters}
    shares = collections.defaultdict(list)
    for s in datashares or []:
        for c in s["consumers"]: shares[(s["producer"], c)].append(s["share"])
    for (p, c), names in sorted(shares.items()):
        if p not in sp or c not in sp: continue
        (x1, y1), (x2, y2) = sp[p], sp[c]; w1, h1 = box[p]; w2, h2 = box[c]
        xa, ya = (x1 + w1, y1 + h1 / 2) if x1 < x2 else (x1, y1 + h1 / 2); xb, yb = (x2, y2 + h2 / 2) if x1 < x2 else (x2 + w2, y2 + h2 / 2)
        if x1 == x2: xa, xb = x1 + w1, x2 + w2
        n = pair.get((p, c), 0); cx = (xa + xb) / 2
        top.append(f'<path class="ds" d="M{xa},{ya} C{cx},{ya} {cx},{yb} {xb},{yb}" marker-end="url(#ah)" stroke-width="{1.2 + math.log1p(n):.1f}">'
                   f'<title>{", ".join(names)}: {L(p)} -> {L(c)}; {n} object-level dependencies</title></path>')
    for c, (x, y) in sp.items():
        w, h = box[c]
        top.append(f'<g class="sv" data-c="{c}"><rect x="{x}" y="{y}" width="{w}" height="{h}" rx="8" fill="var(--card)" stroke="{col[c]}" stroke-width="2.5"/>'
                   f'<rect x="{x}" y="{y}" width="8" height="{h}" rx="3" fill="{col[c]}"/>'
                   f'<text x="{x + 18}" y="{y + 18}" class="svn">{E_(L(c))}</text><text x="{x + 18}" y="{y + 34}" class="svs">{nobj[c]} objects</text></g>')
    top.append(f'<text x="40" y="{TH - 8}" class="colsub">Root: every domain server reads the hub through a datashare</text>'
               f'<text x="930" y="{TH - 8}" class="colsub">Business-managed, migrates last</text></svg>')
    prow = "".join(f"<tr><td><i class=sw style='background:{col.get(p)}'></i>{E_(L(p))}</td><td><i class=sw style='background:{col.get(c)}'></i>{E_(L(c))}</td><td>{n}</td>"
                   f"<td>{E_(', '.join(shares.get((p, c), [])) or '-')}</td></tr>" for (p, c), n in pair.most_common())
    legend = "".join(f'<button class="lg" data-c="{c}"><i style="background:{col[c]}"></i>{E_(L(c))}</button>' for c in clusters) + \
             '<button class="lg" data-c="meta"><i style="background:#9AA6AD"></i>BI / scheduler</button>'
    W = plan["waves"]
    kpi = [("Database objects", plan["db_objects"]), ("Dependency edges", plan["edges"]), ("Cross-server edges", plan.get("cross_cluster_edges", 0)),
           ("Bridges needed", len(plan.get("bridges", []))), ("Cycles (SCCs)", len(plan["sccs_multi"])), ("Deprecation candidates", len(plan["deprecation_candidates"]))]
    page = f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Gate 1 Dependency Graph</title><link href="https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;700&display=swap" rel="stylesheet">
<style>
:root{{--bg:#F9F7F4;--card:#FFFFFF;--ink:#1B3139;--sub:#5F6B73;--line:#DCE0E2;--lava:#FF3621}}
@media (prefers-color-scheme: dark){{:root:not([data-theme="light"]){{--bg:#0B2026;--card:#11272F;--ink:#E8ECEE;--sub:#9AA6AD;--line:#2B3D45}}}}
:root[data-theme="dark"]{{--bg:#0B2026;--card:#11272F;--ink:#E8ECEE;--sub:#9AA6AD;--line:#2B3D45}}
body{{margin:0;background:var(--bg);color:var(--ink);font:14px/1.45 "DM Sans",system-ui,sans-serif}} main{{max-width:1280px;margin:0 auto;padding:20px 16px 40px}}
h1{{font-size:22px;margin:0 0 4px}} h2{{font-size:16px;margin:0 0 10px}} .lede{{color:var(--sub);margin:0 0 16px}}
.card{{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:16px;margin:0 0 16px}}
.kpis{{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;margin:0 0 16px}} .kpi{{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:12px}}
.kpi b{{display:block;font-size:22px}} .kpi span{{color:var(--sub);font-size:12px}}
.scroll{{overflow:auto;max-height:78vh;border:1px solid var(--line);border-radius:8px;background:var(--bg)}}
.colh{{font:700 14px "DM Sans",sans-serif;fill:var(--ink)}} .colsub{{font:12px "DM Sans",sans-serif;fill:var(--sub)}}
.nl{{font:500 11px "DM Sans",sans-serif;fill:var(--ink)}} .nc{{font:11px "DM Sans",sans-serif;fill:var(--sub)}}
.svn{{font:700 13px "DM Sans",sans-serif;fill:var(--ink)}} .svs{{font:12px "DM Sans",sans-serif;fill:var(--sub)}}
.lk{{fill:none;stroke:var(--sub);stroke-opacity:.22}} .lk.x{{stroke:var(--lava);stroke-opacity:.55}} .ds{{fill:none;stroke:var(--sub);stroke-opacity:.6}}
.nd{{cursor:pointer}} .dim .nd{{opacity:.15}} .dim .lk{{stroke-opacity:.04}} .dim .nd.on{{opacity:1}} .dim .lk.on{{stroke-opacity:.9}}
.only-x .lk:not(.x){{display:none}} .hide{{display:none}}
.controls{{display:flex;flex-wrap:wrap;gap:6px;align-items:center;margin:0 0 10px}}
.lg{{display:inline-flex;align-items:center;gap:6px;font:500 12px "DM Sans",sans-serif;color:var(--ink);background:var(--card);border:1px solid var(--line);border-radius:999px;padding:4px 10px;cursor:pointer}}
.lg i,.sw{{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:4px;vertical-align:-1px}} .lg.off{{opacity:.35}}
table{{border-collapse:collapse;width:100%;font-size:13px}} th,td{{text-align:left;padding:6px 8px;border-bottom:1px solid var(--line)}} th{{color:var(--sub);font-weight:500}}
label{{font-size:13px;color:var(--sub);margin-left:8px}}
</style></head><body><main>
<h1>Dependency graph</h1><p class="lede">Every object on every server, grouped by application and wave. Colour = server. Lava links cross servers.
Hover or tap an application to trace what it depends on and what depends on it.</p>
<div class="kpis">{"".join(f'<div class="kpi"><b>{v:,}</b><span>{E_(k)}</span></div>' for k, v in kpi)}</div>
<section class="card"><h2>Servers and datashares</h2>{"".join(top)}</section>
<section class="card"><h2>Applications by wave</h2><div class="controls">{legend}<label><input type="checkbox" id="ox"> cross-server links only</label></div>
<div class="scroll" id="sc">{"".join(svg)}</div></section>
<section class="card"><h2>Cross-server dependencies</h2><table><thead><tr><th>From (dependency)</th><th>To (consumer)</th><th>Object edges</th><th>Datashare</th></tr></thead><tbody>{prow}</tbody></table></section>
</main><script>
const g=document.getElementById('g');const nodes=[...g.querySelectorAll('.nd')];const lks=[...g.querySelectorAll('.lk')];
function hl(k){{if(!k){{g.classList.remove('dim');nodes.forEach(n=>n.classList.remove('on'));lks.forEach(l=>l.classList.remove('on'));return}}
g.classList.add('dim');const on=new Set([k]);lks.forEach(l=>{{const m=l.dataset.a===k||l.dataset.b===k;l.classList.toggle('on',m);if(m){{on.add(l.dataset.a);on.add(l.dataset.b)}}}});
nodes.forEach(n=>n.classList.toggle('on',on.has(n.dataset.k)))}}
let pinned=null;nodes.forEach(n=>{{n.addEventListener('mouseenter',()=>{{if(!pinned)hl(n.dataset.k)}});n.addEventListener('mouseleave',()=>{{if(!pinned)hl(null)}});
n.addEventListener('click',()=>{{pinned=pinned===n.dataset.k?null:n.dataset.k;hl(pinned)}})}});
document.getElementById('ox').addEventListener('change',e=>g.classList.toggle('only-x',e.target.checked));
const off=new Set();document.querySelectorAll('.lg').forEach(b=>b.addEventListener('click',()=>{{const c=b.dataset.c;off.has(c)?off.delete(c):off.add(c);b.classList.toggle('off',off.has(c));
const hid=new Set(nodes.filter(n=>off.has(n.dataset.c)).map(n=>n.dataset.k));nodes.forEach(n=>n.classList.toggle('hide',off.has(n.dataset.c)));
lks.forEach(l=>l.classList.toggle('hide',hid.has(l.dataset.a)||hid.has(l.dataset.b)))}}));
</script></body></html>"""
    open(path, "w").write(page)
