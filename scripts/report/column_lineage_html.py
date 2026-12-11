"""Interactive column-level lineage page (self-contained HTML) from column_lineage.py output.

Pick any column (search, or a datashare example) and see every upstream and downstream column across servers,
datashares, views, CTAS, procedures and dbt models, drawn as object cards with column rows. Also: datashare
column-flow summary and the most-impactful columns (downstream reach).
usage: column_lineage_html.py [lineage/column_lineage.json] [out/column_lineage.html]"""
import json, os, sys, collections, html

MIG = os.environ.get("MIG_DIR", os.getcwd())
SRC = sys.argv[1] if len(sys.argv) > 1 else f"{MIG}/lineage/column_lineage.json"
OUT = sys.argv[2] if len(sys.argv) > 2 else f"{MIG}/out/column_lineage.html"
CSS = open(os.path.join(os.path.dirname(__file__), "gate1_style.css")).read()
E_ = html.escape
d = json.load(open(SRC))
PALETTE = ["#1B3139", "#FF3621", "#2272B4", "#00A972", "#BD7E00", "#8A3FFC", "#0B8A8F", "#C2185B", "#5F6B73"]
ROLES = {}
if os.path.exists(f"{MIG}/metadata/domains.json"):
    ROLES = {k: v.get("role", "domain") for k, v in json.load(open(f"{MIG}/metadata/domains.json")).get("servers", {}).items()}
servers = sorted(d["servers"], key=lambda c: (ROLES.get(c) != "hub", ROLES.get(c) == "user_area", c))
SCOL = {c: PALETTE[i % len(PALETTE)] for i, c in enumerate(servers)}
SCOL["dbt"] = "#FF694B"
labels = {}
tp = f"{MIG}/metadata/domains.json"
if os.path.exists(tp):
    labels = {k: v.get("label", k) for k, v in json.load(open(tp)).get("servers", {}).items()}
labels["dbt"] = "dbt project"

# ---------------- compact encoding
ids = [n["id"] for n in d["nodes"]]; ix = {k: i for i, k in enumerate(ids)}
okind = {}
for o, v in d["objects"].items(): okind[o] = v.get("kind", "")
KINDS = ["direct", "derived", "aggregate", "filter", "datashare", "dbt", "feed"]
exprs, exix = [], {}
def xi(s):
    if not s: return -1
    if s not in exix: exix[s] = len(exprs); exprs.append(s)
    return exix[s]
E = [[ix[e["from"]], ix[e["to"]], KINDS.index(e["kind"]), xi(e.get("expr") or e.get("via"))] for e in d["edges"] if e["from"] in ix and e["to"] in ix]
objs = {}
for o, v in d["objects"].items():
    objs[o] = {"k": v.get("kind", ""), **({"bi": v["bi"]} if v.get("bi") else {}), **({"r": v["rows"]} if v.get("rows") else {})}

# ---------------- reach (downstream columns) for ranking + examples
out = collections.defaultdict(list)
for a, b, k, _ in E:
    if k != 3: out[a].append(b)
def reach(i):
    seen, st = set(), [i]
    while st:
        x = st.pop()
        for y in out.get(x, []):
            if y not in seen: seen.add(y); st.append(y)
    return seen
ds_src = sorted({a for a, b, k, _ in E if k == 4})
examples = sorted(((len(reach(i)), i) for i in ds_src), reverse=True)[:10]
top_any = sorted(((len(reach(i)), i) for i in range(len(ids)) if not ids[i].startswith("dbt:")), reverse=True)[:15]

# datashare summary
dsum = collections.defaultdict(lambda: {"cols": 0, "pairs": set(), "tables": set(), "down": set()})
for e in d["edges"]:
    if e["kind"] == "datashare":
        sh = (e.get("via") or "").split(":")[0]
        r = dsum[sh]; r["cols"] += 1; r["pairs"].add(e["from"].split(":")[0] + " → " + e["to"].split(":")[0]); r["tables"].add(e["object"])
        r["down"] |= reach(ix[e["to"]])

S = d["summary"]; ek = S["edge_kinds"]
def kpi(n, l): return f'<div class="kpi"><b>{n}</b><span>{l}</span></div>'
kp = "".join([kpi(f'{S["columns"]:,}', "columns in the graph"), kpi(f'{S["edges"]:,}', "column-level edges"),
              kpi(f'{S["objects_parsed"]}', "views, CTAS and procedures parsed"), kpi(f'{ek.get("datashare", 0):,}', "edges through datashares"), kpi(f'{ek.get("feed", 0):,}', "edges through table feeds"),
              kpi(f'{S["cross_server_edges"]:,}', "cross-server edges"), kpi(f'{S["problems"]}', "objects that failed to parse")])
drow = "".join(f'<tr><td><b>{E_(k)}</b></td><td>{", ".join(sorted(v["pairs"]))}</td><td class="n">{len(v["tables"])}</td><td class="n">{v["cols"]}</td><td class="n">{len(v["down"]):,}</td></tr>'
               for k, v in sorted(dsum.items(), key=lambda kv: -kv[1]["cols"]))
def colname(i): return ids[i]
trow = "".join(f'<tr><td><a href="#" data-pick="{i}"><code>{E_(ids[i])}</code></a></td><td class="n">{n:,}</td></tr>' for n, i in top_any)
exbtn = "".join(f'<button class="chip" data-pick="{i}">{E_(ids[i].split(":",1)[1])} <small>{E_(ids[i].split(":")[0])} · {n} downstream</small></button>' for n, i in examples)
legend_srv = "".join(f'<span class="lg"><i style="background:{SCOL[s]}"></i>{E_(labels.get(s, s))}</span>' for s in servers + ["dbt"])

DATA = json.dumps({"ids": ids, "E": E, "X": exprs, "O": objs, "C": SCOL, "L": labels, "K": KINDS, "start": examples[0][1] if examples else 0},
                  separators=(",", ":"))
page = f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Column Lineage</title><link href="https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;700&family=DM+Mono&display=swap" rel="stylesheet">
<style>{CSS}
.kpis{{display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:10px;margin-bottom:16px}}
.kpi{{background:var(--card);border:1px solid var(--line);border-radius:8px;padding:12px 14px}} .kpi b{{display:block;font-size:24px;color:var(--ink)}} .kpi span{{color:var(--sub);font-size:12.5px}}
.bar{{display:flex;gap:8px;flex-wrap:wrap;align-items:center;margin-bottom:10px}}
.bar input{{flex:1 1 320px;font:14px "DM Mono",monospace;padding:8px 10px;border:1px solid var(--line);border-radius:6px;background:var(--card);color:var(--ink)}}
.bar select{{font:13px "DM Sans";padding:7px;border:1px solid var(--line);border-radius:6px;background:var(--card);color:var(--ink)}}
.chip{{font:12.5px "DM Mono",monospace;background:var(--oat);border:1px solid var(--line);color:var(--ink);border-radius:14px;padding:4px 10px;margin:0 6px 6px 0;cursor:pointer}}
.chip small{{font-family:"DM Sans";color:var(--sub)}} .chip:hover{{border-color:var(--lava)}}
#sug{{position:absolute;z-index:5;background:var(--card);border:1px solid var(--line);border-radius:6px;max-height:280px;overflow:auto;width:min(640px,92vw);display:none}}
#sug div{{padding:5px 10px;font:12.5px "DM Mono",monospace;cursor:pointer}} #sug div:hover{{background:var(--hl)}}
#canvas{{overflow:auto;border:1px solid var(--line);border-radius:8px;background:var(--bg);min-height:360px}}
.lg{{display:inline-flex;align-items:center;gap:5px;margin-right:12px;font-size:12.5px;color:var(--sub)}} .lg i{{width:12px;height:12px;border-radius:3px;display:inline-block}}
.lg svg{{vertical-align:middle}}
table{{border-collapse:collapse;width:100%;font-size:13px}} th,td{{text-align:left;padding:6px 8px;border-bottom:1px solid var(--line);vertical-align:top}} th{{color:var(--sub);font-weight:500}} td.n{{text-align:right;font-variant-numeric:tabular-nums}}
#info{{font-size:13px;color:var(--sub);margin:8px 0}} .callout{{border-left:4px solid var(--lava);background:var(--hl);padding:10px 14px;border-radius:4px;margin:0 0 14px;font-size:13.5px}}
svg text{{fill:var(--ink)}} svg .sub{{fill:var(--sub)}}
</style></head><body>
<header><div class="hd"><div class="brand"><div><h1>Column-level lineage · Redshift estate</h1>
<p>Parsed from the SQL Redshift holds: view definitions, CTAS, PL/pgSQL procedures, datashares, through to the dbt models</p></div></div>
<nav role="tablist"><button aria-selected="true" data-tab="explore">Explore a column</button><button data-tab="shares">Datashares</button><button data-tab="impact">Most impactful columns</button><button data-tab="how">How it is built</button></nav></div></header>
<main>
<section class="panel on" id="p-explore">
<div class="kpis">{kp}</div>
<div class="callout"><b>Pick a column</b> to see where its value comes from (left) and everything it feeds (right), across servers and datashares, into the dbt models. Click any column in the graph to re-centre on it.</div>
<div class="card"><div class="bar" style="position:relative"><input id="q" placeholder="Search a column, e.g. cc_claim.amount or src_claims.src_claim" autocomplete="off"><div id="sug"></div>
<select id="dir"><option value="both">Upstream and downstream</option><option value="up">Upstream only</option><option value="down">Downstream only</option></select>
<select id="depth"><option>2</option><option>3</option><option selected>4</option><option>6</option><option>8</option></select>
<label style="font-size:13px;color:var(--sub)"><input type="checkbox" id="flt"> show filter / join columns</label></div>
<div><b style="font-size:13px">Datashare examples</b> <span style="color:var(--sub);font-size:12.5px">(producer columns with the largest downstream reach)</span></div>
<div style="margin:6px 0 10px">{exbtn}</div>
<div style="margin-bottom:8px">{legend_srv}</div>
<div style="margin-bottom:8px"><span class="lg"><svg width="34" height="10"><line x1="0" y1="5" x2="34" y2="5" stroke="#5F6B73" stroke-width="1.6"/></svg>direct</span>
<span class="lg"><svg width="34" height="10"><line x1="0" y1="5" x2="34" y2="5" stroke="#2272B4" stroke-width="1.6"/></svg>derived</span>
<span class="lg"><svg width="34" height="10"><line x1="0" y1="5" x2="34" y2="5" stroke="#8A3FFC" stroke-width="1.6"/></svg>aggregate</span>
<span class="lg"><svg width="34" height="10"><line x1="0" y1="5" x2="34" y2="5" stroke="#FF3621" stroke-width="2.4" stroke-dasharray="6 3"/></svg>datashare (cross-server)</span>
<span class="lg"><svg width="34" height="10"><line x1="0" y1="5" x2="34" y2="5" stroke="#0B8A8F" stroke-width="1.6" stroke-dasharray="6 3"/></svg>table feed (no datashare)</span>
<span class="lg"><svg width="34" height="10"><line x1="0" y1="5" x2="34" y2="5" stroke="#FF694B" stroke-width="1.6"/></svg>into dbt model</span>
<span class="lg"><svg width="34" height="10"><line x1="0" y1="5" x2="34" y2="5" stroke="#BD7E00" stroke-width="1.2" stroke-dasharray="2 3"/></svg>filter / join</span></div>
<div id="info"></div><div id="canvas"></div></div>
</section>
<section class="panel" id="p-shares"><div class="card"><h2>Column flows through Redshift datashares</h2>
<p class="lede">Each producer column exposed through a datashare and read into a consumer server's table is one cross-server edge. "Downstream columns" counts every column on the consumer side that is computed from those columns.</p>
<table><thead><tr><th>Datashare</th><th>Producer → consumer</th><th class="n">Consumer tables fed</th><th class="n">Columns</th><th class="n">Downstream columns</th></tr></thead><tbody>{drow}</tbody></table></div></section>
<section class="panel" id="p-impact"><div class="card"><h2>Most impactful columns</h2><p class="lede">Columns with the most downstream columns (value lineage, excluding filter edges). Changing one of these changes everything listed to its right in the explorer.</p>
<table><thead><tr><th>Column</th><th class="n">Downstream columns</th></tr></thead><tbody>{trow}</tbody></table></div></section>
<section class="panel" id="p-how"><div class="card"><h2>How it is built</h2>
<p class="lede">Script: <code>column_lineage.py</code> in the migration skill. It reads only SQL and catalog metadata captured at discovery; no table data is read.</p>
<table><tbody>
<tr><td><b>Views, CTAS</b></td><td>Redshift's own view definitions (<code>pg_get_viewdef</code>) and CTAS statements are parsed with sqlglot (Redshift dialect), columns qualified against the catalog, and each output column traced to its source columns. Edges are typed direct, derived or aggregate; WHERE, JOIN and GROUP BY columns are recorded as filter edges.</td></tr>
<tr><td><b>Procedures</b></td><td>PL/pgSQL bodies: <code>SELECT … INTO</code> variables are traced through <code>INSERT … VALUES</code> and <code>INSERT … SELECT</code> into the procedure's output table; parameters written to a column are linked to the column they filter on.</td></tr>
<tr><td><b>Datashares</b></td><td>From <code>svv_datashares</code> and the consumer databases: each producer schema shared to a consumer server; each table feed links producer columns to the consumer table's columns. Shown as lava dashed edges.</td></tr>
<tr><td><b>dbt</b></td><td>The refit name map links each converted Redshift object to its dbt model, so lineage continues into <code>stg_</code> and <code>dim_</code> models.</td></tr>
<tr><td><b>BI</b></td><td>Tableau workbooks and Cognos models are attached to the objects they read (table level), shown on the object cards.</td></tr>
<tr><td><b>Limits</b></td><td>Dynamic SQL (<code>EXECUTE</code>) and SQL outside Redshift (scheduler scripts not supplied) are not traced; they are listed as unparsed if present. Generated {E_(d["generated"])} in {S["seconds"]} s.</td></tr>
</tbody></table></div></section>
</main>
<script type="application/json" id="data">{DATA}</script>
<script>
const D=JSON.parse(document.getElementById('data').textContent);const ids=D.ids;
const up={{}},dn={{}};D.E.forEach((e,i)=>{{(dn[e[0]]=dn[e[0]]||[]).push(i);(up[e[1]]=up[e[1]]||[]).push(i)}});
const KC={{0:'#5F6B73',1:'#2272B4',2:'#8A3FFC',3:'#BD7E00',4:'#FF3621',5:'#FF694B',6:'#0B8A8F'}};
const esc=s=>String(s).replace(/[&<>"]/g,c=>({{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}}[c]));
const part=i=>{{const s=ids[i],srv=s.split(':')[0],r=s.slice(srv.length+1).split('.');return {{srv,obj:srv+':'+r.slice(0,-1).join('.'),oname:r.slice(0,-1).join('.'),col:r[r.length-1]}}}};
let cur=D.start;
function draw(c){{cur=c;const dir=document.getElementById('dir').value,depth=+document.getElementById('depth').value,flt=document.getElementById('flt').checked;
 const lay=new Map([[c,0]]),ue=new Set();
 const go=(side)=>{{let fr=[c];for(let d=1;d<=depth&&fr.length;d++){{const nx=[];for(const x of fr){{for(const ei of ((side<0?up:dn)[x]||[])){{const e=D.E[ei];if(e[2]==3&&!flt)continue;const y=side<0?e[0]:e[1];ue.add(ei);if(!lay.has(y)){{lay.set(y,side*d);nx.push(y)}}}}}}fr=nx.slice(0,400)}}}};
 if(dir!='down')go(-1); if(dir!='up')go(1);
 // group by layer -> object
 const L=new Map();for(const [n,l] of lay){{const p=part(n);if(!L.has(l))L.set(l,new Map());const m=L.get(l);if(!m.has(p.obj))m.set(p.obj,[]);m.get(p.obj).push(n)}}
 const ls=[...L.keys()].sort((a,b)=>a-b);const CW=250,GX=90,RH=20,HH=40,GY=16;const pos=new Map();let W=0,H=0;const cards=[];
 ls.forEach((l,li)=>{{let y=10;const x=10+li*(CW+GX);for(const [o,cols] of L.get(l)){{cols.sort((a,b)=>part(a).col.localeCompare(part(b).col));const h=HH+cols.length*RH+6;cards.push({{o,x,y,h,cols}});cols.forEach((n,k)=>pos.set(n,{{x,y:y+HH+k*RH+RH/2}}));y+=h+GY}}H=Math.max(H,y);W=x+CW+10}});
 let s=`<svg width="${{W}}" height="${{H}}" viewBox="0 0 ${{W}} ${{H}}" role="img" aria-label="Column lineage graph">`;
 for(const ei of ue){{const e=D.E[ei],a=pos.get(e[0]),b=pos.get(e[1]);if(!a||!b)continue;const x1=a.x+CW,x2=b.x,mx=(x1+x2)/2;
  const back=x2<=x1;const dpath=back?`M${{x1}},${{a.y}} C${{x1+60}},${{a.y}} ${{x2-60}},${{b.y}} ${{x2}},${{b.y}}`:`M${{x1}},${{a.y}} C${{mx}},${{a.y}} ${{mx}},${{b.y}} ${{x2}},${{b.y}}`;
  const k=e[2];s+=`<path d="${{dpath}}" fill="none" stroke="${{KC[k]}}" stroke-width="${{k==4?2.4:1.4}}" ${{k==4||k==6?'stroke-dasharray="6 3"':k==3?'stroke-dasharray="2 3"':''}} opacity="0.8"><title>${{esc(D.K[k])}}${{e[3]>=0?': '+esc(D.X[e[3]]):''}}</title></path>`}}
 for(const cd of cards){{const p=part(cd.cols[0]);const col=D.C[p.srv]||'#5F6B73';const meta=D.O[cd.o]||{{}};
  s+=`<g><rect x="${{cd.x}}" y="${{cd.y}}" width="${{CW}}" height="${{cd.h}}" rx="6" fill="var(--card)" stroke="${{col}}" stroke-width="1.5"/>`+
  `<rect x="${{cd.x}}" y="${{cd.y}}" width="${{CW}}" height="${{HH-6}}" rx="6" fill="${{col}}"/><rect x="${{cd.x}}" y="${{cd.y+HH-14}}" width="${{CW}}" height="8" fill="${{col}}"/>`+
  `<text x="${{cd.x+8}}" y="${{cd.y+15}}" font-size="11" style="fill:#fff" font-weight="700">${{esc((D.L[p.srv]||p.srv))}}${{meta.k?' · '+esc(meta.k):''}}${{meta.bi?' · '+meta.bi.length+' BI':''}}</text>`+
  `<text x="${{cd.x+8}}" y="${{cd.y+29}}" font-size="11.5" style="fill:#fff" font-family="DM Mono,monospace">${{esc(p.oname.length>34?p.oname.slice(0,33)+'…':p.oname)}}<title>${{esc(cd.o)}}${{meta.bi?'\\n'+esc(meta.bi.join('\\n')):''}}</title></text>`;
  cd.cols.forEach((n,k)=>{{const yy=cd.y+HH+k*RH;const sel=n==c;s+=`<g class="cr" data-n="${{n}}" style="cursor:pointer"><rect x="${{cd.x+3}}" y="${{yy}}" width="${{CW-6}}" height="${{RH-2}}" rx="3" fill="${{sel?'#FF3621':'transparent'}}" fill-opacity="${{sel?0.18:0}}"/>`+
   `<text x="${{cd.x+10}}" y="${{yy+13}}" font-size="12" font-family="DM Mono,monospace" ${{sel?'font-weight="700"':''}}>${{esc(part(n).col)}}</text></g>`}});s+='</g>'}}
 s+='</svg>';const cv=document.getElementById('canvas');cv.innerHTML=s;
 cv.querySelectorAll('.cr').forEach(g=>g.addEventListener('click',()=>draw(+g.dataset.n)));
 const nu=[...lay.values()].filter(v=>v<0).length,nd=[...lay.values()].filter(v=>v>0).length,srvs=new Set([...lay.keys()].map(n=>part(n).srv));
 document.getElementById('info').innerHTML=`<b><code>${{esc(ids[c])}}</code></b>: ${{nu}} upstream and ${{nd}} downstream columns within ${{depth}} hops, across ${{srvs.size}} server(s)/projects.`;
 document.getElementById('q').value=ids[c];
 const el=pos.get(c);if(el){{cv.scrollLeft=Math.max(0,el.x-cv.clientWidth/2+CW/2)}}}}
const q=document.getElementById('q'),sug=document.getElementById('sug');
q.addEventListener('input',()=>{{const v=q.value.toLowerCase().trim();if(v.length<3){{sug.style.display='none';return}}const r=[];for(let i=0;i<ids.length&&r.length<40;i++)if(ids[i].includes(v))r.push(i);
 sug.innerHTML=r.map(i=>`<div data-i="${{i}}">${{esc(ids[i])}}</div>`).join('')||'<div>No match</div>';sug.style.display='block';sug.style.top=(q.offsetTop+q.offsetHeight+2)+'px';sug.style.left=q.offsetLeft+'px'}});
sug.addEventListener('click',e=>{{const i=e.target.dataset.i;if(i!==undefined){{sug.style.display='none';draw(+i)}}}});
document.addEventListener('click',e=>{{if(!sug.contains(e.target)&&e.target!==q)sug.style.display='none'}});
['dir','depth','flt'].forEach(id=>document.getElementById(id).addEventListener('change',()=>draw(cur)));
document.querySelectorAll('[data-pick]').forEach(b=>b.addEventListener('click',ev=>{{ev.preventDefault();document.querySelector('nav [data-tab=explore]').click();draw(+b.dataset.pick)}}));
document.querySelectorAll('nav button').forEach(b=>b.addEventListener('click',()=>{{document.querySelectorAll('nav button').forEach(x=>x.setAttribute('aria-selected',x===b));
 document.querySelectorAll('.panel').forEach(p=>p.classList.toggle('on',p.id==='p-'+b.dataset.tab))}}));
draw(D.start);
</script></body></html>"""
os.makedirs(os.path.dirname(OUT), exist_ok=True); open(OUT, "w").write(page)
print(OUT, f"{len(page)/1e6:.1f} MB", "examples:", [ids[i] for _, i in examples[:3]])
