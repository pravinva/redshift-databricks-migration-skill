import html, os
e = html.escape
def n(x): return f"{int(x):,}"
def code(s): return f"<code>{e(s)}</code>"
def pill(ok, txt=None): return f'<span class="pill {"ok" if ok else "bad"}">{"✓" if ok else "✗"} {txt or ("PASS" if ok else "FAIL")}</span>'
def table(head, rows, cls="", widths=None):
    cg = "".join(f'<col style="width:{w}">' for w in widths) if widths else ""
    h = "".join(f"<th>{c}</th>" for c in head)
    b = "".join("<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in rows)
    return f'<table class="{cls}"><colgroup>{cg}</colgroup><thead><tr>{h}</tr></thead><tbody>{b}</tbody></table>'
def section(num, title, body, cls=""):
    return f'<section class="{cls}"><h2><span class="num">{num:02d}</span>{e(title)}</h2>{body}</section>'
def read(p): return open(os.path.join(M, p)).read().strip()

LOGO = """<svg class="logo" viewBox="0 0 40 40" xmlns="http://www.w3.org/2000/svg">
<path d="M20 4 L36 13 L20 22 L4 13 Z" fill="#FF3621"/>
<path d="M4 19 L20 28 L36 19 L36 24 L20 33 L4 24 Z" fill="#FF3621" opacity="0.9"/>
<path d="M4 29 L20 38 L36 29 L36 31 L20 40 L4 31 Z" fill="#FF3621" opacity="0.8"/></svg>"""

CSS = """
@page { size: A4; margin: 20mm 15mm 18mm 15mm;
  @top-left { content: "Redshift → Databricks live migration"; font: 7.5pt 'DM Sans'; color:#5A6F77 }
  @top-right { content: "databricks"; font: 700 9pt 'DM Sans'; color:#FF3621 }
  @bottom-left { content: "Databricks Autonomous Migration Agent · 28 Nov 2026"; font: 7.5pt 'DM Sans'; color:#5A6F77 }
  @bottom-right { content: "Page " counter(page) " of " counter(pages); font: 7.5pt 'DM Sans'; color:#5A6F77 } }
@page cover { margin: 0; @top-left{content:none} @top-right{content:none} @bottom-left{content:none} @bottom-right{content:none} }
@page wide { size: A4 landscape; margin: 14mm 13mm 14mm 13mm; }
html { font-family: 'DM Sans', Arial, sans-serif; color:#1B3139; font-size: 8.6pt; line-height: 1.45 }
.cover { page: cover; background:#1B3139; color:#fff; height: 297mm; padding: 26mm 18mm 0 18mm; box-sizing:border-box; position:relative; page-break-after: always }
.cover .brandrow { display:flex; align-items:center; gap: 2.5mm; font-weight:700; font-size: 15pt; letter-spacing:-0.3pt }
.logo { width: 7mm; height: 7mm }
.cover .kicker { margin-top: 70mm; color:#FF8A6B; font-weight:700; letter-spacing: 1.6pt; font-size: 8pt; text-transform: uppercase }
.cover h1 { font-size: 27pt; line-height: 1.12; margin: 4mm 0 4mm; font-weight:700 }
.cover .lede { color:#D5DEE1; font-size: 11pt; line-height:1.45; max-width: 170mm }
.cover .facts { display:flex; gap: 11mm; margin-top: 10mm }
.cover .facts .k { color:#AFC0C6; font-size: 8pt } .cover .facts .v { font-size: 10pt; margin-top: 1mm }
.cover .mono { font-family:'DM Mono', monospace; }
.cover .toc { margin-top: 16mm; columns: 2; column-gap: 12mm; font-size: 8.6pt; color:#E7ECEE }
.cover .toc div { margin: 1.3mm 0 } .cover .toc b { color:#FF6A4A; font-family:'DM Mono'; font-weight:400; margin-right: 3mm }
.cover .bar { position:absolute; left:0; right:0; bottom:0; height: 2.2mm; background:#FF3621 }
h2 { font-size: 15pt; margin: 0 0 4mm; padding-bottom: 2.2mm; border-bottom: 1.2px solid #E4E0D9; display:flex; align-items:center; gap: 3mm; page-break-after: avoid }
h2 .num { background:#FF3621; color:#fff; font-family:'DM Mono'; font-size: 9pt; padding: 0.8mm 1.8mm; border-radius: 1mm; font-weight:500 }
h3 { font-size: 10.5pt; margin: 5mm 0 2mm; page-break-after: avoid }
section { margin-bottom: 8mm } section.break { page-break-before: always }
section.wide { page: wide; page-break-before: always }
p { margin: 1.6mm 0 2.4mm }
code, .mono { font-family:'DM Mono', monospace; font-size: 7.6pt }
p code, li code, td code { background:#F1EFEA; padding: 0.2mm 0.8mm; border-radius: 0.6mm }
table { width:100%; border-collapse: collapse; margin: 2mm 0 4mm; font-size: 7.7pt; page-break-inside:auto }
thead { display: table-header-group } tr { page-break-inside: avoid }
th { background:#1B3139; color:#fff; text-align:left; font-weight:500; padding: 2mm 2mm }
td { padding: 1.8mm 2mm; border-bottom: 1px solid #ECE9E3; vertical-align: top }
tbody tr:nth-child(even) td { background:#F9F7F4 }
td.r, th.r { text-align:right } .num td:nth-child(n+2) { text-align: right; font-family:'DM Mono' }
td b { font-weight:700 }
.hl { background:#FFEDE8 !important }
.pill { font-family:'DM Mono'; font-size: 6.8pt; font-weight:500; padding: 0.3mm 1.5mm; border-radius: 1.5mm; white-space:nowrap }
.pill.ok { background:#E3F5EE; color:#00875A } .pill.bad { background:#FFE5DE; color:#D42A10 } .pill.na { background:#EEEDE9; color:#5A6F77 }
.kpis { display:flex; gap: 3mm; margin: 2mm 0 5mm }
.kpi { flex:1; background:#F6F4F0; border-radius: 1.6mm; border-top: 1mm solid #1B3139; padding: 3mm 3mm 3.5mm }
.kpi.green { border-top-color:#00A972 } .kpi.red { border-top-color:#FF3621 }
.kpi .l { font-size: 6.6pt; letter-spacing: 1pt; text-transform: uppercase; color:#5A6F77; font-weight:700 }
.kpi .v { font-size: 17pt; font-weight:700; margin: 1mm 0 0.6mm } .kpi.green .v { color:#00875A }
.kpi .s { font-size: 7pt; color:#5A6F77; line-height: 1.3 }
.callout { background:#F6F4F0; border-left: 1.2mm solid #FF3621; padding: 3mm 4mm; border-radius: 0 1.5mm 1.5mm 0; margin: 3mm 0 }
.flow { display:flex; align-items:center; gap: 2.5mm; margin: 2mm 0 4mm }
.flow .card { flex:1; min-height: 24mm; border: 1.2px solid #D9D5CD; border-radius: 1.6mm; padding: 3mm }
.flow .card.mid { flex:1.25; border-color:#FF3621; background:#FFF3EF }
.flow .arrow { color:#FF3621; font-size: 13pt; font-weight:700 }
.flow .k { font-size: 6.6pt; letter-spacing: 1pt; font-weight:700; color:#5A6F77 } .flow .t { font-weight:700; font-size: 10pt; margin: 0.8mm 0 } .flow .d { color:#5A6F77; font-size:7.4pt }
.timeline { border-left: 1.4px solid #E4E0D9; margin-left: 1.5mm; padding-left: 0 }
.ev { position:relative; padding: 0 0 3.2mm 6mm; display:flex; gap: 4mm }
.ev:before { content:""; position:absolute; left: -1.35mm; top: 0.8mm; width: 2.5mm; height: 2.5mm; border-radius: 50%; background:#FF3621 }
.ev .t { font-family:'DM Mono'; color:#5A6F77; width: 11mm; flex: none } .ev .b b { display:block }
.note { color:#5A6F77; font-size: 7.4pt }
.cols2 { columns: 2; column-gap: 8mm } .cols2 li { break-inside: avoid }
ol, ul { margin: 1mm 0 3mm; padding-left: 5mm } li { margin: 0.8mm 0 }
pre { background:#13262E; color:#E6EEF0; font-family:'DM Mono'; font-size: 6.7pt; line-height:1.42; padding: 3mm 3.5mm; border-radius: 0 0 1.5mm 1.5mm; white-space: pre-wrap; margin: 0 0 4mm }
.codehdr { background:#1B3139; color:#fff; font-size: 7.4pt; padding: 1.6mm 3.5mm; border-radius: 1.5mm 1.5mm 0 0; margin-top: 3mm; page-break-after: avoid }
.red { color:#D42A10 } .muted { color:#5A6F77 }
.arch { width: 100%; }
"""

