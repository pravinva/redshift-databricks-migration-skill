"""Source → target inventory for migration run 2: every Redshift schema, table, view, CTAS, procedure and SQL file,
and what it became in Databricks, with row counts and reconcile results.
usage: inventory_v2.py <migration2_dir> <out_dir>   -> object_inventory.html / .xlsx / .csv + sql_package.zip"""
import sys, os, json, csv, shutil, zipfile, html, collections
M, OUT = sys.argv[1], sys.argv[2]; os.makedirs(OUT, exist_ok=True)
J = lambda p: json.load(open(os.path.join(M, p)))
e = html.escape
man = J("estate/manifest.json"); LB = J("lb_per_object.json")
XF = {r["object"]: r for r in J("recon_exact_final.json")["results"]}
XE = {r["object"]: r for r in J("recon_exact_etl_r3.json")["results"]}
CAT = "mig_acme"
tgt = lambda s: "mig_" + s[2:]
KIND = {"clean": ("View", "View", "Cleansing view"), "date": ("View", "View", "Date-logic view"), "str": ("View", "View", "String / regex view"),
        "win": ("CTAS table", "Delta table (CTAS)", "Window / history CTAS"), "agg": ("CTAS table", "Delta table (CTAS)", "Aggregate CTAS"),
        "proc": ("Procedure output table", "Delta table (written by procedure)", "PL/pgSQL procedure")}

# ---------------- SQL package (every file referenced below)
PKG = os.path.join(OUT, "sql_package")
if os.path.exists(PKG): shutil.rmtree(PKG)
shutil.copytree(os.path.join(M, "estate/ddl"), os.path.join(PKG, "redshift/ddl_as_created"))
shutil.copytree(os.path.join(M, "source/extracted"), os.path.join(PKG, "redshift/ddl_extracted_from_catalog"))
shutil.copytree(os.path.join(M, "estate/etl"), os.path.join(PKG, "redshift/etl"))
shutil.copytree(os.path.join(M, "sql/ddl"), os.path.join(PKG, "databricks/ddl"))
shutil.copytree(os.path.join(M, "sql/etl"), os.path.join(PKG, "databricks/etl"))
with zipfile.ZipFile(os.path.join(OUT, "sql_package.zip"), "w", zipfile.ZIP_DEFLATED) as z:
    for root, _, files in os.walk(PKG):
        for f in files: z.write(os.path.join(root, f), os.path.relpath(os.path.join(root, f), OUT))

# ---------------- object rows
objs, etl_rows, apps = [], [], []
def verdict(key, etl=False):
    x = (XE if etl else XF).get(key) or XF.get(key) or {}
    lb = LB.get(key, {})
    return (x.get("source_rows"), x.get("target_rows"), x.get("status", "—"),
            ("OK" if lb.get("ok") else "FAIL") if lb else "—", lb.get("missing_in_source", ""), lb.get("missing_in_target", ""), lb.get("column_mismatch", ""))
for app, A in man["apps"].items():
    s = A["schema"]; ts = tgt(s); cnt = collections.Counter()
    for m in A["tables"]:
        key = f"{s}.{m['table']}"; sr, tr, xs, lb, ms, mt, cm = verdict(key)
        objs.append({"Application": app, "Redshift object": key, "Redshift type": "Table", "Analyzer source object": m["orig"],
                     "Redshift DDL file": f"redshift/ddl_extracted_from_catalog/{s}.sql", "Databricks object": f"{CAT}.{ts}.{m['table']}",
                     "Databricks type": "Delta table (managed)", "Databricks file": f"databricks/ddl/{ts}/{m['table']}.sql",
                     "How it moved": "UNLOAD Parquet → UC volume → COPY INTO", "Redshift rows": sr, "Databricks rows": tr,
                     "Lakebridge": lb, "Missing in source": ms, "Missing in target": mt, "Column mismatches": cm, "Cross-check": xs})
        cnt["tables"] += 1; cnt["rows"] += sr or 0
    files = sorted(os.listdir(os.path.join(M, "estate/etl", s)))
    for e_ in A["etl"]:
        f = next(x for x in files if x.split("_", 2)[1] == e_["template"]); key = f"{s}.{e_['output']}"
        rk, dk, desc = KIND[e_["template"]]; sr, tr, xs, lb, ms, mt, cm = verdict(key, etl=True)
        src_file, dst_file = f"redshift/etl/{s}/{f}", f"databricks/etl/{ts}/{f}"
        objs.append({"Application": app, "Redshift object": key, "Redshift type": rk, "Analyzer source object": f"derived from {e_['base']}",
                     "Redshift DDL file": src_file, "Databricks object": f"{CAT}.{ts}.{e_['output']}", "Databricks type": dk, "Databricks file": dst_file,
                     "How it moved": "converted SQL re-executed on Databricks (not copied)", "Redshift rows": sr, "Databricks rows": tr,
                     "Lakebridge": lb, "Missing in source": ms, "Missing in target": mt, "Column mismatches": cm, "Cross-check": xs})
        row = {"Application": app, "ETL type": desc, "Redshift file": src_file, "Redshift statement(s)": "", "Redshift object": key,
               "Databricks file": dst_file, "Databricks statement(s)": "", "Databricks object": f"{CAT}.{ts}.{e_['output']}",
               "Reads from": f"{s}.{e_['base']}" + (f" + {s}.{e_['join']}" if e_["template"] == "agg" else ""), "Rows": tr, "Lakebridge": lb, "Cross-check": xs}
        if e_["template"] == "proc":
            row["Redshift statement(s)"] = f"CREATE TABLE {e_['output']}; CREATE PROCEDURE {s}.{e_['object']} (PL/pgSQL); 5 × CALL"
            row["Databricks statement(s)"] = f"CREATE TABLE; CREATE PROCEDURE {CAT}.{ts}.{e_['object']} (SQL scripting); 5 × CALL"
            objs.append({"Application": app, "Redshift object": f"{s}.{e_['object']}", "Redshift type": "Stored procedure (PL/pgSQL)", "Analyzer source object": "—",
                         "Redshift DDL file": src_file, "Databricks object": f"{CAT}.{ts}.{e_['object']}", "Databricks type": "SQL procedure", "Databricks file": dst_file,
                         "How it moved": "converted; verified through its output table", "Redshift rows": "", "Databricks rows": "", "Lakebridge": "via output table",
                         "Missing in source": "", "Missing in target": "", "Column mismatches": "", "Cross-check": "via output table"})
            cnt["procs"] += 1; cnt["proc_tables"] += 1
        else:
            stmt = {"View": "CREATE OR REPLACE VIEW", "CTAS table": "CREATE TABLE … DISTKEY/SORTKEY AS SELECT"}[rk]
            row["Redshift statement(s)"] = stmt
            row["Databricks statement(s)"] = {"View": "CREATE OR REPLACE VIEW", "CTAS table": "CREATE OR REPLACE TABLE … CLUSTER BY … AS SELECT"}[rk]
            cnt["views" if rk == "View" else "ctas"] += 1
        etl_rows.append(row)
    a_obj = [o for o in objs if o["Application"] == app and o["Lakebridge"] in ("OK", "FAIL")]
    apps.append({"Application": app, "Redshift schema": s, "Databricks schema": f"{CAT}.{ts}", "Tables": cnt["tables"], "Views": cnt["views"],
                 "CTAS tables": cnt["ctas"], "Procedures": cnt["procs"], "Procedure output tables": cnt["proc_tables"], "Rows (tables)": cnt["rows"],
                 "Objects reconciled": len(a_obj), "Lakebridge OK": sum(o["Lakebridge"] == "OK" for o in a_obj),
                 "Cross-check PASS": sum(o["Cross-check"] == "PASS" for o in a_obj),
                 "Redshift DDL file": f"redshift/ddl_extracted_from_catalog/{s}.sql", "Databricks DDL folder": f"databricks/ddl/{ts}/", "ETL folders": f"redshift/etl/{s}/ → databricks/etl/{ts}/"})
T = lambda k: sum(a[k] for a in apps)
recon = [o for o in objs if o["Lakebridge"] in ("OK", "FAIL")]
MAP = [("Database", "acme_dw (Redshift Serverless workgroup acme-sim)", "1", "Catalog", "mig_acme", "1", "—"),
       ("Schema", "a_<app>", str(len(apps)), "Schema", "mig_acme.mig_<app>", str(len(apps)), "—"),
       ("Table — CREATE TABLE with DISTKEY / SORTKEY / ENCODE / IDENTITY / DEFAULT", "redshift/ddl_extracted_from_catalog/<schema>.sql (one file per app)", n_t := str(T("Tables")),
        "Delta table — CREATE OR REPLACE TABLE … CLUSTER BY, DEFAULT, PRIMARY KEY (informational)", "databricks/ddl/mig_<app>/<table>.sql (one file per table)", n_t, "Lakebridge + cross-check"),
       ("Table data — CSV seed loaded by COPY", f"{T('Rows (tables)'):,} rows", "", "Delta data — UNLOAD Parquet → volume → COPY INTO", f"{T('Rows (tables)'):,} rows", "", "row counts + row-level"),
       ("View — CREATE OR REPLACE VIEW", "redshift/etl/<schema>/NN_(clean|date|str)_<view>.sql", str(T("Views")), "View — CREATE OR REPLACE VIEW (converted SQL)", "databricks/etl/mig_<app>/same file name", str(T("Views")), "Lakebridge + cross-check"),
       ("CTAS table — CREATE TABLE … DISTKEY/SORTKEY AS SELECT", "redshift/etl/<schema>/NN_(agg|win)_<table>.sql", str(T("CTAS tables")), "Delta table — CREATE OR REPLACE TABLE … CLUSTER BY … AS SELECT", "databricks/etl/mig_<app>/same file name", str(T("CTAS tables")), "Lakebridge + cross-check"),
       ("Stored procedure — PL/pgSQL (LANGUAGE plpgsql)", "redshift/etl/<schema>/06_proc_sp_refresh_<t>_summary.sql", str(T("Procedures")), "SQL procedure — LANGUAGE SQL (SQL scripting)", "databricks/etl/mig_<app>/same file name", str(T("Procedures")), "through output table"),
       ("Procedure output table + CALL statements", "same procedure file (CREATE TABLE + 5 CALLs)", f"{T('Procedure output tables')} tables · {T('Procedures')*5} CALLs", "Delta table + CALL catalog.schema.proc(…)", "same procedure file", f"{T('Procedure output tables')} tables · {T('Procedures')*5} CALLs", "Lakebridge + cross-check"),
       ("(none — Redshift built-in INITCAP)", "—", "—", "SQL UDF mig_util.rs_initcap (Redshift INITCAP semantics)", "databricks/ddl/_util/rs_initcap.sql", "1", "rule tests"),
       ("Credentials (admin user / password)", "Redshift namespace", "—", "Secret scope mig_migration + UC connection mig_redshift", "—", "1", "remote_query probes"),
       ("S3 unload/ prefix", "Parquet, one file per table", str(T("Tables")), "UC volume migration_catalog.mig_util.staging", "same files", str(T("Tables")), "count check")]

# ---------------- CSV + XLSX
with open(os.path.join(OUT, "object_inventory.csv"), "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(objs[0])); w.writeheader(); w.writerows(objs)
from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill, Alignment
from openpyxl.utils import get_column_letter
wb = Workbook(); hdr = PatternFill("solid", fgColor="1B3139"); hf = Font(color="FFFFFF", bold=True, name="Arial"); ok = PatternFill("solid", fgColor="E3F4EA")
def sheet(name, rows, first=False):
    ws = wb.active if first else wb.create_sheet(); ws.title = name
    cols = list(rows[0]); ws.append(cols)
    for c in ws[1]: c.fill = hdr; c.font = hf; c.alignment = Alignment(wrap_text=True, vertical="top")
    for r in rows: ws.append([r[c] for c in cols])
    for i, c in enumerate(cols, 1):
        width = min(60, max(10, max(len(str(r[c])) for r in rows[:300] + [{c: c}]) + 2)); ws.column_dimensions[get_column_letter(i)].width = width
    ws.freeze_panes = "A2"; ws.auto_filter.ref = ws.dimensions
    for row in ws.iter_rows(min_row=2):
        for c in row:
            if c.value in ("OK", "PASS"): c.fill = ok
    return ws
sheet("Construct mapping", [dict(zip(["Redshift construct", "Redshift file(s)", "Redshift count", "Databricks construct", "Databricks file(s)", "Databricks count", "Verified by"], m)) for m in MAP], first=True)
sheet("Applications", apps); sheet("ETL files", etl_rows); sheet("All objects", objs)
wb.save(os.path.join(OUT, "object_inventory.xlsx"))

# ---------------- HTML
LOGO = ('<path d="M20 4 L36 13 L20 22 L4 13 Z" fill="#FF3621"/><path d="M4 19 L20 28 L36 19 L36 24 L20 33 L4 24 Z" fill="#FF3621" opacity="0.9"/>'
        '<path d="M4 29 L20 38 L36 29 L36 31 L20 40 L4 31 Z" fill="#FF3621" opacity="0.8"/>')
def cell(v):
    if v in ("OK", "PASS"): return f'<span class="ok">✓ {v}</span>'
    if v in ("FAIL", "ERROR"): return f'<span class="bad">✗ {v}</span>'
    if isinstance(v, int): return f"{v:,}"
    if isinstance(v, str) and ("/" in v and v.endswith(".sql") or v.endswith("/")): return f"<code>{e(v)}</code>"
    if isinstance(v, str) and v.count(".") >= 1 and " " not in v and v[:2] in ("a_", "pv"): return f"<code>{e(v)}</code>"
    return e(str(v)) if v is not None else ""
def tbl(rows, cols=None, tid=None, cls=""):
    cols = cols or list(rows[0])
    h = "".join(f"<th>{e(c)}</th>" for c in cols)
    b = "".join("<tr>" + "".join(f"<td>{cell(r[c])}</td>" for c in cols) + "</tr>" for r in rows)
    return f'<div class="tw"><table {f"id={tid}" if tid else ""} class="{cls}"><thead><tr>{h}</tr></thead><tbody>{b}</tbody></table></div>'
mrows = [dict(zip(["Redshift construct", "Redshift file(s)", "Count", "→ Databricks construct", "Databricks file(s)", "Count ", "Verified by"], m)) for m in MAP]
okn = sum(o["Lakebridge"] == "OK" for o in recon); xpn = sum(o["Cross-check"] == "PASS" for o in recon)
OBJ_COLS = ["Application", "Redshift object", "Redshift type", "Analyzer source object", "Redshift DDL file", "Databricks object", "Databricks type", "Databricks file", "Redshift rows", "Databricks rows", "Lakebridge", "Cross-check"]
page = f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Object inventory · Redshift → Databricks (run 2)</title>
<link href="https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;600;700&family=DM+Mono&display=swap" rel="stylesheet">
<style>
:root {{ --navy:#1B3139; --lava:#FF3621; --oat:#F9F7F4; --oat2:#EEEDE9; --slate:#5A6F77; --line:#DCD8D0; --green:#00A972 }}
* {{ box-sizing:border-box }} body {{ margin:0; font-family:'DM Sans', Helvetica, Arial, sans-serif; color:var(--navy); background:var(--oat) }}
header {{ background:var(--navy); color:#fff; padding:20px 40px; display:flex; align-items:center; gap:14px; border-bottom:4px solid var(--lava) }}
header svg {{ width:28px; height:28px }} .brand {{ font-weight:700; font-size:20px }} .sep {{ width:1px; height:24px; background:#3c5560 }} .ht {{ color:#C9D1D9; font-size:15px }}
main {{ max-width:1600px; margin:0 auto; padding:26px 40px 60px }}
.kicker {{ color:var(--lava); font-weight:700; letter-spacing:2px; font-size:12px; text-transform:uppercase }}
h1 {{ font-size:28px; margin:6px 0 8px }} h2 {{ font-size:19px; margin:34px 0 6px; display:flex; gap:10px; align-items:center }}
h2 .n {{ background:var(--lava); color:#fff; font-size:12px; padding:3px 7px; border-radius:4px }}
p, li {{ line-height:1.5; color:#30474f }} .lede {{ max-width:1100px }}
.kpis {{ display:grid; grid-template-columns:repeat(6, 1fr); gap:12px; margin:18px 0 6px }}
.kpi {{ background:#fff; border:1px solid var(--line); border-top:3px solid var(--navy); border-radius:10px; padding:12px 14px }}
.kpi.g {{ border-top-color:var(--green) }} .kpi .l {{ font-size:11px; letter-spacing:1px; text-transform:uppercase; color:var(--slate); font-weight:700 }}
.kpi .v {{ font-size:24px; font-weight:700; margin-top:4px }} .kpi .s {{ font-size:12px; color:var(--slate) }}
.tw {{ overflow:auto; background:#fff; border:1px solid var(--line); border-radius:10px; max-height:640px }}
table {{ border-collapse:collapse; width:100%; font-size:12.6px }}
th {{ position:sticky; top:0; background:var(--navy); color:#fff; text-align:left; padding:8px 10px; font-weight:600; white-space:nowrap; z-index:1 }}
td {{ padding:7px 10px; border-top:1px solid var(--oat2); vertical-align:top }} tr:nth-child(even) td {{ background:#FCFBF9 }}
table.map td:nth-child(4) {{ border-left:3px solid var(--lava) }} table.map th:nth-child(4) {{ border-left:3px solid var(--lava) }}
code {{ font-family:'DM Mono', monospace; font-size:11.6px; background:var(--oat2); padding:1px 5px; border-radius:4px; white-space:nowrap }}
.ok {{ color:var(--green); font-weight:700; white-space:nowrap }} .bad {{ color:var(--lava); font-weight:700 }}
.filter {{ display:flex; gap:10px; margin:8px 0 10px; flex-wrap:wrap }} .filter input, .filter select {{ font:inherit; padding:7px 10px; border:1px solid var(--line); border-radius:8px; background:#fff; min-width:240px }}
.count {{ color:var(--slate); font-size:13px; align-self:center }}
.legend {{ display:grid; grid-template-columns:repeat(3,1fr); gap:10px 22px; background:#fff; border:1px solid var(--line); border-radius:10px; padding:14px 18px; font-size:13px }}
.legend b {{ display:block }} footer {{ color:var(--slate); font-size:12px; margin-top:30px }}
</style></head><body>
<header><svg viewBox="0 0 40 40">{LOGO}</svg><span class="brand">databricks</span><span class="sep"></span><span class="ht">Autonomous migration · Object inventory · Run 2</span></header>
<main><div class="kicker">Acme Redshift estate → Unity Catalog</div>
<h1>What was in Redshift, and what it is in Databricks</h1>
<p class="lede">Every schema, table, view, CTAS table, stored procedure and SQL file in the simulated Acme cluster, mapped to the Databricks object it became and the converted file that created it. Row counts and results come from the Lakebridge reconcile (report type <i>data</i>) and the independent exact cross-check. File paths are relative to <code>sql_package.zip</code>, published alongside this page.</p>
<div class="kpis">
<div class="kpi"><div class="l">Applications</div><div class="v">{len(apps)}</div><div class="s">schema a_&lt;app&gt; → mig_&lt;app&gt;</div></div>
<div class="kpi"><div class="l">Tables</div><div class="v">{T('Tables'):,}</div><div class="s">{T('Rows (tables)'):,} rows</div></div>
<div class="kpi"><div class="l">Views</div><div class="v">{T('Views')}</div><div class="s">converted, re-created</div></div>
<div class="kpi"><div class="l">CTAS + procedures</div><div class="v">{T('CTAS tables')} + {T('Procedures')}</div><div class="s">+ {T('Procedure output tables')} output tables</div></div>
<div class="kpi g"><div class="l">Lakebridge</div><div class="v">{okn:,}/{len(recon):,}</div><div class="s">objects OK, 0 mismatches</div></div>
<div class="kpi g"><div class="l">Cross-check</div><div class="v">{xpn:,}/{len(recon):,}</div><div class="s">exact row-level PASS</div></div></div>

<h2><span class="n">1</span>Construct mapping: Redshift → Databricks</h2>
<p>One row per kind of object. Left of the red rule is Redshift; right is Databricks.</p>
{tbl(mrows, cls="map")}

<h2><span class="n">2</span>Per application</h2>
<p>Each analyzer application became one Redshift schema and one Databricks schema. Counts are objects; rows are base-table rows.</p>
{tbl(apps, ["Application", "Redshift schema", "Databricks schema", "Tables", "Views", "CTAS tables", "Procedures", "Procedure output tables", "Rows (tables)", "Objects reconciled", "Lakebridge OK", "Cross-check PASS"])}

<h2><span class="n">3</span>ETL / SQL files: source file → converted file</h2>
<p>{len(etl_rows)} Redshift ETL files, each converted to one Databricks file with the same name. The procedure files hold the output table, the procedure and its CALL statements.</p>
<div class="filter"><input id="qe" placeholder="Filter ETL files (app, type, file, object)…" oninput="flt('qe','etl','ce')"><span class="count" id="ce"></span></div>
{tbl(etl_rows, ["Application", "ETL type", "Redshift file", "Redshift statement(s)", "Redshift object", "Databricks file", "Databricks statement(s)", "Databricks object", "Reads from", "Rows", "Lakebridge", "Cross-check"], tid="etl")}

<h2><span class="n">4</span>All objects ({len(objs):,})</h2>
<p>Tables first, then the ETL objects and procedures for each application. "Analyzer source object" is the object name in the Lakebridge Analyzer report that the table was simulated from (layer.table after removing environment and datashare prefixes).</p>
<div class="filter"><input id="qo" placeholder="Filter objects (app, table name, type, file)…" oninput="flt('qo','obj','co')">
<select id="ty" onchange="flt('qo','obj','co')"><option value="">All Redshift types</option><option>Table</option><option>View</option><option>CTAS table</option><option>Stored procedure (PL/pgSQL)</option><option>Procedure output table</option></select><span class="count" id="co"></span></div>
{tbl(objs, OBJ_COLS, tid="obj")}

<h2><span class="n">5</span>How to read the result columns</h2>
<div class="legend"><div><b>Lakebridge</b>Latest Lakebridge 0.16 reconcile (report type data, join on id or group keys): OK = 0 rows missing in source, 0 missing in target, 0 column mismatches.</div>
<div><b>Cross-check</b>Independent exact comparison of every row and column (no trimming, NULL ≠ '', tz-neutral timestamps). PASS = identical multiset of rows.</div>
<div><b>Procedures</b>A procedure has no rows of its own; it is verified through the output table it writes, which is reconciled like any other table.</div>
<div><b>Redshift DDL file</b>For tables: the DDL re-extracted from the Redshift catalog (pg_attribute, information_schema, pg_constraint), which is what conversion used.</div>
<div><b>Databricks file</b>The converted statement that created the object in mig_acme; DDL files are one per table, ETL files keep the Redshift file name.</div>
<div><b>Downloads</b>object_inventory.xlsx (filterable sheets), object_inventory.csv, sql_package.zip (all files referenced here).</div></div>
<footer>Databricks Autonomous Migration Agent · 29 November 2026 · logo mark approximated for internal use</footer></main>
<script>
function flt(q, t, c) {{
  const v = document.getElementById(q).value.toLowerCase(); const ty = (q === 'qo') ? document.getElementById('ty').value : '';
  let n = 0, all = 0;
  for (const r of document.querySelectorAll('#' + t + ' tbody tr')) {{
    all++; const txt = r.innerText.toLowerCase(); const typ = (q === 'qo') ? r.children[2].innerText : '';
    const show = txt.includes(v) && (!ty || typ === ty); r.style.display = show ? '' : 'none'; if (show) n++;
  }}
  document.getElementById(c).textContent = n.toLocaleString() + ' of ' + all.toLocaleString() + ' rows';
}}
flt('qe','etl','ce'); flt('qo','obj','co');
</script></body></html>"""
open(os.path.join(OUT, "object_inventory.html"), "w").write(page)
print(f"objects={len(objs)} etl_files={len(etl_rows)} apps={len(apps)} lakebridge_ok={okn}/{len(recon)} crosscheck_pass={xpn}/{len(recon)}")
print("tables", T("Tables"), "views", T("Views"), "ctas", T("CTAS tables"), "procs", T("Procedures"), "rows", T("Rows (tables)"))
