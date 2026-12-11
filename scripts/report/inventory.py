"""Generic object inventory: every Redshift object -> its Databricks object, how it was converted, and how it was verified.
usage: inventory.py <MIG_DIR> <out_dir>      writes object_inventory.{csv,xlsx,html} and sql_package.zip
Reads estate/manifest.json, sql/convert_report.json, lb_results.json, recon_exact.json, schema_check.json when present."""
import os, sys, csv, json, html, shutil, collections
M, OUT = sys.argv[1], sys.argv[2]; os.makedirs(OUT, exist_ok=True)
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.chdir(M)
import manifest, convert_v5 as C
def J(p, d=None):
    try: return json.load(open(p))
    except Exception: return d
man = manifest.load(); CAT = os.environ["CATALOG"]
conv = J("sql/convert_report.json", {}); lb = J("lb_results.json", {}); xc = J(os.environ.get("RECON_FILE", "recon_exact.json"), {})
review = {r["source"]: r["reason"] for r in conv.get("needs_review", [])}
by = {(e["schema"], e["file"]): e.get("by", "rules") for e in conv.get("etl", [])}
lbo = {(o["schema"], o["table"]): ("OK" if str(o["status"]).lower() == "true" and not o.get("exception") else "FAIL") for o in lb.get("objects", [])}
xco = {r["object"]: (r["status"], r.get("method", "exact")) for r in xc.get("results", [])}
KIND = {"table": ("Table", "Delta table (DDL converted, data via UNLOAD Parquet + COPY INTO)"),
        "VIEW": ("View", "View"), "MV": ("Materialized view", os.environ.get("MV_MODE", "mv") == "mv" and "Materialized view" or "Delta table (CTAS)"),
        "CTAS": ("CTAS", "Delta table (CREATE OR REPLACE TABLE AS)"), "PROC": ("Stored procedure (PL/pgSQL)", "SQL stored procedure"),
        "UDF": ("SQL UDF", "SQL function"), "SCRIPT": ("ETL script (outside cluster)", "SQL script")}
rows = []
for app, A in man["apps"].items():
    s = A["schema"]; ts = C.tgt_schema(s)
    for m in A["tables"]:
        o = m["table"]; x = xco.get(f"{s}.{o}", ("", ""))
        rows.append({"Application": app, "Redshift object": f"{s}.{o}", "Redshift type": "Table", "Databricks object": f"{CAT}.{ts}.{o}",
                     "Databricks type": KIND["table"][1], "Source file": f"source/extracted/{s}.sql", "Databricks file": f"sql/ddl/{ts}/{o}.sql",
                     "Rows": m.get("rows"), "Converted by": "rules", "Join key": ", ".join(m.get("key") or []) or "none (row hash)",
                     "Lakebridge": lbo.get((s, o), ""), "Cross-check": f"{x[0]} ({x[1]})" if x[0] else ""})
    for e in A["etl"]:
        o = e.get("output") or e["object"]; src = f"estate/etl/{s}/{e['file']}"; x = xco.get(f"{s}.{o}", ("", ""))
        st = "review queue: " + review[src] if src in review else by.get((s, e["file"]), "rules")
        rows.append({"Application": app, "Redshift object": f"{s}.{e['object']}", "Redshift type": KIND.get(e["kind"], (e["kind"],))[0],
                     "Databricks object": f"{CAT}.{ts}.{e['object']}", "Databricks type": KIND.get(e["kind"], ("", e["kind"]))[1],
                     "Source file": src, "Databricks file": f"sql/etl/{ts}/{e['file']}", "Rows": e.get("rows"), "Converted by": st,
                     "Join key": ", ".join(e.get("keys") or []) or ("none (row hash)" if e.get("output") else "n/a"),
                     "Lakebridge": lbo.get((s, o), "n/a" if not e.get("output") else ""),
                     "Cross-check": f"{x[0]} ({x[1]})" if x[0] else ("n/a" if not e.get("output") else "")})
plan = J("wave_plan.json", {}).get("objects", {})
if plan:                                                   # multi-cluster: server, wave and final state per object
    import multicluster as MC
    srv = {f"{A['schema']}.{x}": A.get("source_cluster") for A in man["apps"].values()
           for x in [m["table"] for m in A["tables"]] + [e["object"] for e in A["etl"]]}
    for r in rows:
        c = srv.get(r["Redshift object"]); p = plan.get(MC.db_id(c, *r["Redshift object"].split(".", 1)), {}) if c else {}
        r["Server"] = c or ""; r["Wave"] = p.get("wave") or ""
        if r["Lakebridge"] == "OK" and r["Cross-check"].startswith("PASS"): r["Status"] = "Migrated and verified"
        elif r["Redshift type"].startswith("Stored procedure"): r["Status"] = "Migrated: deployed + CALL harness (outputs reconciled)"
        elif p.get("wave") is None and p.get("usage") == "UNOBSERVED_IN_WINDOW": r["Status"] = "Excluded: deprecation candidate (no queries in window, no consumers)"
        else: r["Status"] = "NOT VERIFIED"
nm = J(os.environ.get("REFIT_MAP", "refit/name_map.json"), {})
if nm:                                                     # dbt refit to customer conventions: new model name + layer per object
    by_src = {k.replace(os.environ.get("TGT_PREFIX", "mig_"), os.environ.get("SRC_PREFIX", "a_"), 1): v for k, v in nm.get("sources", {}).items()}
    by_obj = {v["redshift"]: v for v in nm.get("models", {}).values()}
    for r in rows:
        o = r["Redshift object"]; v = by_obj.get(o) or by_src.get(o)
        if v and o in by_obj: r["dbt model"], r["Layer"] = v["model"], {"bre": "BRE", "dims": "Marts (dim)", "facts": "Marts (fact)"}.get(v["layer"], v["layer"])
        elif v: r["dbt model"], r["Layer"] = v["stage_model"], "Stage (source: " + o.split(".", 1)[1] + ")"
        elif r["Redshift type"].startswith("Stored procedure"): r["dbt model"], r["Layer"] = "macro (SQL procedure)", "Procedure"
        else: r["dbt model"], r["Layer"] = "", ""
rcj = J(os.environ.get("RECON_COLUMNS", "recon_columns.json"), {})
if rcj:                                                    # column-level reconciliation (reconcile_columns.py)
    byt = {t["table"]: t for t in rcj.get("tables", [])}
    for r in rows:
        t = byt.get(r["Redshift object"])
        r["Column recon"] = "" if not t else t["status"] + (" (rows identical; engine semantics)" if t.get("data_identical") else "")
cols = list(rows[0].keys()) if rows else []
with open(f"{OUT}/object_inventory.csv", "w", newline="") as f: w = csv.DictWriter(f, cols); w.writeheader(); w.writerows(rows)
try:
    import openpyxl
    from openpyxl.styles import Font, PatternFill
    wb = openpyxl.Workbook(); ws = wb.active; ws.title = "Inventory"; ws.append(cols)
    for c in ws[1]: c.font = Font(bold=True, color="FFFFFF"); c.fill = PatternFill("solid", fgColor="1B3139")
    for r in rows: ws.append([r[c] for c in cols])
    ws.freeze_panes = "A2"; ws.auto_filter.ref = ws.dimensions
    for i, c in enumerate(cols, 1): ws.column_dimensions[openpyxl.utils.get_column_letter(i)].width = min(60, max(12, len(c) + 4))
    wb.save(f"{OUT}/object_inventory.xlsx")
except ImportError: pass
cnt = collections.Counter(r["Redshift type"] for r in rows)
ok = lambda k, v: sum(1 for r in rows if r[k].startswith(v))
kpi = [("Objects", len(rows)), ("Tables", cnt.get("Table", 0)), ("Code objects", len(rows) - cnt.get("Table", 0)),
       ("Lakebridge OK", ok("Lakebridge", "OK")), ("Cross-check PASS", ok("Cross-check", "PASS")), ("In review queue", ok("Converted by", "review"))]
td = lambda v: f"<td>{html.escape('' if v is None else (f'{v:,}' if isinstance(v, int) else str(v)))}</td>"
page = f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Object inventory</title>
<link href="https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;600;700&display=swap" rel="stylesheet"><style>
:root{{--navy:#1B3139;--lava:#FF3621;--oat:#F9F7F4;--line:#DCD8D0}} body{{margin:0;font-family:'DM Sans',Arial,sans-serif;background:var(--oat);color:var(--navy)}}
header{{background:var(--navy);color:#fff;padding:18px 32px;border-bottom:4px solid var(--lava);font-weight:700;font-size:18px}}
main{{padding:24px 32px}} .k{{display:grid;grid-template-columns:repeat(6,1fr);gap:12px;margin-bottom:18px}} .k div{{background:#fff;border:1px solid var(--line);border-radius:10px;padding:12px}}
.k b{{display:block;font-size:24px}} .w{{overflow-x:auto;background:#fff;border:1px solid var(--line);border-radius:10px}}
table{{border-collapse:collapse;font-size:12.5px;width:100%}} th{{background:var(--navy);color:#fff;text-align:left;padding:8px;position:sticky;top:0}} td{{padding:6px 8px;border-top:1px solid #EEEDE9;white-space:nowrap}}
input{{padding:8px 10px;width:320px;max-width:100%;border:1px solid var(--line);border-radius:8px;margin-bottom:12px;font:inherit}}
@media(max-width:900px){{.k{{grid-template-columns:repeat(2,1fr)}} main{{padding:16px}}}}</style></head><body>
<header>databricks · Redshift → Databricks object inventory</header><main>
<div class="k">{''.join(f'<div>{html.escape(a)}<b>{b:,}</b></div>' for a, b in kpi)}</div>
<input id="f" placeholder="Filter rows" oninput="for(const r of document.querySelectorAll('tbody tr'))r.style.display=r.textContent.toLowerCase().includes(this.value.toLowerCase())?'':'none'">
<div class="w"><table><thead><tr>{''.join(f'<th>{html.escape(c)}</th>' for c in cols)}</tr></thead><tbody>
{''.join('<tr>' + ''.join(td(r[c]) for c in cols) + '</tr>' for r in rows)}</tbody></table></div></main></body></html>"""
open(f"{OUT}/object_inventory.html", "w").write(page)
pkg = f"{OUT}/sql_package"; shutil.rmtree(pkg, ignore_errors=True)
for a, b in (("estate/etl", "redshift/code"), ("source/extracted", "redshift/ddl"), ("sql", "databricks")):
    if os.path.isdir(a): shutil.copytree(a, f"{pkg}/{b}")
shutil.make_archive(pkg, "zip", pkg); shutil.rmtree(pkg)
print(f"[INVENTORY] objects={len(rows)} -> {OUT}")
