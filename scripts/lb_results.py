"""Summarise Lakebridge results from <CATALOG>.<RECON_SCHEMA> (latest run per object for REPORT_TYPE, default data). usage: lb_results.py <out.json>"""
import os, sys, json, dbsql
C, R = os.environ["CATALOG"], os.environ["RECON_SCHEMA"]
cols, rows = dbsql.sql(f"""WITH m AS (SELECT recon_table_id, source_table.schema s, source_table.table_name t, start_ts,
  row_number() OVER (PARTITION BY source_table.schema, source_table.table_name ORDER BY start_ts DESC) rn FROM {C}.{R}.main WHERE report_type = '{os.environ.get("REPORT_TYPE", "data")}')
SELECT m.s, m.t, x.recon_metrics.row_comparison.missing_in_source, x.recon_metrics.row_comparison.missing_in_target,
       x.recon_metrics.column_comparison.absolute_mismatch, x.run_metrics.status, x.run_metrics.exception_message
FROM m JOIN {C}.{R}.metrics x USING (recon_table_id) WHERE rn = 1""")
per = [dict(zip(["schema", "table", "missing_in_source", "missing_in_target", "mismatch", "status", "exception"], r)) for r in rows]
ok = sum(1 for p in per if str(p["status"]).lower() == "true" and not p["exception"])
json.dump({"totals": {"objects": len(per), "ok": ok}, "objects": per}, open(sys.argv[1], "w"), indent=1)
print(f"lakebridge objects={len(per)} ok={ok}")
