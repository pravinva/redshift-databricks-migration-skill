"""POC: copy a migrated Databricks table and plant known defects, so the hash reconciliation can be shown finding,
locating and explaining each one. Writes only to <CATALOG>.<TGT_PREFIX>poc; Redshift and the migrated tables are untouched.

usage: seed_recon_defects.py <tgt_schema.table> [--key id]      e.g. g1_conf_claim.cc_check
Prints the planted defects and writes metadata/recon_defects_planted.json (the answer key)."""
import argparse, json, os, dbsql

ap = argparse.ArgumentParser(); ap.add_argument("table"); ap.add_argument("--key", default="id"); a = ap.parse_args()
CAT, TP = os.environ["CATALOG"], os.environ.get("TGT_PREFIX", "")
src = f"{CAT}.{a.table}"; sch = f"{CAT}.{TP}poc"; name = a.table.split(".")[-1] + "_defects"; dst = f"{sch}.{name}"; k = a.key
dbsql.sql(f"CREATE SCHEMA IF NOT EXISTS {sch} COMMENT 'Hash reconciliation POC: copies with planted defects'")
dbsql.sql(f"CREATE OR REPLACE TABLE {dst} TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported') AS SELECT * FROM {src}")
lo = int(dbsql.sql(f"SELECT MIN({k}) FROM {src}")[1][0][0])
ids = lambda a_, b_: f"{k} BETWEEN {lo + a_} AND {lo + b_}"
nulls = [r[0] for r in dbsql.sql(f"SELECT {k} FROM {src} WHERE name IS NULL ORDER BY {k} LIMIT 3")[1]]
plant = [
    ("trailing_blanks", "name", 5, f"UPDATE {dst} SET name = name || '  ' WHERE {ids(100, 104)} AND name IS NOT NULL", "representational"),
    ("empty_vs_null", "name", len(nulls), f"UPDATE {dst} SET name = '' WHERE {k} IN ({','.join(nulls)})", "representational (decide which is right)"),
    ("letter_case", "category", 3, f"UPDATE {dst} SET category = upper(category) || '' WHERE {ids(200, 202)} AND category <> upper(category)", "check the conversion"),
    ("float_precision", "score", 4, f"UPDATE {dst} SET score = score + 1e-10 WHERE {ids(300, 303)} AND score IS NOT NULL", "representational"),
    ("value_difference", "amount", 2, f"UPDATE {dst} SET amount = amount + 0.01 WHERE {ids(400, 401)} AND amount IS NOT NULL", "real defect"),
    ("value_difference", "event_ts", 2, f"UPDATE {dst} SET event_ts = event_ts + INTERVAL 10 HOURS WHERE {ids(500, 501)} AND event_ts IS NOT NULL", "real defect (time-zone shift)"),
    ("missing_in_target", None, 2, f"DELETE FROM {dst} WHERE {ids(600, 601)}", "real defect"),
    ("extra_in_target", None, 1, f"INSERT INTO {dst} SELECT * FROM {src} WHERE {k} = {lo + 700}", "real defect (duplicate row)"),
]
log = []
for cause, col, n, stmt, verdict in plant:
    dbsql.sql(stmt); log.append({"defect": cause, "column": col, "rows": n, "verdict": verdict, "sql": stmt})
    print(f"  planted {cause:18s} {col or '-':10s} {n} rows  ({verdict})")
os.makedirs("metadata", exist_ok=True)
json.dump({"source": src, "copy": dst, "key": k, "planted": log}, open("metadata/recon_defects_planted.json", "w"), indent=1)
print("copy:", dst)
