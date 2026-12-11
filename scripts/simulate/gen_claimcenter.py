"""Generate a Guidewire ClaimCenter-style insurance estate for 3 Redshift servers (demo / validation).

usage: python gen_claimcenter.py <outdir> [--servers 3] [--scale 1.0]
Writes the same layout as gen_estate.py (ddl/<schema>.sql, data/<schema>.<table>/part-00.csv.gz, etl/<schema>/NN_*.sql,
manifest.json) plus clusters.json for split_estate.py:
  insurance (core claims)   cc_claim, cc_policy, cc_exposure, cc_reserve_line, cc_claim_handler, cc_coverage
  finance      (financials)    cc_transaction, cc_check, cc_payment, cc_recovery, cc_subrogation
  pop       (supporting)    cc_contact, cc_document, cc_note, cc_activity
Views vw_claims_summary, vw_policy_exposure, vw_reserve_by_type, vw_open_claims_by_handler (+ one per other server),
procedures sp_daily_claims_etl, sp_reserve_calculation, sp_claims_aging_report, SQL UDFs fn_calc_reserve,
fn_claim_age_days, fn_brand_derivation. Deterministic (seeded); foreign keys are consistent across servers.
"""
from __future__ import annotations
import argparse, datetime as dt, gzip, json, os, random
from decimal import Decimal as D

BRANDS = ["Brand A", "Brand B", "Brand F", "Brand D", "Brand C", "Brand G", "Brand E"]
STATES = ["QLD", "NSW", "VIC", "SA", "WA", "TAS", "ACT", "NT"]
CLAIM_STATUS = ["open", "closed", "reopened", "draft"]
LOB = ["Motor", "Home", "Liability", "Commercial", "Travel"]
RESERVE_TYPES = ["indemnity", "expense", "legal", "recovery"]

# table -> (server, [(column, redshift type)], key)
T = {
  "cc_policy": ("insurance", [("policy_id", "BIGINT NOT NULL"), ("policy_number", "VARCHAR(20)"), ("brand_code", "VARCHAR(12)"), ("line_of_business", "VARCHAR(20)"),
                ("state_code", "CHAR(3)"), ("effective_date", "DATE"), ("expiration_date", "DATE"), ("annual_premium", "DECIMAL(12,2)"),
                ("is_active", "BOOLEAN"), ("created_ts", "TIMESTAMP"), ("updated_at", "TIMESTAMP")], ["policy_id"]),
  "cc_claim": ("insurance", [("claim_id", "BIGINT NOT NULL"), ("claim_number", "VARCHAR(20)"), ("policy_id", "BIGINT"), ("handler_id", "INTEGER"),
               ("brand_code", "VARCHAR(12)"), ("claim_status", "VARCHAR(12)"), ("loss_cause", "VARCHAR(40)"), ("loss_date", "DATE"),
               ("report_date", "DATE"), ("close_date", "DATE"), ("total_incurred", "DECIMAL(14,2)"), ("is_litigated", "BOOLEAN"),
               ("description", "VARCHAR(500)"), ("created_ts", "TIMESTAMP"), ("updated_at", "TIMESTAMP"), ("load_date", "DATE")], ["claim_id"]),
  "cc_exposure": ("insurance", [("exposure_id", "BIGINT NOT NULL"), ("claim_id", "BIGINT"), ("coverage_id", "BIGINT"), ("exposure_type", "VARCHAR(30)"),
                  ("exposure_status", "VARCHAR(12)"), ("claimant_name", "VARCHAR(120)"), ("created_ts", "TIMESTAMP")], ["exposure_id"]),
  "cc_reserve_line": ("insurance", [("reserve_line_id", "BIGINT NOT NULL"), ("exposure_id", "BIGINT"), ("reserve_type", "VARCHAR(20)"),
                      ("reserve_amount", "DECIMAL(14,2)"), ("currency_code", "CHAR(3)"), ("set_ts", "TIMESTAMP")], ["reserve_line_id"]),
  "cc_claim_handler": ("insurance", [("handler_id", "INTEGER NOT NULL"), ("handler_name", "VARCHAR(80)"), ("team_name", "VARCHAR(60)"),
                       ("region", "VARCHAR(20)"), ("is_active", "BOOLEAN")], ["handler_id"]),
  "cc_coverage": ("insurance", [("coverage_id", "BIGINT NOT NULL"), ("policy_id", "BIGINT"), ("coverage_code", "VARCHAR(20)"),
                  ("coverage_limit", "DECIMAL(14,2)"), ("deductible", "DECIMAL(10,2)")], ["coverage_id"]),
  "cc_transaction": ("finance", [("transaction_id", "BIGINT NOT NULL"), ("claim_id", "BIGINT"), ("exposure_id", "BIGINT"), ("transaction_type", "VARCHAR(20)"),
                     ("amount", "DECIMAL(14,2)"), ("gst_amount", "DECIMAL(12,2)"), ("transaction_ts", "TIMESTAMP"), ("etl_timestamp", "TIMESTAMP")], ["transaction_id"]),
  "cc_check": ("finance", [("check_id", "BIGINT NOT NULL"), ("claim_id", "BIGINT"), ("payee_name", "VARCHAR(120)"), ("check_amount", "DECIMAL(14,2)"),
               ("issue_date", "DATE"), ("check_status", "VARCHAR(12)")], ["check_id"]),
  "cc_payment": ("finance", [("payment_id", "BIGINT NOT NULL"), ("check_id", "BIGINT"), ("claim_id", "BIGINT"), ("payment_method", "VARCHAR(20)"),
                 ("paid_amount", "DECIMAL(14,2)"), ("paid_ts", "TIMESTAMP"), ("is_recoverable", "BOOLEAN")], ["payment_id"]),
  "cc_recovery": ("finance", [("recovery_id", "BIGINT NOT NULL"), ("claim_id", "BIGINT"), ("recovery_category", "VARCHAR(30)"),
                  ("recovery_amount", "DECIMAL(14,2)"), ("recovered_date", "DATE")], ["recovery_id"]),
  "cc_subrogation": ("finance", [("subrogation_id", "BIGINT NOT NULL"), ("claim_id", "BIGINT"), ("third_party_insurer", "VARCHAR(80)"),
                     ("subrogation_status", "VARCHAR(20)"), ("expected_amount", "DECIMAL(14,2)"), ("opened_date", "DATE")], ["subrogation_id"]),
  "cc_contact": ("retail", [("contact_id", "BIGINT NOT NULL"), ("claim_id", "BIGINT"), ("contact_role", "VARCHAR(30)"), ("first_name", "VARCHAR(60)"),
                 ("last_name", "VARCHAR(60)"), ("email", "VARCHAR(120)"), ("phone", "VARCHAR(20)"), ("state_code", "CHAR(3)"), ("last_modified", "TIMESTAMP")], ["contact_id"]),
  "cc_document": ("retail", [("document_id", "BIGINT NOT NULL"), ("claim_id", "BIGINT"), ("document_type", "VARCHAR(40)"), ("file_name", "VARCHAR(200)"),
                  ("uploaded_ts", "TIMESTAMP")], ["document_id"]),
  "cc_note": ("retail", [("note_id", "BIGINT NOT NULL"), ("claim_id", "BIGINT"), ("author_handler_id", "INTEGER"), ("note_topic", "VARCHAR(40)"),
              ("body", "VARCHAR(1000)"), ("created_ts", "TIMESTAMP")], ["note_id"]),
  "cc_activity": ("retail", [("activity_id", "BIGINT NOT NULL"), ("claim_id", "BIGINT"), ("handler_id", "INTEGER"), ("activity_type", "VARCHAR(40)"),
                  ("due_date", "DATE"), ("completed_ts", "TIMESTAMP"), ("is_overdue", "BOOLEAN")], ["activity_id"]),
}
SCHEMA = {"insurance": "a_cc_core", "finance": "a_cc_financials", "retail": "a_cc_supporting"}
DATABASE = {"insurance": "insurance_dw", "finance": "finance_dw", "retail": "retail_dw"}
APP = {"insurance": "cc_core", "finance": "cc_financials", "retail": "cc_supporting"}

def rows_for(name: str, scale: float) -> int:
    base = {"cc_policy": 2000, "cc_claim": 5000, "cc_exposure": 8000, "cc_reserve_line": 12000, "cc_claim_handler": 60, "cc_coverage": 4000,
            "cc_transaction": 15000, "cc_check": 6000, "cc_payment": 6000, "cc_recovery": 900, "cc_subrogation": 400,
            "cc_contact": 9000, "cc_document": 7000, "cc_note": 10000, "cc_activity": 8000}[name]
    return max(10, int(base * scale))

def value(R: random.Random, table: str, col: str, typ: str, i: int, N: dict) -> object:
    t0 = dt.datetime(2021, 1, 1)
    if col == T[table][2][0]: return i
    if col.endswith("_id"):
        ref = {"policy_id": "cc_policy", "claim_id": "cc_claim", "exposure_id": "cc_exposure", "coverage_id": "cc_coverage", "check_id": "cc_check",
               "handler_id": "cc_claim_handler", "author_handler_id": "cc_claim_handler"}.get(col)
        return R.randint(1, N[ref]) if ref else R.randint(1, 10 ** 6)
    if R.random() < 0.03 and "NOT NULL" not in typ and col not in ("brand_code", "claim_status"): return None
    if col == "brand_code": return R.choice(BRANDS)
    if col == "state_code": return R.choice(STATES)
    if col == "claim_status": return R.choices(CLAIM_STATUS, [5, 10, 1, 1])[0]
    if col == "line_of_business": return R.choice(LOB)
    if col == "reserve_type": return R.choice(RESERVE_TYPES)
    if col == "currency_code": return "AUD"
    if col.endswith("_number"): return f"{col[0].upper()}{i:08d}"
    if col.endswith(("_name", "_role", "_type", "_status", "_topic", "_method", "_category", "_cause", "_code", "region", "third_party_insurer")):
        return f"{col.split('_')[0]}-{R.randint(1, 25):02d}"
    if col == "email": return f"user{i}@example.com"
    if col == "phone": return f"04{R.randint(10000000, 99999999)}"
    if col in ("description", "body"): return R.choice(["Rear-end collision at lights", "Storm damage to roof, water ingress", "Windscreen chip", "Theft from vehicle; police report attached", "Client called: \"please call back\""])
    if col == "file_name": return f"doc_{i}.pdf"
    if typ.startswith("DECIMAL"):
        scale = int(typ.split(",")[1].rstrip(")")); return D(R.randint(0, 5_000_000)) / D(100) if scale == 2 else D(R.randint(0, 10 ** 6))
    if typ == "BOOLEAN": return R.random() < 0.5
    if typ == "DATE": return (t0 + dt.timedelta(days=R.randint(0, 1700))).date()
    if typ == "TIMESTAMP": return t0 + dt.timedelta(seconds=R.randint(0, 1700 * 86400), microseconds=R.randint(0, 999999))
    if typ == "INTEGER": return R.randint(1, 5000)
    return f"v{i}"

def q(v: object) -> str:
    if v is None: return r"\N"
    if isinstance(v, bool): return "t" if v else "f"
    if isinstance(v, str): return '"' + v.replace('"', '""') + '"'
    if isinstance(v, dt.datetime): return v.strftime("%Y-%m-%d %H:%M:%S.%f")
    return str(v)

def views(s: dict) -> dict:
    c, f, p = s["insurance"], s["finance"], s["retail"]
    return {
      "insurance": [
        ("VIEW", "vw_claims_summary", f"""CREATE OR REPLACE VIEW {c}.vw_claims_summary AS
SELECT p.brand_code, p.line_of_business, cl.claim_status, COUNT(*) AS claim_count,
       SUM(NVL(cl.total_incurred, 0)) AS total_incurred, AVG(DATEDIFF(day, cl.loss_date, NVL(cl.close_date, '2025-12-31'::DATE))) AS avg_days_open
FROM {c}.cc_claim cl JOIN {c}.cc_policy p ON p.policy_id = cl.policy_id
GROUP BY p.brand_code, p.line_of_business, cl.claim_status"""),
        ("VIEW", "vw_policy_exposure", f"""CREATE OR REPLACE VIEW {c}.vw_policy_exposure AS
SELECT e.exposure_id, e.claim_id, cl.policy_id, p.policy_number, p.brand_code, e.exposure_type, e.exposure_status,
       DECODE(e.exposure_status, 'status-01', 'Open', 'status-02', 'Closed', 'Other') AS exposure_status_desc
FROM {c}.cc_exposure e JOIN {c}.cc_claim cl ON cl.claim_id = e.claim_id LEFT JOIN {c}.cc_policy p ON p.policy_id = cl.policy_id"""),
        ("VIEW", "vw_reserve_by_type", f"""CREATE OR REPLACE VIEW {c}.vw_reserve_by_type AS
SELECT r.reserve_type, DATE_TRUNC('month', r.set_ts) AS reserve_month, COUNT(*) AS reserve_lines, SUM(r.reserve_amount) AS reserve_amount
FROM {c}.cc_reserve_line r GROUP BY r.reserve_type, DATE_TRUNC('month', r.set_ts)"""),
        ("VIEW", "vw_open_claims_by_handler", f"""CREATE OR REPLACE VIEW {c}.vw_open_claims_by_handler AS
SELECT h.handler_id, h.handler_name, h.team_name, COUNT(cl.claim_id) AS open_claims, MAX(cl.report_date) AS latest_report_date
FROM {c}.cc_claim_handler h LEFT JOIN {c}.cc_claim cl ON cl.handler_id = h.handler_id AND cl.claim_status IN ('open', 'reopened')
GROUP BY h.handler_id, h.handler_name, h.team_name"""),
        ("UDF", "fn_calc_reserve", f"""CREATE OR REPLACE FUNCTION {c}.fn_calc_reserve(DECIMAL(14,2), VARCHAR(20)) RETURNS DECIMAL(14,2) STABLE AS $$
  SELECT CASE WHEN $2 = 'legal' THEN $1 * 1.15 WHEN $2 = 'expense' THEN $1 * 1.05 ELSE $1 END
$$ LANGUAGE sql"""),
        ("UDF", "fn_claim_age_days", f"""CREATE OR REPLACE FUNCTION {c}.fn_claim_age_days(DATE, DATE) RETURNS BIGINT STABLE AS $$
  SELECT DATEDIFF(day, $1, NVL($2, '2025-12-31'::DATE))
$$ LANGUAGE sql"""),
        ("UDF", "fn_brand_derivation", f"""CREATE OR REPLACE FUNCTION {c}.fn_brand_derivation(VARCHAR(12)) RETURNS VARCHAR(20) STABLE AS $$
  SELECT CASE WHEN $1 IN ('Brand A', 'Brand D', 'Brand G') THEN 'Consumer Direct' WHEN $1 IN ('Brand E', 'Brand C') THEN 'Intermediated' ELSE 'Group Brand' END
$$ LANGUAGE sql"""),
        _proc(c, "sp_daily_claims_etl", "cc_claim", "claims_daily_summary", "claim_status", "total_incurred", "updated_at", ["open", "closed", "reopened", "none"]),
        _proc(c, "sp_reserve_calculation", "cc_reserve_line", "reserve_summary", "reserve_type", "reserve_amount", "set_ts", ["indemnity", "legal", "expense", "none"]),
        _proc(c, "sp_claims_aging_report", "cc_claim", "claims_aging_summary", "brand_code", "total_incurred", "report_date", ["Brand A", "Brand B", "Brand F", "none"])],
      "finance": [("VIEW", "vw_payments_by_month", f"""CREATE OR REPLACE VIEW {f}.vw_payments_by_month AS
SELECT DATE_TRUNC('month', pm.paid_ts) AS paid_month, pm.payment_method, COUNT(*) AS payments, SUM(pm.paid_amount) AS paid_amount
FROM {f}.cc_payment pm GROUP BY DATE_TRUNC('month', pm.paid_ts), pm.payment_method"""),
               ("VIEW", "vw_claim_financials", f"""CREATE OR REPLACE VIEW {f}.vw_claim_financials AS
SELECT t.claim_id, SUM(t.amount) AS transacted, SUM(NVL(r.recovery_amount, 0)) AS recovered
FROM {f}.cc_transaction t LEFT JOIN {f}.cc_recovery r ON r.claim_id = t.claim_id GROUP BY t.claim_id""")],
      "retail": [("VIEW", "vw_contact_activity", f"""CREATE OR REPLACE VIEW {p}.vw_contact_activity AS
SELECT ct.contact_id, ct.claim_id, ct.contact_role, a.activity_id, a.activity_type, a.due_date, a.is_overdue
FROM {p}.cc_contact ct JOIN {p}.cc_activity a ON a.claim_id = ct.claim_id""")]}

def _proc(s, name, src, out, keycol, amt, tscol, calls):
    sql = f"""CREATE TABLE IF NOT EXISTS {s}.{out} (
  {keycol} VARCHAR(40), row_count BIGINT, total_amount DECIMAL(38,2), last_event TIMESTAMP);
--@@
CREATE OR REPLACE PROCEDURE {s}.{name}(p_key VARCHAR(40))
AS $$
DECLARE
  v_cnt  BIGINT;
  v_amt  DECIMAL(38,2);
  v_last TIMESTAMP;
BEGIN
  DELETE FROM {s}.{out} WHERE {keycol} = p_key;
  SELECT COUNT(*), SUM({amt}), MAX({tscol}) INTO v_cnt, v_amt, v_last
  FROM {s}.{src}
  WHERE {keycol} = p_key;
  IF v_cnt = 0 THEN
    RAISE INFO 'no rows for %', p_key;
  ELSE
    INSERT INTO {s}.{out} VALUES (p_key, v_cnt, v_amt, v_last);
  END IF;
END;
$$ LANGUAGE plpgsql;
""" + "".join(f"--@@\nCALL {s}.{name}('{c_}');\n" for c_ in calls)
    return ("PROC", name, sql.rstrip().rstrip(";"), out)

def main() -> None:
    ap = argparse.ArgumentParser(); ap.add_argument("out"); ap.add_argument("--servers", type=int, default=3); ap.add_argument("--scale", type=float, default=1.0)
    a = ap.parse_args()
    if a.servers != 3: raise SystemExit("the ClaimCenter estate is defined for 3 servers (insurance, finance, pop)")
    for d in ("ddl", "data", "etl"): os.makedirs(os.path.join(a.out, d), exist_ok=True)
    N = {t: rows_for(t, a.scale) for t in T}
    man = {"apps": {}, "edge": {}}
    for srv in ("insurance", "finance", "retail"):
        s = SCHEMA[srv]; tabs = [t for t, v in T.items() if v[0] == srv]
        ddl = [f"CREATE SCHEMA IF NOT EXISTS {s}"]; meta = []
        for t in tabs:
            cols, key = T[t][1], T[t][2]
            body = ",\n  ".join(f"{c} {ty}" for c, ty in cols) + f",\n  PRIMARY KEY ({', '.join(key)})"
            ddl.append(f"-- Guidewire ClaimCenter-style table\nCREATE TABLE {s}.{t} (\n  {body}\n) DISTKEY ({key[0]}) SORTKEY ({key[0]})")
            meta.append({"table": t, "rows": N[t], "cols": [c for c, _ in cols], "orig": f"ClaimCenter {t}"})
            R = random.Random(f"cc|{t}")
            d = os.path.join(a.out, "data", f"{s}.{t}"); os.makedirs(d, exist_ok=True)
            with gzip.open(os.path.join(d, "part-00.csv.gz"), "wt", encoding="utf-8", newline="") as f:
                for i in range(1, N[t] + 1):
                    f.write(",".join(q(value(R, t, c, ty, i, N)) for c, ty in cols) + "\n")
        open(os.path.join(a.out, "ddl", f"{s}.sql"), "w").write(";\n\n".join(ddl) + ";\n")
        etl_dir = os.path.join(a.out, "etl", s); os.makedirs(etl_dir, exist_ok=True)
        objs = []
        for j, v in enumerate(views(SCHEMA)[srv]):
            kind, obj, sql = v[0], v[1], v[2]
            open(os.path.join(etl_dir, f"{j + 1:02d}_{kind.lower()}_{obj}.sql"), "w").write(sql + "\n")
            objs.append({"template": kind.lower(), "kind": kind, "object": obj, "base": tabs[0], "join": None,
                         "output": v[3] if kind == "PROC" else (obj if kind == "VIEW" else None)})
        man["apps"][APP[srv]] = {"schema": s, "tables": meta, "etl": objs, "template_scores": {}}
    json.dump(man, open(os.path.join(a.out, "manifest.json"), "w"), indent=1)
    json.dump({srv: {"database": DATABASE[srv], "apps": [APP[srv]]} for srv in SCHEMA}, open(os.path.join(a.out, "clusters.json"), "w"), indent=1)
    print(f"[CLAIMCENTER] tables={len(T)} rows={sum(N.values()):,} code objects={sum(len(v['etl']) for v in man['apps'].values())} -> {a.out}")

if __name__ == "__main__":
    main()
