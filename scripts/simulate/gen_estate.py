"""Generate DDL, deterministic data and per-app Redshift ETL for the simulated estate.
usage: python gen_estate.py estate.json <outdir>
Writes: <out>/ddl/<schema>.sql, <out>/data/<schema>.<table>/part-NN.csv.gz, <out>/etl/<schema>/NN_<obj>.sql, <out>/manifest.json"""
import json, os, sys, random, gzip, hashlib, datetime as dt, re
from decimal import Decimal as D
if "--domain" in sys.argv:          # gen_estate.py --domain insurance [--servers 3] [--out DIR] [--scale X]: Guidewire ClaimCenter estate
    i = sys.argv.index("--domain"); dom_ = sys.argv[i + 1]
    if dom_ != "insurance": sys.exit(f"--domain {dom_}: only 'insurance' (Guidewire ClaimCenter) is defined")
    rest = sys.argv[1:i] + sys.argv[i + 2:]
    out_ = rest[rest.index("--out") + 1] if "--out" in rest else "estate_claimcenter"
    rest = [x for k, x in enumerate(rest) if x != "--out" and (k == 0 or rest[k - 1] != "--out")]
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); import gen_claimcenter
    sys.argv = ["gen_claimcenter.py", out_] + rest; gen_claimcenter.main(); sys.exit(0)
EST, OUT = json.load(open(sys.argv[1])), sys.argv[2]
ROWSCALE = float(os.environ.get("ROWSCALE", "1"))
def H(*a): return int(hashlib.md5("|".join(map(str, a)).encode()).hexdigest()[:12], 16)
EDGE = {}
def bump(k, n=1): EDGE[k] = EDGE.get(k, 0) + n

# ---------------- column model ----------------
CORE = [  # (name, redshift type) -- present in every table; ETL templates are written against these
    ("id", "BIGINT NOT NULL"), ("parent_id", "BIGINT"), ("code", "VARCHAR(30)"), ("name", "VARCHAR(300)"),
    ("category", "VARCHAR(40)"), ("status_cd", "SMALLINT"), ("amount", "DECIMAL(18,2)"), ("rate", "DECIMAL(38,10)"),
    ("qty", "INTEGER"), ("score", "DOUBLE PRECISION"), ("pct", "REAL"), ("is_active", "BOOLEAN"),
    ("event_date", "DATE"), ("event_ts", "TIMESTAMP"), ("event_ts_utc", "TIMESTAMPTZ"), ("created_ts", "TIMESTAMP"),
    ("updated_ts", "TIMESTAMP"), ("ref_hex", "VARCHAR(16)"), ("country_cd", "CHAR(2)")]
ARCH = {  # archetype extras, chosen by table-name prefix
    "dim": [("effective_from", "TIMESTAMP"), ("effective_to", "TIMESTAMP"), ("is_current", "BOOLEAN"), ("source_system", "VARCHAR(40)")],
    "fct": [("date_key", "INTEGER"), ("gross_amount", "DECIMAL(18,2)"), ("gst_amount", "DECIMAL(18,2)"), ("net_amount", "DECIMAL(18,4)")],
    "gw": [("publicid", "VARCHAR(40)"), ("beanversion", "INTEGER"), ("retired", "BIGINT DEFAULT 0"), ("subtype", "SMALLINT")],
    "ctl": [("process_name", "VARCHAR(120)"), ("batch_id", "BIGINT"), ("rows_processed", "BIGINT"), ("error_message", "VARCHAR(MAX)")],
    "rpt": [("report_month", "DATE"), ("brand", "VARCHAR(30)"), ("state_code", "VARCHAR(10)"), ("measure_1", "DECIMAL(18,2)")],
    "stg": [("payload", "VARCHAR(MAX)"), ("file_name", "VARCHAR(500)"), ("load_ts", "TIMESTAMP")],
    "gen": [("policy_number", "VARCHAR(40)"), ("brand", "VARCHAR(30)"), ("state_code", "VARCHAR(10)")]}
def archetype(t):
    n = t.lower()
    if re.match(r"(dim|d)_|.*_dim$|^ref_|^lkp|^lookup", n): return "dim"
    if re.match(r"(fct|fact|f)_|.*_fact$|^agg_|^sum", n): return "fct"
    if re.match(r"(ccr_|cc_|pc_|bc_|ab_|cctl|pctl|pcx_|ccx_)", n): return "gw"
    if re.search(r"(cfg|ctl|control|batch|audit|log|config|param)", n): return "ctl"
    if re.match(r"(rpt|v_|vw_|report|mv_)", n): return "rpt"
    if re.match(r"(stg|stage|landing|src|raw|lnd|ext_|tmp|temp|land)", n): return "stg"
    return "gen"
def columns(t): return CORE + ARCH[archetype(t)]

# ---------------- value generators ----------------
BASE = dt.datetime(2023, 1, 1)
DST = [dt.datetime(2025, 10, 5, 2, 30), dt.datetime(2024, 10, 6, 2, 15), dt.datetime(2025, 3, 9, 2, 30),
       dt.datetime(2024, 3, 10, 2, 45), dt.datetime(2025, 4, 6, 2, 30), dt.datetime(2025, 11, 2, 1, 30)]
WORDS = ["Brisbane City", "O'Connor", "Pāpāmoa", "Ōtāhuhu", "Te Atatū", "Whanganui-a-Tara", "Mount Gravatt-East", "St Kilda",
         "Kirribilli", "Woolloomooloo", "Coffs Harbour", "Müller & Sons", "D'Souza", "Ngāti Porou", "李 Wang", "Zoë", "José"]
CATS = ["Motor", "Home", "Contents", "Liability", "Workers Comp", "Commercial", "Landlord", "Marine", "Travel", "Open ", "Closed"]
BRANDS = ["Brand A", "Brand F", "Brand B", "Brand D", "Brand G", "Brand C", "Brand E", "Brand H"]
STATES = ["NSW", "VIC", "QLD", "SA", "WA", "TAS", "ACT", "NT", "AKL", "WGN"]
def ts(R):
    t = BASE + dt.timedelta(seconds=R.randrange(3 * 365 * 86400))
    r = R.random()
    if r < 0.03: return t.replace(microsecond=999999), "ts_999999"
    if r < 0.0045 + 0.03 and r >= 0.03: return R.choice(DST) + dt.timedelta(microseconds=R.randrange(10**6)), "ts_dst_gap_or_ambiguous"
    if r < 0.5: return t.replace(microsecond=R.randrange(10**6)), None
    return t, None
def strv(R, base, tag):
    r = R.random()
    if r < 0.01: bump(tag + "_empty"); return ""
    if r < 0.02: bump(tag + "_null"); return None
    if r < 0.03: bump(tag + "_padded"); return "  " + base + "  "
    return base
def value(R, col, typ, i, n, parent_n, tname):
    if col == "id": return i
    if col == "parent_id":
        r = R.random()
        if r < 0.01: bump("fk_null"); return None
        if r < 0.02: bump("fk_orphan"); return parent_n + 10**7 + i
        return R.randrange(1, parent_n + 1)
    if col == "code": return strv(R, f"{tname[:6].upper()}{i % 997:04d}", "code")
    if col == "name":
        s = R.choice(WORDS)
        r = R.random()
        if r < 0.01: s += "\nLevel 2, Unit 4"; bump("text_newline")
        elif r < 0.02: s = f'c/o "The Manager", {s}'; bump("text_quote_comma")
        elif r < 0.03: s += r" \\ C:\temp\x"; bump("text_backslash")
        elif r < 0.035: s += " 🚗🌧️"; bump("text_emoji")
        elif r < 0.04: s += "\r\nCRLF"; bump("text_crlf")
        return strv(R, s, "name")
    if col == "category": return R.choice(CATS) if R.random() > 0.02 else None
    if col == "status_cd": return R.randrange(1, 9) if R.random() > 0.02 else None
    if col in ("amount", "gross_amount", "measure_1"):
        if i % 4999 == 0: bump("dec_18_2_max"); return D("9999999999999999.99")
        if i % 4993 == 0: bump("dec_18_2_min"); return D("-9999999999999999.99")
        return D(R.randrange(-50000, 5_000_000)) / 100
    if col == "gst_amount": return D(R.randrange(0, 500_000)) / 100
    if col == "net_amount": return D(R.randrange(-10**8, 10**9)) / 10**4
    if col == "rate":
        if i % 7919 == 0: bump("dec_38_10_extreme"); return D("1234567890123456789012345678.0123456789")
        return (D(R.randrange(0, 10**12)) / D(10**10)).quantize(D("0.0000000001"))
    if col in ("qty", "beanversion", "date_key"): return R.randrange(0, 100000) if col != "date_key" else int((dt.date(2023, 1, 1) + dt.timedelta(R.randrange(1000))).strftime("%Y%m%d"))
    if col == "score": return round(R.uniform(0.001, 0.999), 6) if R.random() > 0.02 else None
    if col == "pct": return R.choice([0.0, 0.125, 0.25, 0.375, 0.5, 0.75, None])
    if col in ("is_active", "is_current"): return R.random() < 0.7 if R.random() > 0.02 else None
    if col in ("event_date", "report_month"):
        d = dt.date(2023, 1, 1) + dt.timedelta(R.randrange(1100))
        if i % 811 == 0: d = dt.date(2024, 2, 29); bump("date_leap_day")
        if i % 809 == 0: d = dt.date(R.choice([2024, 2025]), R.choice([1, 3, 5, 7, 8, 10, 12]), 31); bump("date_month_end_31")
        if i % 797 == 0: d = dt.date(2024, R.choice([4, 6, 9, 11]), 30); bump("date_month_end_30")
        return d.replace(day=1) if col == "report_month" else d
    if col in ("event_ts", "created_ts", "effective_from", "load_ts"):
        t, e = ts(R)
        if e: bump(e)
        return t
    if col in ("updated_ts", "effective_to"):
        if R.random() < 0.2: return None
        t, e = ts(R)
        if e: bump(e)
        return t
    if col == "event_ts_utc":
        t, _ = ts(R); return t.replace(tzinfo=dt.timezone.utc)
    if col == "ref_hex": return f"{R.randrange(16**8):08x}" if R.random() > 0.01 else None
    if col == "country_cd": return R.choice(["AU", "AU", "AU", "NZ"]) if R.random() > 0.01 else None
    if col in ("source_system",): return R.choice(["GW_CC", "GW_PC", "SAP", "Genesys", "Salesforce"])
    if col in ("publicid",): return f"cc:{i}"
    if col == "retired": return 0 if R.random() > 0.01 else i
    if col == "subtype": return R.randrange(1, 6)
    if col == "process_name": return R.choice(["SRC_LOAD", "INT_LOAD", "DM_HIST", "EXTRACT"])
    if col == "batch_id": return R.randrange(1, 5000)
    if col == "rows_processed": return R.randrange(0, 10**9)
    if col == "error_message": return None if R.random() < 0.9 else 'ERROR: relation "sds.tmp" does not exist\nCONTEXT: line 4'
    if col == "brand": return R.choice(BRANDS)
    if col == "state_code": return R.choice(STATES)
    if col == "policy_number": return f"POL{R.randrange(1, 10**6):09d}"
    if col == "payload":
        if i % 997 == 0: bump("varchar_max_60k"); return "x" * 60000
        return json.dumps({"k": i, "v": R.choice(WORDS), "n": R.random() < 0.5}, ensure_ascii=False)
    if col == "file_name": return f"s3://landing/{tname}/{i % 50:03d}/part-{i}.csv"
    raise KeyError(col)

def q(v):
    if v is None: return r"\N"
    if isinstance(v, bool): return "t" if v else "f"
    if isinstance(v, str): return '"' + v.replace('"', '""') + '"'
    if isinstance(v, dt.datetime): return v.strftime("%Y-%m-%d %H:%M:%S.%f") + ("+00" if v.tzinfo else "")
    return str(v)

# ---------------- ETL templates ----------------
def t_clean(s, a, b):
    return "VIEW", f"{a}_clean_v", f"""CREATE OR REPLACE VIEW {s}.{a}_clean_v AS
SELECT t.id,
       NVL(t.parent_id, -1)                                   AS parent_id,
       UPPER(TRIM(t.code))                                    AS code_std,
       NULLIF(TRIM(t.code), '')                               AS code_nonblank,
       COALESCE(t.category, 'Unknown')                        AS category,
       ISNULL(t.name, '(none)')                               AS name_or_none,
       REPLACE(REPLACE(t.name, CHR(13), ' '), CHR(10), ' ')   AS name_one_line,
       LOWER(t.name)                                          AS name_lower,
       DECODE(t.status_cd, 1, 'New', 2, 'Open', 3, 'Approved', 4, 'Closed', NULL, 'Missing', 'Other') AS status_desc,
       DECODE(t.country_cd, 'AU', 'Australia', 'NZ', 'New Zealand', 'Unknown') AS country,
       CASE WHEN t.is_active THEN 'Y' WHEN NOT t.is_active THEN 'N' ELSE 'U' END AS active_flag,
       t.amount::VARCHAR                                      AS amount_str,
       CAST(t.qty AS NUMERIC(12,2))                           AS qty_num,
       STRPOS(t.name, 'a')                                    AS first_a_pos,
       SPLIT_PART(t.category, ' ', 1)                         AS category_word1,
       SUBSTRING(t.code, 1, 6)                                AS code_prefix,
       LEFT(t.ref_hex, 4)                                     AS ref_left4,
       RIGHT(t.ref_hex, 4)                                    AS ref_right4,
       LPAD(t.id::VARCHAR, 12, '0')                           AS id_padded,
       t.code || '-' || NVL(t.category, '')                   AS code_category
FROM {s}.{a} t"""
def t_date(s, a, b):
    return "VIEW", f"{a}_dates_v", f"""CREATE OR REPLACE VIEW {s}.{a}_dates_v AS
SELECT t.id,
       t.event_date,
       t.event_ts,
       DATEADD(day, 30, t.event_date)                         AS due_ts,
       DATEADD(month, 1, t.event_ts)                          AS follow_up_ts,
       DATEDIFF(day, t.created_ts, t.event_ts)                AS days_created_to_event,
       DATEDIFF(week, t.created_ts, NVL(t.updated_ts, '2025-12-31 23:59:59'::TIMESTAMP)) AS weeks_open,
       DATEDIFF(month, t.event_date, '2025-12-31'::DATE)      AS months_to_ye,
       DATEDIFF(hour, t.created_ts, t.event_ts)               AS hours_created_to_event,
       DATE_TRUNC('month', t.event_ts)                        AS event_month,
       DATE_TRUNC('week', t.event_date)                       AS event_week,
       LAST_DAY(t.event_date)                                 AS event_month_end,
       ADD_MONTHS(t.event_date, 1)                            AS plus_one_month,
       ADD_MONTHS(t.event_date, -12)                          AS minus_one_year,
       MONTHS_BETWEEN(t.event_date, '2023-01-01'::DATE)       AS months_since_2023,
       TO_CHAR(t.event_date, 'YYYY-MM')                       AS event_yyyymm,
       TO_CHAR(t.event_date, 'DD/MM/YYYY')                    AS event_date_au,
       TO_CHAR(t.event_ts, 'YYYY-MM-DD HH24:MI:SS')           AS event_ts_str,
       TO_DATE(TO_CHAR(t.event_date, 'YYYYMMDD'), 'YYYYMMDD') AS event_date_rt,
       DATE_PART(dow, t.event_date)                           AS event_dow,
       EXTRACT(year FROM t.event_ts)                          AS event_year,
       EXTRACT(quarter FROM t.event_ts)                       AS event_quarter,
       CONVERT_TIMEZONE('UTC', 'Australia/Sydney', t.event_ts) AS event_ts_sydney,
       TRUNC(t.created_ts)                                    AS created_date,
       NEXT_DAY(t.event_date, 'Monday')                       AS next_monday
FROM {s}.{a} t"""
def t_win(s, a, b):
    return "CTAS", f"{a}_hist", f"""CREATE TABLE {s}.{a}_hist DISTKEY (id) SORTKEY (category, event_ts) AS
WITH ranked AS (
    SELECT t.*, ROW_NUMBER() OVER (PARTITION BY t.code ORDER BY t.updated_ts DESC, t.id DESC) AS rn
    FROM {s}.{a} t
)
SELECT r.id,
       r.code,
       r.category,
       r.event_ts,
       r.amount,
       r.rn                                                   AS version_rank,
       CASE WHEN r.rn = 1 THEN 'Y' ELSE 'N' END               AS is_latest,
       LAG(r.amount) OVER (PARTITION BY r.category ORDER BY r.event_ts, r.id) AS prev_amount,
       LEAD(r.event_ts) OVER (PARTITION BY r.category ORDER BY r.event_ts, r.id) AS next_event_ts,
       NVL(DATEADD(microsecond, -1, LEAD(r.event_ts) OVER (PARTITION BY r.category ORDER BY r.event_ts, r.id)), '9999-12-31 23:59:59'::TIMESTAMP) AS valid_to,
       FIRST_VALUE(r.code) OVER (PARTITION BY r.category ORDER BY r.status_cd, r.id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS first_code_by_status,
       LAST_VALUE(r.amount) OVER (PARTITION BY r.category ORDER BY r.event_ts, r.id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS last_amount,
       RANK() OVER (PARTITION BY r.category ORDER BY r.status_cd) AS status_rank,
       DENSE_RANK() OVER (ORDER BY r.status_cd DESC)          AS status_dense_rank_desc,
       SUM(r.amount::DECIMAL(38,2)) OVER (PARTITION BY r.category ORDER BY r.event_ts, r.id ROWS UNBOUNDED PRECEDING) AS running_amount
FROM ranked r"""
def t_agg(s, a, b):
    return "CTAS", f"{a}_summary", f"""CREATE TABLE {s}.{a}_summary DISTKEY (category) SORTKEY (event_month) AS
SELECT NVL(t.category, 'Unknown')                             AS category,
       DATE_TRUNC('month', t.event_ts)::DATE                  AS event_month,
       COUNT(*)                                               AS row_count,
       COUNT(t.code)                                          AS non_null_codes,
       COUNT(p.id)                                            AS matched_parents,
       SUM(NVL(t.amount, 0))                                  AS total_amount,
       SUM(CASE WHEN t.is_active THEN t.amount ELSE 0 END)    AS active_amount,
       MAX(t.rate)                                            AS max_rate,
       MIN(t.event_date)                                      AS first_event,
       MAX(t.score)                                           AS max_score,
       SUM(t.qty) / COUNT(*)                                  AS avg_qty_int,
       LISTAGG(DISTINCT t.country_cd, ',') WITHIN GROUP (ORDER BY t.country_cd) AS countries,
       GETDATE()                                              AS refreshed_at
FROM {s}.{a} t
LEFT JOIN {s}.{b} p ON p.id = t.parent_id
GROUP BY 1, 2"""
def t_str(s, a, b):
    return "VIEW", f"{a}_text_v", f"""CREATE OR REPLACE VIEW {s}.{a}_text_v AS
SELECT t.id,
       INITCAP(t.name)                                        AS name_initcap,
       REGEXP_REPLACE(t.code, '[0-9]+$', '')                  AS code_alpha,
       REGEXP_INSTR(t.name, '[Mm]ount')                       AS mount_pos,
       REGEXP_SUBSTR(t.code, '[0-9]+')                        AS code_digits,
       TRANSLATE(t.category, 'aeiou', 'AEIOU')                AS category_vowels,
       MD5(NVL(t.code, '') || '|' || t.id::VARCHAR)           AS row_hash,
       STRTOL(t.ref_hex, 16)                                  AS ref_num,
       LEN(t.name)                                            AS name_len,
       CHARINDEX('-', t.name)                                 AS dash_pos,
       BTRIM(t.code)                                          AS code_btrim,
       RTRIM(t.code)                                          AS code_rtrim,
       LTRIM(t.code)                                          AS code_ltrim,
       CASE WHEN t.name ILIKE '%MOUNT%' THEN 1 ELSE 0 END     AS is_mount
FROM {s}.{a} t"""
def t_proc(s, a, b):
    return "PROC", f"sp_refresh_{a}_summary"[:100], f"""CREATE TABLE IF NOT EXISTS {s}.{a}_proc_summary (
  category VARCHAR(40), row_count BIGINT, total_amount DECIMAL(38,2), last_event TIMESTAMP);
--@@
CREATE OR REPLACE PROCEDURE {s}.sp_refresh_{a}_summary(p_category VARCHAR(40))
AS $$
DECLARE
  v_cnt  BIGINT;
  v_amt  DECIMAL(38,2);
  v_last TIMESTAMP;
BEGIN
  DELETE FROM {s}.{a}_proc_summary WHERE category = p_category;
  SELECT COUNT(*), SUM(amount), MAX(event_ts) INTO v_cnt, v_amt, v_last
  FROM {s}.{a}
  WHERE category = p_category;
  IF v_cnt = 0 THEN
    RAISE INFO 'no rows for %', p_category;
  ELSE
    INSERT INTO {s}.{a}_proc_summary VALUES (p_category, v_cnt, v_amt, v_last);
  END IF;
END;
$$ LANGUAGE plpgsql;
--@@
CALL {s}.sp_refresh_{a}_summary('Motor');
--@@
CALL {s}.sp_refresh_{a}_summary('Home');
--@@
CALL {s}.sp_refresh_{a}_summary('Open ');
--@@
CALL {s}.sp_refresh_{a}_summary('No Such Category')"""
TEMPLATES = {"clean": (t_clean, ["NVL", "COALESCE", "TRIM", "UPPER", "DECODE", "CHR", "REPLACE", "NULLIF", "ISNULL", "::VARCHAR", "CAST", "STRPOS", "SPLIT_PART", "SUBSTRING", "LEFT", "RIGHT", "LPAD", "LOWER", "NUMERIC", "VARYING"]),
             "date": (t_date, ["DATEADD", "DATEDIFF", "DATE_TRUNC", "LAST_DAY", "ADD_MONTHS", "MONTHS_BETWEEN", "TO_CHAR", "TO_DATE", "DATE_PART", "EXTRACT", "CONVERT_TIMEZONE", "TRUNC", "NEXT_DAY", "DATE"]),
             "win": (t_win, ["ROW_NUMBER", "LAG", "LEAD", "LAST_VALUE", "FIRST_VALUE", "RANK", "DENSE_RANK", "DISTKEY", "SORTKEY"]),
             "agg": (t_agg, ["SUM", "COUNT", "MAX", "MIN", "LISTAGG", "GETDATE", "DISTKEY", "SORTKEY"]),
             "str": (t_str, ["REGEXP_REPLACE", "REGEXP_INSTR", "REGEXP_SUBSTR", "TRANSLATE", "INITCAP", "MD5", "STRTOL", "LEN", "CHARINDEX", "BTRIM", "RTRIM", "LTRIM", "ILIKE"])}

def main():
    for d in ("ddl", "data", "etl"): os.makedirs(os.path.join(OUT, d), exist_ok=True)
    man = {"apps": {}, "edge": None}
    for app, A in EST.items():
        s = A["schema"]; tabs = A["tables"]
        # ---- DDL
        ddl = [f"CREATE SCHEMA IF NOT EXISTS {s}"]
        meta = []
        for k, t in enumerate(tabs):
            cols = columns(t["name"]); h = H(app, t["name"])
            n = int(min(50000, max(1000, t["refs"] * 100)) * ROWSCALE)
            dist = "DISTSTYLE ALL" if n < 1000 else ("DISTKEY (id)" if h % 2 else "DISTSTYLE EVEN")
            sort = " SORTKEY (event_ts)" if h % 3 == 0 else (" COMPOUND SORTKEY (category, id)" if h % 3 == 1 else "")
            body = ",\n  ".join(f"{c} {ty}" for c, ty in cols) + ",\n  PRIMARY KEY (id)"
            ddl.append(f"-- source object: {t['orig']} (analyzer refs={t['refs']}, written={t['written']})\nCREATE TABLE {s}.{t['name']} (\n  {body}\n) {dist}{sort}")
            meta.append({"table": t["name"], "rows": n, "cols": [c for c, _ in cols], "orig": t["orig"]})
        open(os.path.join(OUT, "ddl", f"{s}.sql"), "w").write(";\n\n".join(ddl) + ";\n")
        # ---- data
        for k, m in enumerate(meta):
            parent = meta[(k + 1) % len(meta)]
            R = random.Random(H("data", app, m["table"]))
            d = os.path.join(OUT, "data", f"{s}.{m['table']}"); os.makedirs(d, exist_ok=True)
            with gzip.open(os.path.join(d, "part-00.csv.gz"), "wt", encoding="utf-8", newline="") as f:
                for i in range(1, m["rows"] + 1):
                    f.write(",".join(q(value(R, c, None, i, m["rows"], parent["rows"], m["table"])) for c in m["cols"]) + "\n")
        # ---- ETL: templates ranked by this app's analyzer function profile
        prof = A["functions"]
        score = {k: sum(prof.get(f, 0) for f in fs) for k, (fn, fs) in TEMPLATES.items()}
        ranked = sorted(score, key=lambda k: (-score[k], k))
        chosen = list(dict.fromkeys(["agg"] + ranked))[:5 if len(tabs) >= 5 else max(2, len(tabs))]
        if A["has_procedures"]: chosen.append("proc")
        etl_dir = os.path.join(OUT, "etl", s); os.makedirs(etl_dir, exist_ok=True)
        for f in os.listdir(etl_dir): os.remove(os.path.join(etl_dir, f))
        objs = []
        for j, key in enumerate(chosen):
            a = tabs[j % len(tabs)]["name"]; b = tabs[(j + 1) % len(tabs)]["name"]
            fn = t_proc if key == "proc" else TEMPLATES[key][0]
            kind, obj, sql = fn(s, a, b)
            obj = obj[:120]
            open(os.path.join(etl_dir, f"{j+1:02d}_{key}_{obj}.sql"), "w").write(sql + "\n")
            objs.append({"template": key, "kind": kind, "object": obj, "base": a, "join": b,
                         "output": f"{a}_proc_summary" if kind == "PROC" else obj})
        man["apps"][app] = {"schema": s, "tables": meta, "etl": objs, "template_scores": score}
    man["edge"] = EDGE
    json.dump(man, open(os.path.join(OUT, "manifest.json"), "w"), indent=1)
    nt = sum(len(v["tables"]) for v in man["apps"].values()); ne = sum(len(v["etl"]) for v in man["apps"].values())
    nr = sum(m["rows"] for v in man["apps"].values() for m in v["tables"])
    print(f"apps={len(man['apps'])} tables={nt} rows={nr:,} etl_objects={ne}"); print(EDGE)
if __name__ == "__main__": main()
