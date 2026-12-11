"""Playbook v5 rule tests: each Redshift expression is evaluated on Redshift, converted by convert_v5, evaluated on the
Databricks SQL warehouse (session TZ America/Los_Angeles), and the results must be identical (normalised to text)."""
import sys, os, datetime as dt, decimal, pytest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import convert_v5 as C, rs, dbsql
C.COLTYPES.update({"qty": "INT", "amount": "DECIMAL(18,2)", "k": "INT"})
TS = ["2025-03-09 02:30:00.5", "2025-10-05 02:30:00", "2025-11-02 01:30:00", "2024-02-29 23:59:59.999999", "2025-01-04 10:00:00", "2025-01-05 00:00:00", "2025-12-31 23:59:59"]
DATES = ["2024-02-29", "2025-01-31", "2025-04-30", "2025-02-28", "2025-11-29", "2025-11-30", "2025-03-31"]
CASES = []
for a in TS:
    for b in ["2025-03-09 03:00:00", "2025-01-05 00:00:01", "2025-12-31 23:59:59", "2024-03-01 00:00:00"]:
        for u in ["day", "week", "month", "hour", "year", "quarter"]:
            CASES.append(f"DATEDIFF({u}, '{a}'::TIMESTAMP, '{b}'::TIMESTAMP)")
for d in DATES:
    for n in [1, -1, 12, -12, 13]: CASES.append(f"ADD_MONTHS('{d}'::DATE, {n})")
    CASES += [f"DATEADD(day, 30, '{d}'::DATE)", f"DATEADD(month, 1, '{d}'::DATE)", f"LAST_DAY('{d}'::DATE)", f"DATE_PART(dow, '{d}'::DATE)",
              f"MONTHS_BETWEEN('{d}'::DATE, '2023-01-01'::DATE)", f"TO_CHAR('{d}'::DATE, 'DD/MM/YYYY')", f"TO_CHAR('{d}'::DATE, 'YYYY-MM')",
              f"DATE_TRUNC('week', '{d}'::DATE)", f"NEXT_DAY('{d}'::DATE, 'Monday')", f"TO_DATE(TO_CHAR('{d}'::DATE, 'YYYYMMDD'), 'YYYYMMDD')"]
for t in TS:
    CASES += [f"TO_CHAR('{t}'::TIMESTAMP, 'YYYY-MM-DD HH24:MI:SS')", f"DATE_TRUNC('month', '{t}'::TIMESTAMP)", f"TRUNC('{t}'::TIMESTAMP)",
              f"DATEADD(microsecond, -1, '{t}'::TIMESTAMP)", f"CONVERT_TIMEZONE('UTC', 'Australia/Sydney', '{t}'::TIMESTAMP)", f"EXTRACT(quarter FROM '{t}'::TIMESTAMP)"]
for s in ["o'brien-smith", "ngāti porou", "müller & sons", "c/o \"the manager\", o'connor", "李 wang", "", "MOUNT gravatt-east 3rd", "  padded  "]:
    q = s.replace("'", "''")
    CASES += [f"INITCAP('{q}')", f"LEN('{q}')", f"REGEXP_SUBSTR('{q}', '[0-9]+')", f"STRPOS('{q}', 'a')", f"CHARINDEX('-', '{q}')", f"BTRIM('{q}')"]
_U = "(SELECT 'b' AS x, 2 AS k UNION ALL SELECT 'a', 1 UNION ALL SELECT NULL, 3 UNION ALL SELECT 'b', 4 UNION ALL SELECT '', 5) u"
AGG = [f"SELECT LISTAGG(DISTINCT x, ',') WITHIN GROUP (ORDER BY x) FROM {_U}", f"SELECT LISTAGG(x, ';') WITHIN GROUP (ORDER BY k) FROM {_U}",
       f"SELECT LISTAGG(x, '|') WITHIN GROUP (ORDER BY k DESC) FROM {_U}", f"SELECT SUM(k) / COUNT(*) FROM {_U}", f"SELECT COUNT(x) FROM {_U}",
       f"SELECT LISTAGG(DISTINCT x, ',') WITHIN GROUP (ORDER BY x) FROM {_U} WHERE x IS NULL",
       f"SELECT LISTAGG(x, ',') WITHIN GROUP (ORDER BY k) FROM {_U} WHERE x = ''", f"SELECT LISTAGG(x, ',') WITHIN GROUP (ORDER BY k) FROM {_U} WHERE x IS NULL", f"SELECT LISTAGG(DISTINCT x, ',') WITHIN GROUP (ORDER BY x) FROM {_U} WHERE x = '' OR x IS NULL"]
@pytest.mark.parametrize("q", AGG)
def test_aggregate(q):
    _rs.execute(q); a = _rs.fetchone()[0]
    conv = C.convert_sql(q, "Q")
    b = dbsql.sql(f"SELECT CAST(v AS STRING) FROM ({conv}) AS z(v)")[1][0][0]
    assert norm(a) == b, f"\nredshift  : {q} -> {a!r}\ndatabricks: {conv} -> {b!r}"
CASES += ["DECODE(NULL::INT, 1, 'a', NULL, 'Missing', 'Other')", "DECODE(2, 1, 'a', NULL, 'Missing', 'Other')", "DECODE(1, 1, 'a', NULL, 'Missing', 'Other')",
          "STRTOL('ff', 16)", "STRTOL('7fffffff', 16)", "ISNULL(NULL::VARCHAR, 'x')", "7 / 2", "-7 / 2", "REGEXP_SUBSTR(NULL::VARCHAR, '[0-9]+')", "MD5('Pāpāmoa')",
          "TRANSLATE('Motor Home', 'aeiou', 'AEIOU')", "SPLIT_PART('Workers Comp', ' ', 3)", "LPAD('12345678901234', 12, '0')", "'0.50'::DECIMAL(18,2)::VARCHAR"]
# R21: constructs that appear in deparsed view text (Serverless SHOW VIEW / pg_get_viewdef)
CASES += ["CASE WHEN 'AU'::bpchar = 'AU'::text THEN 'y' ELSE 'n' END", "'AU'::bpchar", "btrim(('  x  '::character varying)::text)",
          "\"replace\"(('a-b'::character varying)::text, '-'::text, ' '::text)", "COALESCE(NULL::bigint, (-1)::bigint)",
          "CASE WHEN (('x'::text = ''::text)) THEN NULL::text ELSE 'x'::text END"]
# R22: deparsed spellings
for d in DATES[:4]:
    CASES += [f"date_diff('day'::text, '{d}'::timestamp, '2025-12-31'::timestamp)", f"date_diff('month'::text, '{d}'::timestamp, '2025-12-31'::timestamp)",
              f"date_add('month'::text, (1)::bigint, '{d}'::timestamp)", f"pgdate_part('dow'::text, ('{d}'::date)::timestamp without time zone)",
              f"date_trunc('week'::text, '{d}'::timestamp)", f"to_char(('{d}'::date)::timestamp without time zone, 'YYYYMMDD'::text)",
              f"to_char('{d} 13:45:00'::timestamp, 'YYYY-MM-DD HH24:MI:SS'::text)", f"to_date(to_char('{d}'::date, 'YYYYMMDD'::text), 'YYYYMMDD'::text)"]
def norm(v):
    if v is None: return None
    if isinstance(v, dt.datetime): return v.strftime("%Y-%m-%d %H:%M:%S.%f")
    if isinstance(v, dt.date): return v.isoformat()
    if isinstance(v, (float, decimal.Decimal)): return repr(float(v))
    s = str(v)
    if len(s) >= 19 and s[4] == "-" and s[10] == "T": s = s.replace("T", " ")   # databricks JSON timestamps
    return s
_rs = rs.connect().cursor(); _rs.execute("SET extra_float_digits TO 2")
@pytest.mark.parametrize("expr", CASES)
def test_rule(expr):
    _rs.execute("SELECT " + expr); a = _rs.fetchone()[0]
    conv = C.convert_sql(C.deparse_normalise("SELECT " + expr), "Q")
    cols, rows = dbsql.sql(f"SELECT CAST(({conv.strip()[len('SELECT'):].strip()}) AS STRING)")   # exact text, not JSON-rendered
    b = rows[0][0]
    na, nb = norm(a), b
    if isinstance(a, dt.datetime) and nb is not None:
        nb = nb.replace("T", " "); nb = (nb + ".000000")[:26] if "." not in nb else (nb.split(".")[0] + "." + nb.split(".")[1].ljust(6, "0"))
    if isinstance(a, dt.date) and not isinstance(a, dt.datetime) and nb is not None: nb = nb[:10]
    if isinstance(a, (float, decimal.Decimal)) and nb is not None and not isinstance(a, decimal.Decimal) : nb = repr(float(nb))
    if isinstance(a, decimal.Decimal): na, nb = str(a), nb
    assert na == nb, f"\nredshift  : {expr} -> {a!r}\ndatabricks: {conv} -> {b!r}"

AMBIG = ["2024-11-03 08:35:58.258595", "2024-11-03 09:35:58.258595", "2025-11-02 08:30:00", "2025-11-02 09:30:00", "2025-03-09 10:30:00.999999", "2025-10-04 16:30:00"]
@pytest.mark.parametrize("utc", AMBIG)
def test_instant_to_utc_wallclock(utc):
    """INT96/LTZ instant -> NTZ UTC wall clock must be exact even inside the LA fall-back hour (session TZ America/Los_Angeles)."""
    u = dt.datetime.fromisoformat(utc); micros = (u - dt.datetime(1970, 1, 1)) // dt.timedelta(microseconds=1)
    expr = f"timestampadd(MICROSECOND, unix_micros(timestamp_micros({micros})), TIMESTAMP_NTZ'1970-01-01 00:00:00')"   # exact instant, as Spark reads INT96
    got = dbsql.sql(f"SELECT CAST({expr} AS STRING), current_timezone()")[1][0]
    d, _, f = got[0].partition(".")
    want_d, _, want_f = utc.partition(".")
    assert (d, f.ljust(6, "0")) == (want_d, want_f.ljust(6, "0")), got
def test_getdate_rule_is_utc_whole_seconds():
    conv = C.convert_sql("SELECT GETDATE()", "Q")
    got = dbsql.sql(f"SELECT CAST(({conv.strip()[6:]}) AS STRING), CAST(timestampadd(MICROSECOND, unix_micros(current_timestamp()), TIMESTAMP_NTZ'1970-01-01 00:00:00') AS STRING)")[1][0]
    assert "." not in got[0] and abs((dt.datetime.fromisoformat(got[1][:19]) - dt.datetime.fromisoformat(got[0])).total_seconds()) < 5, got

TYPED = [("SELECT ROW_NUMBER() OVER (ORDER BY k) FROM {u}", "bigint"), ("SELECT RANK() OVER (ORDER BY k) FROM {u}", "bigint"),
         ("SELECT DENSE_RANK() OVER (ORDER BY k DESC) FROM {u}", "bigint"), ("SELECT SUM(amount) FROM (SELECT 1.25::DECIMAL(18,2) AS amount) z", "decimal(38,2)"),
         ("SELECT SUM(CASE WHEN k > 1 THEN amount ELSE 0 END) FROM (SELECT 2 AS k, 1.25::DECIMAL(18,2) AS amount) z", "decimal(38,2)")]
@pytest.mark.parametrize("q,want", TYPED)
def test_result_type_matches_redshift(q, want):
    """R19/R20: result types must equal Redshift's (bigint ranks, numeric(38,s) decimal sums)."""
    q = q.format(u=_U)
    conv = C.convert_sql(q, "Q")
    got = dbsql.sql(f"SELECT typeof(v) FROM ({conv}) AS z(v) LIMIT 1")[1][0][0]
    assert got == want, f"{conv} -> {got}"
