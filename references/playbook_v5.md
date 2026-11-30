# Playbook v5: Redshift → Databricks SQL rules (implemented in scripts/convert_v5.py)

Each rule is an AST transform in sqlglot. The quality gate counts each construct in the Redshift text and requires the same number of
firings, so a rule that silently doesn't fire fails the run. Every rule is tested on both engines in tests/test_v5_rules.py.

| Rule | Redshift | Databricks | Why |
|---|---|---|---|
| R1 | DATEDIFF(unit,a,b) | boundary-crossing arithmetic; Sunday-aligned weeks; tz-free | Redshift counts boundaries, not elapsed time |
| R2 | DATEADD | timestampadd on NTZ | Redshift returns TIMESTAMP even for DATE input |
| R3 | ADD_MONTHS(d,n) | last-day-of-month stays last-day; time of day kept | |
| R4 | DATE_PART / EXTRACT | DOUBLE result; dow 0 = Sunday | type + day numbering |
| R5 | TRUNC(ts) | DATE | |
| R6 | ISNULL(a,b) | coalesce (as NVL) | |
| R7 | MONTHS_BETWEEN | months_between(a,b,false) | full precision like Redshift float8 |
| R8 | DATE_TRUNC | cast back to TIMESTAMP_NTZ | Databricks returns LTZ |
| R9 | TO_CHAR(ts, fmt) | built from tz-free components | no session time zone leakage |
| R10 | GETDATE()/SYSDATE | UTC wall clock, whole seconds, via epoch | session TZ independent |
| R11 | STRTOL(s,16) | conv | |
| R12 | INITCAP | UDF <UTIL>.rs_initcap (word = run of Unicode letters/digits) | Spark initcap splits on space only |
| R13 | DECODE | null-safe CASE | DECODE matches NULL = NULL |
| R14 | LISTAGG [DISTINCT] … WITHIN GROUP | collect/sort/join; skips ''; all-'' → ''; all-NULL → NULL; DISTINCT orders by NULLIF | Redshift semantics |
| R15 | REGEXP_SUBSTR no match | '' (not NULL) | |
| R16 | int / int | DIV | integer division truncates |
| R17 | types | TIMESTAMP→TIMESTAMP_NTZ, TIMESTAMPTZ→TIMESTAMP, VARCHAR/CHAR→STRING | |
| R18 | schema names | <SRC_PREFIX>app → <CATALOG>.<TGT_PREFIX>app | |
| R19 | RANK/ROW_NUMBER/DENSE_RANK | cast BIGINT | Redshift returns BIGINT; Spark INT |
| R20 | SUM(decimal(p,s)) | DECIMAL(38,s) | Redshift widens to 38 |

DDL: DISTKEY + SORTKEY columns become liquid CLUSTER BY (up to 4 columns); primary keys are kept as informational constraints; defaults are kept with allowColumnDefaults. PL/pgSQL procedures become SQL procedures (IF/RAISE handled), and CALLs are remapped to the target schema.

Data movement:
- UNLOAD … FORMAT PARQUET PARALLEL OFF, one file per table.
- INT96 timestamps → NTZ with `timestampadd(MICROSECOND, unix_micros(x), TIMESTAMP_NTZ'1970-01-01')`. Don't use convert_timezone, because it goes through the session time zone and shifts values at DST fall-back.
- COPY INTO with a typed SELECT.

Redshift traps found in source ETL:
- Window SUM keeps the input precision and overflows, so widen in the source.
- LISTAGG(DISTINCT) can't be mixed with COUNT(DISTINCT).
- Compute-node float8 text has 15 digits whatever `extra_float_digits` is set to, so fetch `::VARCHAR` for exact compares.
- In Spark SQL, '' inside literals is concatenation, not an escape.
