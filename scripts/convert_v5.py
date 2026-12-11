"""Phase 3 (playbook v5): extract Redshift DDL from the catalog, convert DDL + ETL to Databricks, quality-gate every rule.
Rules were fixed BEFORE the run from the v1 defects and pre-flight semantic probes on both engines."""
import os, re, json, collections, sqlglot
from sqlglot import exp
CAT = os.environ.get("CATALOG", "field_engineering")
TPFX = os.environ.get("TGT_PREFIX", "mig_")                # target schema = <TGT_PREFIX><app>
UTIL = f"{CAT}.{os.environ.get('UTIL_SCHEMA', TPFX + 'util')}"
SCHEMA_MAP = json.load(open(os.environ["SCHEMA_MAP_FILE"])) if os.environ.get("SCHEMA_MAP_FILE") else {}
SRC_PREFIX = os.environ.get("SRC_PREFIX", "a_")
def _src_schemas():
    try:
        import manifest; return set(manifest.schemas(manifest.load()))
    except Exception: return set()
SRC = _src_schemas()                                       # source schemas in scope (from the manifest)
def is_src(db): return bool(db) and (db in SRC or (not SRC and db.startswith(SRC_PREFIX)))
def tgt_schema(s): return SCHEMA_MAP.get(s) or TPFX + (re.sub("^" + re.escape(SRC_PREFIX), "", s) if SRC_PREFIX else s)
CTX = {"default_schema": None}                             # schema used for unqualified table references
FIRES = collections.Counter(); EXPECT = collections.Counter()

# ---------------- type mapping (DDL + casts) ----------------
def map_type(t):
    t = t.lower().strip()
    if t.startswith(("character varying", "varchar", "character", "char", "nvarchar", "text", "bpchar")): return "STRING"
    if t in ("smallint", "int2"): return "SMALLINT"
    if t in ("integer", "int", "int4"): return "INT"
    if t in ("bigint", "int8"): return "BIGINT"
    if t.startswith(("numeric", "decimal")):
        m = re.search(r"\((\d+)\s*,\s*(\d+)\)", t); return f"DECIMAL({m.group(1)},{m.group(2)})" if m else "DECIMAL(18,0)"
    if t in ("double precision", "float8", "float"): return "DOUBLE"
    if t in ("real", "float4"): return "FLOAT"
    if t in ("boolean", "bool"): return "BOOLEAN"
    if t == "date": return "DATE"
    if t.startswith("timestamp with time zone") or t == "timestamptz": return "TIMESTAMP"
    if t.startswith(("time without time zone", "time with time zone")) or t in ("time", "timetz"): return "STRING"   # no TIME type
    if t.startswith(("varbyte", "binary varying", "varbinary")): return "BINARY"
    if t == "super": return "STRING"                       # UNLOAD writes JSON text; parse_json() downstream if needed
    if t.startswith("timestamp"): return "TIMESTAMP_NTZ"
    raise ValueError("unmapped type " + t)

def _schema_filter(col):
    if SRC: return f"{col} IN (" + ",".join("'" + x.replace("'", "''") + "'" for x in sorted(SRC)) + ")"
    return f"{col} LIKE '" + SRC_PREFIX.replace("_", "\\\\_") + "%'"
def extract_ddl(cur):
    cur.execute(f"""SELECT n.nspname, c.relname, a.attnum, a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull,
                          a.attisdistkey, a.attsortkeyord
                   FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
                   WHERE {_schema_filter('n.nspname')} AND c.relkind = 'r' AND a.attnum > 0 AND NOT a.attisdropped
                   ORDER BY 1, 2, 3""")
    meta = collections.OrderedDict()
    for s, t, _, col, typ, nn, dk, sk in cur.fetchall():
        m = meta.setdefault((s, t), {"cols": [], "distkey": None, "sortkey": [], "pk": [], "defaults": {}})
        m["cols"].append({"name": col, "type": typ, "notnull": nn})
        if dk: m["distkey"] = col
        if sk and sk > 0: m["sortkey"].append((sk, col))
    cur.execute(f"""SELECT table_schema, table_name, column_name, column_default FROM information_schema.columns
                   WHERE {_schema_filter('table_schema')} AND column_default IS NOT NULL""")
    for s, t, col, d in cur.fetchall():
        if (s, t) in meta: meta[(s, t)]["defaults"][col] = d
    cur.execute(f"""SELECT n.nspname, k.relname, pg_get_constraintdef(c.oid) FROM pg_constraint c JOIN pg_class k ON k.oid = c.conrelid
                   JOIN pg_namespace n ON n.oid = k.relnamespace WHERE {_schema_filter('n.nspname')} AND c.contype = 'p'""")
    for s, t, d in cur.fetchall():
        if (s, t) in meta: meta[(s, t)]["pk"] = re.findall(r"\((.*)\)", d)[0].replace(" ", "").split(",")
    for m in meta.values(): m["sortkey"] = [c for _, c in sorted(m["sortkey"])]
    return meta

def ddl_source_text(s, t, m):
    lines = [f"  {c['name']} {c['type'].upper()}{' NOT NULL' if c['notnull'] else ''}" + (f" DEFAULT {m['defaults'][c['name']]}" if c['name'] in m['defaults'] else "") for c in m["cols"]]
    if m["pk"]: lines.append(f"  PRIMARY KEY ({', '.join(m['pk'])})")
    tail = (f" DISTKEY ({m['distkey']})" if m["distkey"] else "") + (f" SORTKEY ({', '.join(m['sortkey'])})" if m["sortkey"] else "")
    return f"CREATE TABLE {s}.{t} (\n" + ",\n".join(lines) + f"\n){tail};"

def convert_ddl(s, t, m):
    lines = []
    for c in m["cols"]:
        d = m["defaults"].get(c["name"]); FIRES["type_map"] += 1
        dd = ""
        if d is not None:
            FIRES["default"] += 1; dd = " DEFAULT " + re.sub(r"::[\w ]+(\(\d+(,\d+)?\))?$", "", d)
        lines.append(f"  {c['name']} {map_type(c['type'])}{' NOT NULL' if c['notnull'] else ''}{dd}")
    if m["pk"]: lines.append(f"  CONSTRAINT {t[:100]}_pk PRIMARY KEY ({', '.join(m['pk'])})"); FIRES["primary_key"] += 1
    cluster = list(dict.fromkeys(([m["distkey"]] if m["distkey"] else []) + m["sortkey"]))[:4]
    if m["distkey"]: FIRES["distkey"] += 1
    if m["sortkey"]: FIRES["sortkey"] += 1
    props = ["'delta.feature.timestampNtz' = 'supported'"] + (["'delta.feature.allowColumnDefaults' = 'supported'"] if m["defaults"] else [])
    sql = f"CREATE OR REPLACE TABLE {CAT}.{tgt_schema(s)}.{t} (\n" + ",\n".join(lines) + "\n) USING DELTA"
    if cluster: sql += f"\nCLUSTER BY ({', '.join(cluster)})"
    return sql + f"\nTBLPROPERTIES ({', '.join(props)});"

# ---------------- ETL rule engine ----------------
INT_TYPES = {"SMALLINT", "INT", "BIGINT"}
COLTYPES = {}                                             # column name -> databricks type (filled from DDL)
def P(sql, **kw):
    """parse a databricks template; placeholders __X__ are replaced by expression copies"""
    e = sqlglot.parse_one(sql, read="databricks")
    for k, v in kw.items():
        for col in list(e.find_all(exp.Column)):
            if col.name == f"__{k}__" and not col.table: col.replace(v.copy())
    return e
def unit_of(node):
    u = node.args.get("unit"); return (u.name if u is not None else "DAY").upper()
def is_int(e):
    if isinstance(e, (exp.Paren, exp.Neg)): return is_int(e.this)
    if isinstance(e, exp.Literal): return not e.is_string and re.fullmatch(r"-?\d+", e.name) is not None
    if isinstance(e, exp.Count): return True
    if isinstance(e, (exp.Sum, exp.Max, exp.Min)): return is_int(e.this)
    if isinstance(e, exp.Column): return COLTYPES.get(e.name) in INT_TYPES
    if isinstance(e, exp.Cast): return e.to.this in (exp.DataType.Type.INT, exp.DataType.Type.BIGINT, exp.DataType.Type.SMALLINT)
    if isinstance(e, (exp.Add, exp.Sub, exp.Mul)): return is_int(e.left) and is_int(e.right)
    return False
def dec_scale(e):
    """scale of a decimal-typed expression (max over referenced DECIMAL columns / casts), else None"""
    sc = []
    for c in e.find_all(exp.Column):
        m = re.match(r"DECIMAL\((\d+),(\d+)\)", COLTYPES.get(c.name, ""))
        if m: sc.append(int(m.group(2)))
    for c in e.find_all(exp.Cast):
        if c.to.this == exp.DataType.Type.DECIMAL and len(c.to.expressions) == 2: sc.append(int(c.to.expressions[1].name))
    return max(sc) if sc else None
TOK = [("YYYY", "lpad(CAST(year(__X__) AS STRING), 4, '0')"), ("HH24", "lpad(CAST(hour(__X__) AS STRING), 2, '0')"),
       ("MM", "lpad(CAST(month(__X__) AS STRING), 2, '0')"), ("DD", "lpad(CAST(day(__X__) AS STRING), 2, '0')"),
       ("MI", "lpad(CAST(minute(__X__) AS STRING), 2, '0')"), ("SS", "lpad(CAST(second(__X__) AS STRING), 2, '0')")]
def to_char_tzfree(x, fmt):
    parts, i = [], 0
    while i < len(fmt):
        for tok, tpl in TOK:
            if fmt.startswith(tok, i): parts.append(tpl); i += len(tok); break
        else:
            lit = fmt[i]; parts.append("'" + lit.replace("'", "\\'") + "'"); i += 1
    return P("concat(" + ", ".join(parts) + ")", X=x)
DAY_UP = {"DAY", "WEEK", "MONTH", "QUARTER", "YEAR"}

def rule(node):
    # R1 DATEDIFF: boundary-crossing semantics, Sunday-aligned weeks, tz-free (no session-TZ casts)
    if isinstance(node, (exp.TsOrDsDiff, exp.DateDiff, exp.DatetimeDiff, exp.TimestampDiff)):
        FIRES["datediff"] += 1; u = unit_of(node); a, b = node.expression, node.this
        T = {"DAY": "unix_date(CAST(__B__ AS DATE)) - unix_date(CAST(__A__ AS DATE))",
             "WEEK": "floor((unix_date(CAST(__B__ AS DATE)) - 3) / 7) - floor((unix_date(CAST(__A__ AS DATE)) - 3) / 7)",
             "MONTH": "(year(__B__) - year(__A__)) * 12 + month(__B__) - month(__A__)",
             "QUARTER": "(year(__B__) - year(__A__)) * 4 + quarter(__B__) - quarter(__A__)",
             "YEAR": "year(__B__) - year(__A__)",
             "HOUR": "(unix_date(CAST(__B__ AS DATE)) - unix_date(CAST(__A__ AS DATE))) * 24 + hour(__B__) - hour(__A__)",
             "MINUTE": "((unix_date(CAST(__B__ AS DATE)) - unix_date(CAST(__A__ AS DATE))) * 24 + hour(__B__) - hour(__A__)) * 60 + minute(__B__) - minute(__A__)"}[u]
        return P(f"CAST({T} AS BIGINT)", A=a, B=b)
    # R2 DATEADD -> timestampadd on NTZ (Redshift returns TIMESTAMP even for DATE input)
    if isinstance(node, (exp.TsOrDsAdd, exp.DateAdd, exp.TimestampAdd)):
        FIRES["dateadd"] += 1
        return P(f"timestampadd({unit_of(node)}, __N__, CAST(__X__ AS TIMESTAMP_NTZ))", N=node.expression, X=node.this)
    if isinstance(node, exp.Anonymous):
        n = node.name.upper(); ar = node.expressions
        if n == "RS_ADD_MONTHS":   # R3 ADD_MONTHS: last-day-of-month stays last-day; time of day preserved
            FIRES["add_months"] += 1
            return P("CASE WHEN last_day(__D__) = CAST(__D__ AS DATE) THEN timestampadd(DAY, unix_date(last_day(add_months(CAST(__D__ AS DATE), __N__))) - unix_date(CAST(__D__ AS DATE)), CAST(__D__ AS TIMESTAMP_NTZ)) ELSE timestampadd(MONTH, __N__, CAST(__D__ AS TIMESTAMP_NTZ)) END", D=ar[0], N=ar[1])
        if n == "RS_DATE_PART":    # R4 DATE_PART returns DOUBLE; dow is 0=Sunday
            FIRES["date_part"] += 1; u = ar[0].name.upper()
            if u in ("DOW", "DAYOFWEEK"): return P("CAST(dayofweek(__X__) - 1 AS DOUBLE)", X=ar[1])
            return P(f"CAST(extract({u} FROM __X__) AS DOUBLE)", X=ar[1])
        if n == "TRUNC" and len(ar) == 1:                     # R5 TRUNC(ts) -> DATE
            FIRES["trunc"] += 1; return P("CAST(__X__ AS DATE)", X=ar[0])
        if n == "ISNULL" and len(ar) == 2:                    # R6 ISNULL(a,b) == NVL
            FIRES["isnull"] += 1; return P("coalesce(__A__, __B__)", A=ar[0], B=ar[1])
    if isinstance(node, exp.MonthsBetween):                   # R7 full precision like Redshift float8
        FIRES["months_between"] += 1; return P("months_between(__A__, __B__, false)", A=node.this, B=node.expression)
    if isinstance(node, exp.TimestampTrunc) or isinstance(node, exp.DateTrunc):   # R8 date_trunc returns LTZ in Databricks
        FIRES["date_trunc"] += 1; u = unit_of(node)
        assert u in DAY_UP, f"sub-day DATE_TRUNC({u}) not tz-safe"
        return P(f"CAST(date_trunc('{u}', __X__) AS TIMESTAMP_NTZ)", X=node.this)
    if isinstance(node, exp.TimeToStr):                       # R9 TO_CHAR tz-free from components
        FIRES["to_char"] += 1
        fmt = node.args.get("rs_fmt") or node.args["format"].name
        return to_char_tzfree(node.this, fmt)
    if isinstance(node, exp.CurrentTimestamp):                # R10 GETDATE(): UTC wall clock, whole seconds
        FIRES["getdate"] += 1; return P("timestampadd(SECOND, unix_seconds(current_timestamp()), TIMESTAMP_NTZ'1970-01-01 00:00:00')")
    if isinstance(node, exp.FromBase):                        # R11 STRTOL
        FIRES["strtol"] += 1; return P("CAST(conv(__X__, __B__, 10) AS BIGINT)", X=node.this, B=node.expression)
    if isinstance(node, exp.Initcap):                         # R12 INITCAP: word = run of Unicode letters/digits
        FIRES["initcap"] += 1; return P(f"{UTIL}.rs_initcap(__X__)", X=node.this)
    if isinstance(node, exp.DecodeCase) or (isinstance(node, exp.Anonymous) and node.name.upper() == "DECODE"):   # R13 null-safe DECODE
        FIRES["decode"] += 1; ar = node.expressions; x, rest = ar[0], ar[1:]
        ifs = [exp.If(this=exp.NullSafeEQ(this=x.copy(), expression=rest[i].copy()), true=rest[i + 1].copy()) for i in range(0, len(rest) - 1, 2)]
        return exp.Case(ifs=ifs, default=rest[-1].copy() if len(rest) % 2 else None)
    if isinstance(node, exp.WithinGroup) and isinstance(node.this, (exp.GroupConcat,)):   # R14 LISTAGG
        FIRES["listagg"] += 1; g = node.this
        if isinstance(g.this, exp.Distinct):          # LISTAGG(DISTINCT col, sep): sqlglot folds sep into the Distinct node
            col, *rest = g.this.expressions; sep = rest[0] if rest else g.args.get("separator") or exp.Literal.string(",")
            first = exp.Distinct(expressions=[exp.Nullif(this=col.copy(), expression=exp.Literal.string(""))])
        else:
            col, sep = g.this, g.args.get("separator") or exp.Literal.string(",")
            first = exp.Nullif(this=col.copy(), expression=exp.Literal.string(""))
        order = node.expression.copy()
        if isinstance(g.this, exp.Distinct):          # Databricks: DISTINCT + WITHIN GROUP must order by the function input itself
            for o in order.find_all(exp.Ordered):
                if o.this == col: o.set("this", exp.Nullif(this=col.copy(), expression=exp.Literal.string("")))
        wg = exp.WithinGroup(this=exp.Anonymous(this="listagg", expressions=[first, sep.copy()]), expression=order)
        # Redshift: '' values are skipped, but a group whose non-NULL values are all '' yields ''; all-NULL yields NULL
        return P("CASE WHEN count(__C__) > 0 THEN coalesce(__W__, '') END", C=col, W=wg)
    if isinstance(node, exp.RegexpExtract):                   # R15 REGEXP_SUBSTR: '' (not NULL) when no match
        FIRES["regexp_substr"] += 1
        return P("CASE WHEN __X__ IS NULL THEN NULL ELSE coalesce(regexp_substr(__X__, __P__), '') END", X=node.this, P=node.expression)
    if isinstance(node, (exp.RowNumber, exp.Rank, exp.DenseRank)) or (isinstance(node, exp.Window) and isinstance(node.this, (exp.RowNumber, exp.Rank, exp.DenseRank))):
        if isinstance(node, exp.Window) and not node.args.get("_rs_typed"):     # R19 ranking functions return BIGINT in Redshift
            FIRES["rank_bigint"] += 1; node.set("_rs_typed", True)
            return exp.Cast(this=node, to=exp.DataType.build("BIGINT"))
    if isinstance(node, exp.Sum) and not isinstance(node.parent, exp.Window):
        sc = dec_scale(node.this)
        if sc is not None:                                                     # R20 SUM(decimal(p,s)) is numeric(38,s) in Redshift
            FIRES["sum_decimal38"] += 1
            return exp.Cast(this=node, to=exp.DataType.build(f"DECIMAL(38,{sc})"))
    if isinstance(node, exp.Window) and isinstance(node.this, exp.Sum) and not node.args.get("_rs_typed"):
        sc = dec_scale(node.this.this)
        if sc is not None:
            FIRES["sum_decimal38"] += 1; node.set("_rs_typed", True)
            return exp.Cast(this=node, to=exp.DataType.build(f"DECIMAL(38,{sc})"))
    if isinstance(node, exp.Div) and is_int(node.left) and is_int(node.right):   # R16 integer division truncates
        FIRES["int_div"] += 1; return exp.IntDiv(this=node.left.copy(), expression=node.right.copy())
    if isinstance(node, exp.DataType):                        # R17 TIMESTAMP -> NTZ, TIMESTAMPTZ -> TIMESTAMP, VARCHAR -> STRING
        if node.this == exp.DataType.Type.TIMESTAMP: FIRES["cast_timestamp_ntz"] += 1; return exp.DataType.build("TIMESTAMP_NTZ", dialect="databricks")
        if node.this == exp.DataType.Type.TIMESTAMPTZ: FIRES["cast_timestamptz"] += 1; return exp.DataType.build("TIMESTAMP", dialect="databricks")
        if node.this in (exp.DataType.Type.VARCHAR, exp.DataType.Type.CHAR, exp.DataType.Type.NVARCHAR): return exp.DataType.build("STRING")
        if node.this == exp.DataType.Type.BPCHAR: FIRES["cast_bpchar"] += 1; return exp.DataType.build("STRING")   # R21 deparsed views: ::bpchar (CHAR, no length)
    if isinstance(node, exp.Table) and not node.db and CTX["default_schema"] and node.name and node.name.lower() not in CTX.get("ctes", set()) \
            and not node.args.get("catalog"):                # unqualified reference -> object's own schema
        node.set("db", exp.to_identifier(CTX["default_schema"]))
    if isinstance(node, exp.Table) and is_src(node.db):   # R18 schema remap
        FIRES["table_ref"] += 1
        nt = node.copy()                                     # keep every other arg: a parenthesised join "(a JOIN b ON ..)" lives in Table.joins
        nt.set("this", exp.to_identifier(node.name)); nt.set("db", exp.to_identifier(tgt_schema(node.db))); nt.set("catalog", exp.to_identifier(CAT))
        return nt
    return node

def post(node):
    for k, v in list(node.args.items()):
        if isinstance(v, exp.Expression):
            nv = post(v)
            if nv is not v: node.set(k, nv)
        elif isinstance(v, list):
            node.set(k, [post(x) if isinstance(x, exp.Expression) else x for x in v])
    return rule(node)

# expected rule firings: counted on the Redshift text so a silent no-op fails the gate
EXPECT_PAT = {"datediff": r"\bDATEDIFF\s*\(", "dateadd": r"\bDATEADD\s*\(", "add_months": r"\bADD_MONTHS\s*\(", "date_part": r"\bDATE_PART\s*\(",
              "trunc": r"\bTRUNC\s*\(", "isnull": r"\bISNULL\s*\(", "months_between": r"\bMONTHS_BETWEEN\s*\(", "date_trunc": r"\bDATE_TRUNC\s*\(",
              "to_char": r"\bTO_CHAR\s*\(", "getdate": r"\bGETDATE\s*\(", "strtol": r"\bSTRTOL\s*\(", "initcap": r"\bINITCAP\s*\(", "decode": r"\bDECODE\s*\(",
              "listagg": r"\bLISTAGG\s*\(", "regexp_substr": r"\bREGEXP_SUBSTR\s*\(", "distkey": r"\bDISTKEY\b", "sortkey": r"\bSORTKEY\b",
              "rank_bigint": r"\b(ROW_NUMBER|RANK|DENSE_RANK)\s*\(", "procedure": r"\bCREATE OR REPLACE PROCEDURE\b", "raise_info": r"\bRAISE INFO\b", "call": r"^\s*CALL\b", "select_into": r"\bSELECT\b[^;]*?\bINTO\s+v_"}

DEPARSE = [   # R22: Redshift stores views deparsed (SHOW VIEW / pg_get_viewdef); map internal spellings back to the source syntax
    (r"\bdate_diff\s*\(\s*'(\w+)'::(?:text|character varying)\s*,", r"DATEDIFF(\1,"),
    (r"\bdate_add\s*\(\s*'(\w+)'::(?:text|character varying)\s*,", r"DATEADD(\1,"),
    (r"\bpgdate_part\s*\(\s*'(\w+)'::(?:text|character varying)\s*,", r"DATE_PART(\1,"),
    (r"\bdate_trunc\s*\(\s*'(\w+)'::(?:text|character varying)\s*,", r"DATE_TRUNC('\1',"),
    (r"('(?:[^']|'')*')::(?:text|character varying|varchar)\b(?!\s*\()", r"\1"),   # 'x'::text -> 'x' (format literals for R9 TO_CHAR/TO_DATE)
]
def deparse_normalise(src):
    out = src
    for pat, rep in DEPARSE: out = re.sub(pat, rep, out, flags=re.I)
    if out != src: FIRES["deparse"] += 1
    return out

def convert_sql(src, kind):
    # pre-parse: disambiguate constructs sqlglot folds together
    pre = re.sub(r"\bADD_MONTHS\s*\(", "RS_ADD_MONTHS(", src, flags=re.I)
    pre = re.sub(r"\bDATE_PART\s*\(", "RS_DATE_PART(", pre, flags=re.I)
    cluster = []
    m = re.search(r"\bDISTKEY\s*\(([^)]*)\)", pre, re.I)
    if m: cluster.append(m.group(1).strip()); FIRES["distkey"] += 1
    m = re.search(r"\b(?:COMPOUND\s+)?SORTKEY\s*\(([^)]*)\)", pre, re.I)
    if m: cluster += [c.strip() for c in m.group(1).split(",")]; FIRES["sortkey"] += 1
    pre = re.sub(r"\b(DISTKEY|(COMPOUND\s+)?SORTKEY)\s*\([^)]*\)|\bDISTSTYLE\s+\w+", "", pre, flags=re.I)
    tree = sqlglot.parse_one(pre, read="redshift")
    for tc in tree.find_all(exp.TimeToStr):                   # keep the original Redshift format string for R9
        f = re.search(r"TO_CHAR\s*\(\s*[\w.]+\s*,\s*'([^']*)'", src[src.upper().find("TO_CHAR"):], re.I)
    # map each TO_CHAR in order to its Redshift format literal
    fmts = re.findall(r"TO_CHAR\s*\([^,]+,\s*'([^']*)'\)", src, re.I)
    for tc, f in zip(list(tree.find_all(exp.TimeToStr)), fmts): tc.set("rs_fmt", f)
    out = post(tree).sql(dialect="databricks", pretty=True)
    cluster = list(dict.fromkeys(cluster))[:4]
    if kind == "CTAS":
        out = re.sub(r"^CREATE TABLE (\S+) AS", lambda mm: f"CREATE OR REPLACE TABLE {mm.group(1)}" + (f"\nCLUSTER BY ({', '.join(cluster)})" if cluster else "")
                     + "\nTBLPROPERTIES ('delta.feature.timestampNtz' = 'supported')\nAS", out)
    return out

# ---------------- PL/pgSQL procedure -> Databricks SQL procedure ----------------
class NeedsReview(Exception): """Not covered by deterministic rules: goes to sql/review/ for agent conversion."""
UNSUPPORTED_PLPGSQL = re.compile(r"\b(LOOP|FOR\s+\w+\s+IN|WHILE|EXECUTE|CURSOR|REFCURSOR|EXCEPTION\s+WHEN|RETURN\s+QUERY|GET\s+DIAGNOSTICS|COMMIT|ROLLBACK|RAISE\s+EXCEPTION|ELSIF)", re.I)
def convert_proc(src):
    FIRES["procedure"] += 1
    bad = UNSUPPORTED_PLPGSQL.search(src)
    if bad: raise NeedsReview(f"PL/pgSQL construct not covered by rules: {bad.group(0).strip()[:40]}")
    m = re.search(r"CREATE\s+(?:OR\s+REPLACE\s+)?PROCEDURE\s+\"?(\w+)\"?\.\"?(\w+)\"?\s*\((.*?)\)\s*(?:LANGUAGE\s+plpgsql\s+)?(?:SECURITY\s+\w+\s+)?AS\s*\$(\w*)\$\s*(?:DECLARE(.*?))?BEGIN(.*)END\s*;?\s*\$\4\$", src, re.S | re.I)
    if not m: raise NeedsReview("procedure shape not recognised")
    s, name, params, _, decl, body = m.groups(); decl = decl or ""
    plist = []
    for prm in [x.strip() for x in params.split(",") if x.strip()]:
        w = prm.split()
        if w[0].upper() in ("IN", "OUT", "INOUT"):
            if w[0].upper() != "IN": raise NeedsReview("OUT/INOUT parameters")
            w = w[1:]
        plist.append(f"{w[0]} {map_type(' '.join(w[1:]))}")
    decls = [d.strip() for d in decl.strip().split(";") if d.strip()]
    D = [f"  DECLARE {d.split()[0]} {map_type(' '.join(d.split()[1:]))};" for d in decls] + ["  DECLARE v_info STRING;"]
    stmts, out = [x.strip() for x in body.strip().split(";") if x.strip()], []
    for st in stmts:
        if re.match(r"SELECT .* INTO ", st, re.S | re.I):
            mm = re.match(r"SELECT (.*?) INTO (.*?)\s+FROM (.*)", st, re.S | re.I)
            q = convert_sql(f"SELECT {mm.group(1)} FROM {mm.group(3)}", "Q")
            out.append(f"  SET ({mm.group(2).strip()}) = ({q});"); FIRES["select_into"] += 1
        elif st.upper().startswith("IF "):
            mm = re.match(r"IF (.*?) THEN(.*)", st, re.S | re.I); out.append(f"  IF {mm.group(1)} THEN")
            rest = mm.group(2).strip()
            if rest.upper().startswith("RAISE INFO"):
                r2 = re.match(r"RAISE INFO '(.*?)%'\s*,\s*(\w+)", rest, re.S | re.I)
                out.append(f"    SET v_info = concat('{r2.group(1)}', {r2.group(2)});"); FIRES["raise_info"] += 1
            elif rest: out.append("    " + convert_sql(rest, "Q").replace("\n", " ") + ";")
        elif st.upper().startswith("RAISE INFO"):
            mm = re.match(r"RAISE INFO '(.*?)%'\s*,\s*(\w+)", st, re.S | re.I)
            out.append(f"    SET v_info = concat('{mm.group(1)}', {mm.group(2)});"); FIRES["raise_info"] += 1
        elif st.upper().startswith("ELSE"):
            out.append("  ELSE"); rest = st[4:].strip()
            if rest: out.append("    " + convert_sql(rest, "Q").replace("\n", " ") + ";")
        elif st.upper().startswith("END IF"): out.append("  END IF;")
        else: out.append("  " + convert_sql(st, "Q").replace("\n", " ") + ";")
    return (f"CREATE OR REPLACE PROCEDURE {CAT}.{tgt_schema(s)}.{name}({', '.join(plist)})\nLANGUAGE SQL\nSQL SECURITY INVOKER\nAS BEGIN\n"
            + "\n".join(D + out) + "\nEND")

UDF = f"""CREATE OR REPLACE FUNCTION {UTIL}.rs_initcap(s STRING) RETURNS STRING
COMMENT 'Redshift INITCAP semantics: capitalise first letter of every run of Unicode letters/digits, lower-case the rest'
RETURN array_join(transform(regexp_extract_all(lower(s), '([\\\\p{{L}}\\\\p{{N}}]+|[^\\\\p{{L}}\\\\p{{N}}]+)', 1),
                            w -> concat(upper(substr(w, 1, 1)), substr(w, 2))), '')"""


def convert_view(src, kind):
    """VIEW / MV / UDF text from SHOW VIEW, stv_mv_info or pg_proc -> Databricks."""
    t = re.sub(r"(?i)\s+with\s+no\s+schema\s+binding", "", src.strip().rstrip(";"))
    if kind == "MV":
        t = re.sub(r"(?i)\b(BACKUP\s+(YES|NO)|AUTO\s+REFRESH\s+(YES|NO))\b", "", t)
        mode = os.environ.get("MV_MODE", "mv")              # mv: Databricks materialized view; table: CTAS snapshot
        t = re.sub(r"(?i)^CREATE\s+MATERIALIZED\s+VIEW", "CREATE TABLE", t)
        out = convert_sql(t, "CTAS"); FIRES["materialized_view"] += 1
        if mode == "mv":
            out = re.sub(r"^CREATE OR REPLACE TABLE", "CREATE OR REPLACE MATERIALIZED VIEW", out)
            out = re.sub(r"\nTBLPROPERTIES \('delta.feature.timestampNtz' = 'supported'\)", "", out)
        return out
    if kind == "UDF":
        m = re.match(r"(?is)CREATE OR REPLACE FUNCTION (\w+)\.(\w+)\((.*?)\) RETURNS (.+?) (?:STABLE|VOLATILE|IMMUTABLE) AS \$\$(.*)\$\$ LANGUAGE sql", t)
        if not m: raise NeedsReview("UDF shape not recognised")
        s_, f, args, ret, body = m.groups()
        a = [x.strip() for x in args.split(",") if x.strip()]
        body = re.sub(r"\$(\d+)", lambda mm: f"p{mm.group(1)}", body.strip())
        sel = convert_sql(body if body.upper().startswith("SELECT") else f"SELECT {body}", "Q")
        sel = re.sub(r"^SELECT\s+", "", sel, flags=re.I)
        FIRES["sql_udf"] += 1
        def ut(x):                                         # unconstrained numeric in a signature accepts any scale
            if x.strip().lower() in ("numeric", "decimal"): FIRES["udf_numeric_widened"] += 1; return "DECIMAL(38,18)"
            return map_type(x)
        return (f"CREATE OR REPLACE FUNCTION {CAT}.{tgt_schema(s_)}.{f}(" + ", ".join(f"p{i+1} {ut(x)}" for i, x in enumerate(a))
                + f") RETURNS {ut(ret)} RETURN {sel}")
    if not re.match(r"(?i)CREATE\s+(OR\s+REPLACE\s+)?VIEW", t): raise NeedsReview("view text not a CREATE VIEW")
    t = re.sub(r"(?i)^CREATE\s+VIEW", "CREATE OR REPLACE VIEW", t)
    return convert_sql(t, "VIEW")

def unverified_functions(sql):
    """Function names sqlglot could not map to a known Databricks function: check each one."""
    try: return sorted({f.name.lower() for f in sqlglot.parse_one(sql, read="databricks").find_all(exp.Anonymous)})
    except Exception: return []

def convert_object(e, s, src):
    """Returns converted text; raises NeedsReview. Counts EXPECT only if conversion succeeds."""
    kind = e["kind"]; CTX["default_schema"] = s
    CTX["ctes"] = {m.lower() for m in re.findall(r"(?i)(?:WITH|,)\s*\"?(\w+)\"?\s+AS\s*\(", src)}
    if src.lstrip().startswith("-- SHOW"): raise NeedsReview(src.splitlines()[0][3:])
    if kind == "PROC" and "--@@" in src:                       # simulated estate: DDL --@@ PROC --@@ CALL ...
        parts = [p.strip() for p in src.split("--@@")]
        conv = [convert_sql(parts[0], "DDL") + "\nTBLPROPERTIES ('delta.feature.timestampNtz' = 'supported')", convert_proc(parts[1])]
        for p in parts[2:]:
            mm = re.match(r"CALL\s+(\w+)\.(\w+)\((.*)\)\s*;?\s*$", p, re.S | re.I)
            conv.append(f"CALL {CAT}.{tgt_schema(mm.group(1))}.{mm.group(2)}({mm.group(3)})"); FIRES["call"] += 1
        return "\n;\n--@@\n".join(conv) + "\n;"
    if kind == "PROC": return convert_proc(src) + "\n;"
    if kind in ("VIEW", "MV", "UDF"): return convert_view(src, kind) + ";"
    if kind == "SCRIPT":
        out = []
        for st in sqlglot.transpile(src, read="redshift", write="redshift"):   # split statements safely
            if re.match(r"(?i)\s*(BEGIN|END|COMMIT|ANALYZE|VACUUM|GRANT|REVOKE|SET\s)", st): continue
            if re.match(r"(?i)\s*(UNLOAD|COPY)\b", st): raise NeedsReview("COPY/UNLOAD in script: map to Auto Loader / COPY INTO by hand")
            out.append(convert_sql(st, "CTAS" if re.match(r"(?i)\s*CREATE\s+TABLE\s+\S+\s+AS", st) else "Q") + ";")
        return "\n--@@\n".join(out)
    k2 = "CTAS" if src.lstrip().upper().startswith("CREATE TABLE") else "VIEW"
    return convert_sql(src, k2) + ";"

def main():
    import rs, manifest, copy
    cur = rs.connect().cursor()
    man = manifest.load()
    base = {(A["schema"], m["table"]) for A in man["apps"].values() for m in A["tables"]}
    meta = collections.OrderedDict((k, v) for k, v in extract_ddl(cur).items() if k in base)   # base tables only, not ETL outputs
    files = {}; srcddl = collections.defaultdict(list); review = []
    for (s, t), m in meta.items():
        for c in m["cols"]: COLTYPES[c["name"]] = map_type(c["type"])
        srcddl[s].append(ddl_source_text(s, t, m))
        files[f"ddl/{tgt_schema(s)}/{t}.sql"] = convert_ddl(s, t, m)
    os.makedirs("source/extracted", exist_ok=True)
    for s, d in srcddl.items(): open(f"source/extracted/{s}.sql", "w").write("\n\n".join(d) + "\n")
    files["ddl/_util/rs_initcap.sql"] = UDF + ";"
    etl_index = []; unverified = collections.Counter()
    resolved = set(json.load(open("sql/review/resolved.json"))) if os.path.exists("sql/review/resolved.json") else set()
    for app, A in man["apps"].items():
        s = A["schema"]
        for e in sorted(A["etl"], key=lambda x: (x.get("level", 0), x.get("file") or "")):
            f = e["file"]; src = deparse_normalise(open(f"estate/etl/{s}/{f}").read()); name = f"etl/{tgt_schema(s)}/{f}"
            if name in resolved:                                    # converted by the agent; keep its file
                files[name] = open(f"sql/{name}").read(); etl_index.append({"app": app, "schema": s, "file": f, "kind": e["kind"], "by": "agent"}); continue
            snap = copy.copy(FIRES)
            try:
                out = convert_object(e, s, src)
            except Exception as ex:
                FIRES.clear(); FIRES.update(snap)
                reason = str(ex) if isinstance(ex, NeedsReview) else f"{type(ex).__name__}: {str(ex)[:200]}"
                review.append({"file": name, "source": f"estate/etl/{s}/{f}", "kind": e["kind"], "reason": reason})
                os.makedirs(os.path.dirname(f"sql/review/{name}"), exist_ok=True)
                open(f"sql/review/{name}", "w").write(f"-- NEEDS REVIEW: {reason}\n-- source: estate/etl/{s}/{f}\n{src}")
                continue
            for k, p in EXPECT_PAT.items(): EXPECT[k] += len(re.findall(p, src, re.I | re.M | re.S))
            for part in out.split("--@@"):
                for fn in unverified_functions(part.strip().rstrip(";")): unverified[fn] += 1
            files[name] = out
            etl_index.append({"app": app, "schema": s, "file": f, "kind": e["kind"], "by": "rules"})
    # ---- validate every file with sqlglot (databricks) ----
    bad = []
    for name, sql in files.items():
        for part in sql.split("--@@"):
            if "PROCEDURE" in part.upper() and "LANGUAGE SQL" in part.upper(): continue    # SQL scripting body: validated by execution
            try: sqlglot.parse(part, read="databricks", error_level=sqlglot.ErrorLevel.RAISE)
            except Exception as e: bad.append((name, str(e)[:200]))
        os.makedirs(os.path.dirname(f"sql/{name}"), exist_ok=True); open(f"sql/{name}", "w").write(sql)
    # ---- quality gate: every Redshift construct occurrence must be matched by its rule ----
    gate = {k: {"source_occurrences": EXPECT[k], "rule_fired": FIRES[k] - (0 if k not in ("distkey", "sortkey") else sum(1 for m in meta.values() if (m['distkey'] if k == 'distkey' else m['sortkey'])))} for k in EXPECT_PAT}
    gate_fail = {k: v for k, v in gate.items() if v["source_occurrences"] != v["rule_fired"]}
    rs_builtin_ok = {"rs_initcap", "btrim", "conv", "regexp_substr"}   # rule outputs (R11, R15) / same semantics
    unv = {k: v for k, v in unverified.items() if k not in rs_builtin_ok}
    json.dump({"fires": FIRES, "gate": gate, "gate_fail": gate_fail, "sqlglot_fail": bad, "etl": etl_index, "needs_review": review,
               "unverified_functions": unv, "tables": len(meta), "files": len(files)}, open("sql/convert_report.json", "w"), indent=1, default=dict)
    print(f"[PHASE 3] tables={len(meta)} files={len(files)} etl={len(etl_index)} needs_review={len(review)} sqlglot_fail={len(bad)} "
          f"gate_fail={gate_fail} unverified_functions={len(unv)}")
    for b in bad[:10]: print("  ", b)
    for r in review[:10]: print("   REVIEW", r["file"], "-", r["reason"])
    if unv: print("   UNVERIFIED FUNCTIONS (confirm Databricks semantics, add a rule + test if they differ):", dict(collections.Counter(unv).most_common(15)))
    print("rule fires:", dict(FIRES))
if __name__ == "__main__": main()
