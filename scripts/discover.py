"""Discover a live Redshift database and write the migration manifest + source object files. Read-only on the source.

usage: discover.py [--schemas s1,s2] [--include REGEX] [--exclude REGEX] [--sql-dir DIR] [--no-key-probe]
Writes estate/manifest.json, estate/etl/<schema>/NNN_<kind>_<object>.sql (views, MVs, procedures, SQL UDFs),
estate/discovery.json (inventory, sizes, unsupported features, review items).
Env: KEY_PROBE_MAX_ROWS (default 200000000), APP_FROM (schema|prefix; app name = schema minus SRC_PREFIX)."""
import os, re, sys, json, argparse, collections, concurrent.futures as cf
import sqlglot
from sqlglot import exp
import rs

ap = argparse.ArgumentParser()
ap.add_argument("--schemas"); ap.add_argument("--include"); ap.add_argument("--exclude")
ap.add_argument("--sql-dir", help="extra ETL .sql files kept outside the cluster (repo, scheduler); converted, not executed on source")
ap.add_argument("--no-key-probe", action="store_true")
a = ap.parse_args()
PROBE_MAX = int(os.environ.get("KEY_PROBE_MAX_ROWS", "200000000"))
SYS = {"information_schema", "catalog_history", "pg_catalog", "pg_internal", "pg_automv", "pg_auto_copy", "pg_mv", "pg_s3"}
UNSUPPORTED_TYPES = ("geometry", "geography", "hllsketch")
MAP_WITH_NOTE = {"super": "STRING (UNLOAD writes JSON text; parse_json() in Databricks if needed)", "varbyte": "BINARY",
                 "time without time zone": "STRING (Databricks has no TIME)", "time with time zone": "STRING (Databricks has no TIMETZ)"}
CTAS = re.compile(r'\s*CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?("?\w+"?)\.("?\w+"?)[^;]*?\bAS\s*\(?\s*(?:SELECT|WITH)\b(?![^;]*;\s*\S)', re.I | re.S)
# a --sql-dir file holding exactly one CREATE TABLE ... AS SELECT whose table exists becomes a CTAS model (rebuilt and reconciled, not copied)
VOLATILE = re.compile(r"\b(GETDATE|SYSDATE|CURRENT_TIMESTAMP|CURRENT_DATE|TIMEOFDAY|RANDOM|NOW)\b\s*(\(\s*\))?\s+(?:AS\s+)?\"?(\w+)\"?", re.I)

c = rs.connect(); k = c.cursor()
def q(sql, *p): k.execute(sql, p or None); return k.fetchall()
def lit(xs): return ",".join("'" + x.replace("'", "''") + "'" for x in xs) or "''"

# ---------------- schemas ----------------
all_s = [r[0] for r in q("SELECT nspname FROM pg_namespace WHERE nspname NOT LIKE 'pg\\\\_%' ORDER BY 1") if r[0] not in SYS]
ext = {r[0]: r[1] for r in q("SELECT schemaname, databasename FROM svv_external_schemas")}
sel = [s for s in all_s if s not in ext]
if a.schemas: sel = [s for s in sel if s in a.schemas.split(",")]
if a.include: sel = [s for s in sel if re.search(a.include, s)]
if a.exclude: sel = [s for s in sel if not re.search(a.exclude, s)]
if not sel: sys.exit("no schemas selected")
S = lit(sel)

# ---------------- relations ----------------
def _mvs():
    for sql in ("SELECT TRIM(schema_name), TRIM(name) FROM svv_mv_info",   # Serverless + provisioned
                "SELECT TRIM(schema), TRIM(name) FROM stv_mv_info"):       # older provisioned (superuser)
        try: return {(r[0], r[1]) for r in q(sql)}
        except Exception as e:
            if not c.autocommit: c.rollback()
            last = e
    print(f"WARN materialized views not listed ({last}); MVs will be reported as views"); return set()
mvs = _mvs()
rels = q(f"""SELECT n.nspname, c.relname, c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname IN ({S}) AND c.relkind IN ('r','v') ORDER BY 1, 2""")
tables = [(s, t) for s, t, kd in rels if kd == "r" and not t.startswith("mv_tbl__")]
views = [(s, t) for s, t, kd in rels if kd == "v"]
size = {(r[0], r[1]): (int(r[2] or 0), int(r[3] or 0)) for r in q(f'SELECT "schema", "table", size, tbl_rows FROM svv_table_info WHERE "schema" IN ({S})')}
cols = collections.defaultdict(list)
for s, t, col, ty, nn in q(f"""SELECT n.nspname, c.relname, a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull
        FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname IN ({S}) AND c.relkind IN ('r','v') AND a.attnum > 0 AND NOT a.attisdropped ORDER BY n.nspname, c.relname, a.attnum"""):
    cols[(s, t)].append((col, ty, nn))
# late-binding views are not in pg_attribute: get their columns from pg_get_late_binding_view_cols
try:
    for s, t, col, ty, _ in q("SELECT * FROM pg_get_late_binding_view_cols() cols(s name, v name, c name, t varchar, n int)"):
        if s in sel and not cols[(s, t)]: cols[(s, t)].append((col, ty, False))
except Exception: c.rollback() if not c.autocommit else None
pk = {}
for s, t, d in q(f"""SELECT n.nspname, k.relname, pg_get_constraintdef(c.oid) FROM pg_constraint c JOIN pg_class k ON k.oid = c.conrelid
                    JOIN pg_namespace n ON n.oid = k.relnamespace WHERE n.nspname IN ({S}) AND c.contype IN ('p','u')"""):
    if (s, t) not in pk or d.upper().startswith("PRIMARY"): pk[(s, t)] = [x.strip().strip('"') for x in re.findall(r"\((.*)\)", d)[0].split(",")]

def count(o):
    kk = rs.connect().cursor(); kk.execute(f'SELECT COUNT(*) FROM "{o[0]}"."{o[1]}"'); return o, kk.fetchone()[0]
with cf.ThreadPoolExecutor(int(os.environ.get("THREADS", "8"))) as ex: rows = dict(ex.map(count, tables))

# ---------------- key detection (for Lakebridge join columns and big-table partitioning) ----------------
def candidates(t, cl):
    names = [x[0] for x in cl]; nn = {x[0] for x in cl if x[2]}
    pref = ["id", f"{t}_id", f"{t.rstrip('s')}_id"] + [n for n in names if re.search(r"(_id|_key|_sk|_no|_number|_code)$", n)]
    return [n for n in dict.fromkeys(pref) if n in names and (n in nn or not nn)][:4]
def probe(job):
    (s, t), cand, n = job
    if not cand or n == 0 or n > PROBE_MAX: return (s, t), None
    kk = rs.connect().cursor()
    parts = ", ".join('COUNT(DISTINCT "%s"), COUNT("%s")' % (x, x) for x in cand)
    kk.execute(f'SELECT COUNT(*), {parts} FROM "{s}"."{t}"')
    r = kk.fetchone()
    for i, x in enumerate(cand):
        if r[1 + 2 * i] == r[0] == r[2 + 2 * i]: return (s, t), [x]
    return (s, t), None
key = {o: pk[o] for o in tables if o in pk}
if not a.no_key_probe:
    jobs = [(o, candidates(o[1], cols[o]), rows.get(o, 0)) for o in tables if o not in key]
    with cf.ThreadPoolExecutor(8) as ex: key.update({o: v for o, v in ex.map(probe, jobs) if v})
def key_range(o):
    kc = key.get(o)
    if not kc or len(kc) != 1 or rows.get(o, 0) < 5_000_000: return None
    ty = next((x[1] for x in cols[o] if x[0] == kc[0]), "")
    if not re.match(r"(smallint|integer|bigint|numeric)", ty): return None
    k.execute(f'SELECT MIN("{kc[0]}"), MAX("{kc[0]}") FROM "{o[0]}"."{o[1]}"'); lo, hi = k.fetchone(); return [str(lo), str(hi)]

# ---------------- code objects ----------------
def show(kind, name):
    k.execute(f"SHOW {kind} {name}"); return "\n".join(r[0] for r in k.fetchall())
code = []          # (schema, kind, object, text)
for s, v in views:
    try: txt = show("VIEW", f'"{s}"."{v}"')
    except Exception as e: code.append((s, "MV" if (s, v) in mvs else "VIEW", v, f"-- SHOW VIEW failed: {e}")); continue
    txt = txt.strip().rstrip(";")
    if not re.match(r"(?i)\s*CREATE\b", txt):      # Serverless SHOW VIEW returns only the deparsed SELECT: add the header back
        txt = f'CREATE {"MATERIALIZED VIEW" if (s, v) in mvs else "OR REPLACE VIEW"} "{s}"."{v}" AS\n{txt}'
    code.append((s, "MV" if (s, v) in mvs else "VIEW", v, txt))
for s, p, args in q(f"""SELECT n.nspname, p.proname, oidvectortypes(p.proargtypes) FROM pg_proc_info p JOIN pg_namespace n ON n.oid = p.pronamespace
                       WHERE n.nspname IN ({S}) AND p.prokind = 'p' ORDER BY 1, 2"""):
    code.append((s, "PROC", p, show("PROCEDURE", f'"{s}"."{p}"({args})').strip()))
udf_other = []
for s, f, args, ret, lang, src in q(f"""SELECT n.nspname, p.proname, oidvectortypes(p.proargtypes), format_type(p.prorettype, NULL), l.lanname, p.prosrc
        FROM pg_proc_info p JOIN pg_namespace n ON n.oid = p.pronamespace JOIN pg_language l ON l.oid = p.prolang
        WHERE n.nspname IN ({S}) AND p.prokind = 'f' ORDER BY 1, 2"""):
    if lang == "sql": code.append((s, "UDF", f, f"CREATE OR REPLACE FUNCTION {s}.{f}({args}) RETURNS {ret} STABLE AS $$ {src.strip()} $$ LANGUAGE sql"))
    else: udf_other.append({"object": f"{s}.{f}({args})", "language": lang, "reason": "Python/Lambda UDF: rewrite as Python UDF or SQL by hand"})
if a.sql_dir:                                   # scripts that live outside the cluster
    for root, _, fs in os.walk(a.sql_dir):
        for f in sorted(fs):
            if f.lower().endswith(".sql"):
                txt = open(os.path.join(root, f), errors="replace").read()
                ct = CTAS.match(txt)
                if ct and ct.group(1).strip('"') in sel and (ct.group(1).strip('"'), ct.group(2).strip('"')) in set(tables):
                    code.append((ct.group(1).strip('"'), "CTAS", ct.group(2).strip('"'), txt.strip().rstrip(";"))); continue   # model, not data
                m = re.search(r"\b(?:INSERT\s+INTO|CREATE\s+TABLE|FROM)\s+\"?(\w+)\"?\.", txt, re.I)
                code.append((m.group(1) if m and m.group(1) in sel else sel[0], "SCRIPT", re.sub(r"\W+", "_", os.path.splitext(f)[0]), txt.strip()))

# ---------------- dependency levels among code objects ----------------
names = {(s, o) for s, kd, o, _ in code if kd in ("VIEW", "MV", "CTAS")}
deps = {}
for s, kd, o, txt in code:
    d = set()
    try:
        for tb in sqlglot.parse_one(re.sub(r"(?i)with no schema binding", "", txt), read="redshift").find_all(exp.Table):
            ref = (tb.db or s, tb.name)
            if ref in names and ref != (s, o): d.add(ref)
    except Exception: pass
    if kd in ("PROC", "SCRIPT"): d |= names            # run procedures/scripts after all views
    deps[(s, o)] = d
level = {}
def lv(n, seen=()):
    if n in level: return level[n]
    if n in seen: return 0                             # cycle guard
    level[n] = 0 if not deps.get(n) else 1 + max(lv(x, seen + (n,)) for x in deps[n]); return level[n]
for s, _, o, _ in code: lv((s, o))

# ---------------- write files + manifest ----------------
pfx = os.environ.get("SRC_PREFIX", "")
def app_of(s): return re.sub("^" + re.escape(pfx), "", s) if pfx else s
apps = collections.OrderedDict((app_of(s), {"schema": s, "tables": [], "etl": []}) for s in sel)
unsupported = [{"object": f"{s}.{t}", "column": col, "type": ty, "reason": "no Databricks equivalent; decide WKT/binary/drop with the user"}
               for (s, t), cl in cols.items() for col, ty, _ in cl if ty.lower().startswith(UNSUPPORTED_TYPES)]
notes = [{"object": f"{s}.{t}", "column": col, "type": ty, "target": MAP_WITH_NOTE[ty.lower().split("(")[0]]}
         for (s, t), cl in cols.items() for col, ty, _ in cl if ty.lower().split("(")[0] in MAP_WITH_NOTE]
derived = {(s, o) for s, kd, o, _ in code if kd == "CTAS"}
for s, t in tables:
    if (s, t) in derived: continue                   # built by its CTAS script on the target
    sz = size.get((s, t), (0, 0))
    apps[app_of(s)]["tables"].append({"table": t, "rows": rows[(s, t)], "cols": [x[0] for x in cols[(s, t)]], "pk": pk.get((s, t), []),
                                      "key": key.get((s, t)), "key_range": key_range((s, t)), "size_mb": sz[0]})
order = sorted(code, key=lambda x: (level[(x[0], x[2])], x[0], x[2]))
for i, (s, kd, o, txt) in enumerate(order):
    f = f"{i:04d}_{kd.lower()}_{o}.sql"; os.makedirs(f"estate/etl/{s}", exist_ok=True); open(f"estate/etl/{s}/{f}", "w").write(txt + "\n")
    out = o if kd in ("VIEW", "MV", "CTAS") else None
    vc = [x[0] for x in cols.get((s, o), [])]
    keys = None
    if out and not a.no_key_probe:
        cand = candidates(o, [(x, "", False) for x in vc])
        try: keys = probe(((s, o), cand, PROBE_MAX))[1]
        except Exception: keys = None
    apps[app_of(s)]["etl"].append({"kind": kd, "object": o, "output": out, "file": f, "level": level[(s, o)], "keys": keys,
                                   "drop": sorted({m.group(3) for m in VOLATILE.finditer(txt)} & set(vc)), "rows": rows.get((s, o))})
man = {"mode": "live", "database": os.environ.get("RS_DB"), "apps": apps}
os.makedirs("estate", exist_ok=True); json.dump(man, open("estate/manifest.json", "w"), indent=1)
kinds = collections.Counter(kd for _, kd, _, _ in code)
disc = {"schemas": sel, "external_schemas": ext, "tables": len(tables) - len(derived), "ctas_from_scripts": len(derived), "rows": sum(v for o, v in rows.items() if o not in derived),
        "size_mb": sum(v[0] for o, v in size.items() if o in rows), "code_objects": dict(kinds),
        "keyless_tables": [f"{s}.{t}" for s, t in tables if not key.get((s, t))],
        "unsupported_types": unsupported, "mapped_with_note": notes, "manual_udfs": udf_other,
        "datashares": [list(r) for r in q("SELECT share_name, share_type FROM svv_datashares")]}
json.dump(disc, open("estate/discovery.json", "w"), indent=1, default=str)
print(f"[DISCOVER] schemas={len(sel)} tables={len(tables)} rows={sum(rows.values()):,} size_mb={disc['size_mb']:,} code={dict(kinds)} "
      f"keyless={len(disc['keyless_tables'])} unsupported_cols={len(unsupported)} manual_udfs={len(udf_other)} external_schemas={len(ext)}")
