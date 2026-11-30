"""Schema fidelity check: every column of every object, Redshift type vs Databricks type under the v5 type map.
usage: schema_check.py <out.json>"""
import os, sys, json, collections, concurrent.futures as cf, rs, dbsql, manifest, convert_v5 as C
CAT = os.environ["CATALOG"]; man = manifest.load()
objs = [(s, o) for s, o, *_ in manifest.reconcilable(man)]
k = rs.connect().cursor()
k.execute(f"""SELECT n.nspname, c.relname, a.attname, format_type(a.atttypid, a.atttypmod) FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid
             JOIN pg_namespace n ON n.oid=c.relnamespace WHERE {C._schema_filter('n.nspname')} AND c.relkind IN ('r','v') AND a.attnum>0 AND NOT a.attisdropped""")
src = collections.defaultdict(dict)
for s, t, c, ty in k.fetchall(): src[(s, t)][c] = ty
def expected(ty):
    t = ty.lower()
    if t in ("text", "character varying") or t.startswith(("character", "varchar")): return "string"
    if t == "numeric": return "decimal(38,0)?"     # unconstrained numeric (views): any decimal accepted with same scale semantics
    return C.map_type(t).lower().replace(" ", "")
def check(o):
    s, t = o
    d = {r[0]: r[1].lower().replace(" ", "") for r in dbsql.sql(f"DESCRIBE TABLE {CAT}.{C.tgt_schema(s)}.{t}")[1] if r[0] and not r[0].startswith("#") and r[0].strip()}
    bad = []
    for c, ty in src[o].items():
        exp, got = expected(ty), d.get(c)
        if got is None: bad.append((c, ty, None, "missing"))
        elif exp.endswith("?"):
            if not got.startswith("decimal"): bad.append((c, ty, got, "expected decimal"))
        elif exp != got: bad.append((c, ty, got, exp))
    extra = [c for c in d if c not in src[o]]
    return f"{s}.{t}", bad, extra
with cf.ThreadPoolExecutor(8) as ex: res = list(ex.map(check, objs))
bad = [(o, b, x) for o, b, x in res if b or x]
cnt = collections.Counter((ty, got) for _, b, _ in bad for _, ty, got, _ in b)
json.dump({"objects": len(res), "columns": sum(len(src[o]) for o in objs), "mismatched_objects": len(bad),
           "by_type": [[a, b, n] for (a, b), n in cnt.most_common()], "detail": bad}, open(sys.argv[1], "w"), indent=1)
print(f"[SCHEMA] objects={len(res)} columns={sum(len(src[o]) for o in objs)} mismatched_objects={len(bad)}"); print(cnt.most_common())
for o, b, x in bad[:12]: print(" ", o, b, x)
