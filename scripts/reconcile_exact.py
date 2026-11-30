"""Cross-check reconciler (independent of Lakebridge), tz-neutral, no trimming, NULL distinct from ''.
Objects up to EXACT_MAX_ROWS (default 2,000,000): exact full row-level multiset comparison.
Larger objects: column-profile comparison computed in-engine on both sides (row count, per column non-null count,
distinct count, min, max, and sum for numerics / sum(length) for strings).  usage: reconcile_exact.py <out.json> [schema.object ...]"""
import os, sys, json, datetime as dt, decimal, collections, concurrent.futures as cf, rs, dbsql, manifest, convert_v5 as C
CAT = os.environ["CATALOG"]; OUT = sys.argv[1]; only = sys.argv[2:]
man = manifest.load(); EXACT_MAX = int(os.environ.get("EXACT_MAX_ROWS", "2000000"))
DROP = {}                             # volatile columns (GETDATE() etc.) per object, from the manifest
def objects():
    for s, o, kind, keys, drop, rows in manifest.reconcilable(man):
        DROP[(s, o)] = set(drop or []); yield s, o, kind
def rs_norm(v):
    if v is None: return None
    if isinstance(v, bool): return "true" if v else "false"
    if isinstance(v, dt.datetime):
        if v.tzinfo: v = v.astimezone(dt.timezone.utc).replace(tzinfo=None)
        return v.strftime("%Y-%m-%d %H:%M:%S.%f")
    if isinstance(v, dt.date): return v.isoformat()
    if isinstance(v, float): return repr(v)
    if isinstance(v, decimal.Decimal): return str(v)
    return str(v)
def db_norm(v, ty):
    if v is None: return None
    if ty in ("timestamp_ntz", "timestamp"):
        d, _, f = v.partition("."); return f"{d}.{f.ljust(6, '0')}"
    if ty in ("double", "float"): return repr(float(v))
    return v
RS_NUM = {20, 21, 23, 700, 701, 1700}; RS_TS = {1114, 1184}; RS_BOOL = {16}
def profile(s, o, kind, ts):
    c = rs.connect(); k = c.cursor(); k.execute("SET timezone TO 'UTC'"); k.execute(f'SELECT * FROM "{s}"."{o}" LIMIT 0')
    desc0 = [(d[0], d[1]) for d in k.description if d[0] not in DROP.get((s, o), set())]
    dd = {r[0]: r[1].lower() for r in dbsql.sql(f"DESCRIBE {CAT}.{ts}.{o}")[1] if r[0] and not r[0].startswith("#")}
    rsx, dbx = ["COUNT(*)"], ["CAST(COUNT(*) AS STRING)"]
    for x, oid in desc0:
        q, b, ty = f'"{x}"', f"`{x}`", dd.get(x, "")
        if oid in RS_TS:
            rv = f"TO_CHAR({q}, 'YYYY-MM-DD HH24:MI:SS.US')"           # session TZ forced to UTC below; timestamptz renders as UTC
            dv = (f"date_format(timestampadd(MICROSECOND, unix_micros({b}), TIMESTAMP_NTZ'1970-01-01 00:00:00'), 'yyyy-MM-dd HH:mm:ss.SSSSSS')"
                  if ty == "timestamp" else f"date_format({b}, 'yyyy-MM-dd HH:mm:ss.SSSSSS')")
        elif oid in RS_NUM and oid in (700, 701): rv, dv = f"CAST({q} AS DECIMAL(38,8))", f"CAST({b} AS DECIMAL(38,8))"
        elif oid in RS_BOOL: rv, dv = f"CASE WHEN {q} THEN 'true' WHEN NOT {q} THEN 'false' END", f"CAST({b} AS STRING)"
        else: rv, dv = q, b
        rsx += [f"COUNT({q})", f"COUNT(DISTINCT {rv})", f"MIN({rv})::VARCHAR", f"MAX({rv})::VARCHAR"]
        dbx += [f"CAST(COUNT({b}) AS STRING)", f"CAST(COUNT(DISTINCT {dv}) AS STRING)", f"CAST(MIN({dv}) AS STRING)", f"CAST(MAX({dv}) AS STRING)"]
        if oid in RS_NUM: rsx.append(f"SUM(CAST({q} AS DECIMAL(38,8)))::VARCHAR"); dbx.append(f"CAST(SUM(CAST({b} AS DECIMAL(38,8))) AS STRING)")
        elif oid not in RS_TS and oid not in RS_BOOL and oid != 1082:
            rsx.append(f"SUM(LEN({q}))::VARCHAR"); dbx.append(f"CAST(SUM(length({b})) AS STRING)")
    k.execute(f'SELECT {", ".join(rsx)} FROM "{s}"."{o}"'); a = [None if v is None else str(v) for v in k.fetchone()]; c.close()
    b = [None if v is None else str(v) for v in dbsql.sql(f"SELECT {', '.join(dbx)} FROM {CAT}.{ts}.{o}")[1][0]]
    norm = lambda v: None if v is None else (str(decimal.Decimal(v).normalize()) if v.replace(".", "", 1).replace("-", "", 1).isdigit() else v)
    diff = [i for i, (x, y) in enumerate(zip(a, b)) if norm(x) != norm(y)]
    return {"object": f"{s}.{o}", "target": f"{CAT}.{ts}.{o}", "kind": kind, "method": "profile", "source_rows": int(a[0]), "target_rows": int(b[0]),
            "matched_rows": int(a[0]) if not diff else 0, "columns": len(desc0), "profile_mismatches": [{"expr": rsx[i], "source": a[i], "target": b[i]} for i in diff[:10]],
            "status": "PASS" if not diff else "FAIL"}
def compare(job):
    s, o, kind = job; ts = C.tgt_schema(s)
    try:
        kc = rs.connect().cursor(); kc.execute(f'SELECT COUNT(*) FROM "{s}"."{o}"'); n = kc.fetchone()[0]
        if n > EXACT_MAX: return profile(s, o, kind, ts)
        c = rs.connect(); k = c.cursor(); k.execute("SET extra_float_digits TO 2")
        k.execute(f"SELECT * FROM {s}.{o} LIMIT 0"); desc0 = [(d[0], d[1]) for d in k.description if d[0] not in DROP.get((s, o), set())]; cols = [x for x, _ in desc0]
        # float4/float8 (oid 700/701): compute nodes return 15-digit text regardless of extra_float_digits -> fetch exact text via ::VARCHAR
        sel = [f'"{x}"::VARCHAR' if oid in (700, 701) else f'"{x}"' for x, oid in desc0]
        k.execute(f"SELECT {', '.join(sel)} FROM {s}.{o}")
        src = [tuple((repr(float(v)) if v is not None else None) if oid in (700, 701) else rs_norm(v) for v, (_, oid) in zip(r, desc0)) for r in k.fetchall()]; c.close()
        desc = {r[0]: r[1] for r in dbsql.sql(f"DESCRIBE {CAT}.{ts}.{o}")[1] if r[0] and not r[0].startswith("#")}
        dtypes = [desc[x].lower() for x in cols]
        exprs = []
        for x, ty in zip(cols, dtypes):
            if ty == "timestamp": exprs.append(f"CAST(timestampadd(MICROSECOND, unix_micros(`{x}`), TIMESTAMP_NTZ'1970-01-01 00:00:00') AS STRING)")   # LTZ -> UTC wall clock, session-TZ free
            else: exprs.append(f"CAST(`{x}` AS STRING)")                                             # NTZ cast is tz-free
        tgt = [tuple(db_norm(v, ty) for v, ty in zip(r, dtypes)) for r in dbsql.sql_rows_json(f"SELECT {', '.join(exprs)} FROM {CAT}.{ts}.{o}")]
        cs, ct = collections.Counter(src), collections.Counter(tgt)
        only_s, only_t = list((cs - ct).elements()), list((ct - cs).elements())
        samples = []
        for r in only_s[:3]:
            m = next((t for t in only_t if t[0] == r[0]), None)
            samples.append({"source": dict(zip(cols, r)), "target_same_key": dict(zip(cols, m)) if m else None,
                            "diff_cols": [cols[i] for i in range(len(cols)) if m and r[i] != m[i]]})
        res = {"object": f"{s}.{o}", "target": f"{CAT}.{ts}.{o}", "kind": kind, "method": "exact", "source_rows": len(src), "target_rows": len(tgt),
               "matched_rows": sum((cs & ct).values()), "missing_in_target": len(only_s), "extra_in_target": len(only_t), "columns": len(cols), "samples": samples}
        res["status"] = "PASS" if len(src) == len(tgt) and not only_s and not only_t else "FAIL"
        return res
    except Exception as e:
        return {"object": f"{s}.{o}", "kind": kind, "status": "ERROR", "error": str(e)[:400]}
jobs = [j for j in objects() if not only or f"{j[0]}.{j[1]}" in only]
with cf.ThreadPoolExecutor(int(os.environ.get("THREADS", "8"))) as ex: results = list(ex.map(compare, jobs))
summ = collections.Counter(r["status"] for r in results)
json.dump({"summary": summ, "rows_source": sum(r.get("source_rows", 0) for r in results), "rows_matched": sum(r.get("matched_rows", 0) for r in results), "results": results}, open(OUT, "w"), indent=1, default=str)
print(f"[RECON exact] objects={len(results)} {dict(summ)} rows_source={sum(r.get('source_rows',0) for r in results):,} matched={sum(r.get('matched_rows',0) for r in results):,}")
for r in results:
    if r["status"] != "PASS": print(" ", r["status"], r["object"], r.get("error") or r.get("samples", [])[:1])
