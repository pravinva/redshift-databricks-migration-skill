"""In-database hash reconciliation, Redshift vs Databricks. Only hashes and counts leave each engine.

Each engine computes the same canonical text for every column (NULL marked, decimals at fixed scale, timestamps in
UTC to the microsecond, booleans as true/false, strings untouched), hashes each row with MD5 or SHA-256 (--algo; both engines compute it themselves), and returns:
  1. table fingerprint   COUNT(*) and two 60-bit sums of the row hashes (order-independent)
  2. bucket fingerprints  the same per key-hash bucket (256), only if the table fingerprints differ
  3. row hashes           (key hash, row hash) for mismatched buckets only -> missing, extra, changed rows
  4. column hashes        per-column hashes for up to MAX_KEYS changed rows -> which columns differ
  5. explanation          the differing columns re-hashed under relaxed rules, one at a time, to name the cause:
                          trailing_blanks, empty_vs_null, letter_case, float_precision, timestamp_precision.
                          A difference no rule explains is a real data difference.
Results go to <out.json> and, with --write-table, to <CATALOG>.<RECON_SCHEMA>.hash_recon_results (Delta).

usage: reconcile_hash.py <out.json> [--pair rs_schema.obj=catalog.schema.table[@key,...] ...] [--objects s.o,...] [--key col,...]
       [--write-table] [--label text]
Without --pair, the objects come from the manifest and map to <CATALOG>.<TGT_PREFIX><schema>.<object>.
Run per server (run_cluster.sh <server> -- python reconcile_hash.py ...)."""
import argparse, collections, concurrent.futures as cf, datetime as dt, json, os, re, time
import rs, dbsql

ap = argparse.ArgumentParser()
ap.add_argument("out"); ap.add_argument("--pair", action="append", default=[]); ap.add_argument("--objects")
ap.add_argument("--key"); ap.add_argument("--write-table", action="store_true"); ap.add_argument("--label", default="")
ap.add_argument("--threads", type=int, default=int(os.environ.get("THREADS", "6")))
ap.add_argument("--algo", choices=["md5", "sha256"], default=os.environ.get("HASH_ALGO", "md5"),
                help="row hash: md5 (default, earlier runs) or sha256 (Redshift SHA2(x, 256) / Databricks sha2(x, 256))")
a = ap.parse_args()
CAT = os.environ.get("CATALOG", ""); TP = os.environ.get("TGT_PREFIX", ""); NB = 256
MAX_KEYS = int(os.environ.get("HASH_MAX_KEYS", "25")); MAX_BUCKETS = int(os.environ.get("HASH_MAX_BUCKETS", "64"))
SEP_RS, SEP_DB, NUL = "CHR(31)", "char(31)", "'~NULL~'"

# ---------------------------------------------------------------- canonical text per engine
def family(rs_type):
    t = rs_type.lower()
    if t in ("smallint", "integer", "bigint"): return "int"
    if t.startswith("numeric") or t.startswith("decimal"): return "dec"
    if t == "real": return "real"
    if t.startswith("double"): return "float"
    if t == "boolean": return "bool"
    if t == "date": return "date"
    if t.startswith("timestamp with time zone"): return "tstz"
    if t.startswith("timestamp"): return "ts"
    if t.startswith("time"): return "time"
    return "str"


def canon_rs(c, fam, relax=None):
    q = f'"{c}"'
    if fam == "int": return f"CAST({q} AS VARCHAR)"
    if fam == "dec": return f"CAST(CAST({q} AS DECIMAL(38,10)) AS VARCHAR)"
    if fam in ("float", "real"):
        sc = (6 if fam == "float" else 3) if relax == "float_precision" else (12 if fam == "float" else 6)
        return f"CAST(CAST(ROUND(CAST({q} AS DOUBLE PRECISION), {sc}) AS DECIMAL(38,{sc})) AS VARCHAR)"
    if fam == "bool": return f"CASE WHEN {q} THEN 'true' WHEN NOT {q} THEN 'false' END"
    if fam == "date": return f"TO_CHAR({q}, 'YYYY-MM-DD')"
    if fam in ("ts", "tstz"):
        return f"TO_CHAR({q}, 'YYYY-MM-DD HH24:MI:SS.MS')" if relax == "timestamp_precision" else f"TO_CHAR({q}, 'YYYY-MM-DD HH24:MI:SS.US')"
    if fam == "time": return f"CAST({q} AS VARCHAR)"
    x = f"CAST({q} AS VARCHAR(65535))"
    if relax == "trailing_blanks": return f"RTRIM({x})"
    if relax == "empty_vs_null": return f"NULLIF(RTRIM({x}), '')"
    if relax == "letter_case": return f"UPPER(RTRIM({x}))"
    return x


def plain_dec(x, sc):
    """DECIMAL(38,sc) as plain text, identical to Redshift's CAST(... AS VARCHAR): '0.0000000000', '-0.5000000000'."""
    t = f"trim(to_char({x}, 'S{'9' * (37 - sc)}0.{'0' * sc}'))"
    return f"regexp_replace(regexp_replace({t}, '^[+]', ''), '^(-?)[.]', '$10.')"


def canon_db(c, fam, dbtype, relax=None):
    b = f"`{c}`"
    if fam == "int": return f"CAST({b} AS STRING)"
    # CAST(decimal AS STRING) is scientific for zero / tiny values on Databricks ('0E-10'): use plain_dec()
    if fam == "dec": return plain_dec(f"CAST({b} AS DECIMAL(38,10))", 10)
    if fam in ("float", "real"):
        sc = (6 if fam == "float" else 3) if relax == "float_precision" else (12 if fam == "float" else 6)
        return plain_dec(f"CAST(ROUND(CAST({b} AS DOUBLE), {sc}) AS DECIMAL(38,{sc}))", sc)
    if fam == "bool": return f"CASE WHEN {b} THEN 'true' WHEN NOT {b} THEN 'false' END"
    if fam == "date": return f"CAST({b} AS STRING)"
    if fam in ("ts", "tstz"):
        # Never date_format(): it routes TIMESTAMP_NTZ through the session time zone and shifts DST-gap wall times by an hour.
        # TIMESTAMP (LTZ) -> UTC wall clock as NTZ; then CAST to STRING (time-zone free) and pad the fraction to 6 digits.
        v = f"timestampadd(MICROSECOND, unix_micros({b}), TIMESTAMP_NTZ'1970-01-01 00:00:00')" if dbtype == "timestamp" else b
        t = f"CAST({v} AS STRING)"; full = f"CASE WHEN instr({t}, '.') = 0 THEN {t} || '.000000' ELSE rpad({t}, 26, '0') END"
        return f"substr({full}, 1, 23)" if relax == "timestamp_precision" else full
    if fam == "time": return f"CAST({b} AS STRING)"
    x = f"CAST({b} AS STRING)"
    if relax == "trailing_blanks": return f"rtrim({x})"
    if relax == "empty_vs_null": return f"nullif(rtrim({x}), '')"
    if relax == "letter_case": return f"upper(rtrim({x}))"
    return x


RELAX_FOR = {"str": ["trailing_blanks", "empty_vs_null", "letter_case"], "float": ["float_precision"], "real": ["float_precision"],
             "ts": ["timestamp_precision"], "tstz": ["timestamp_precision"]}
EXPLAIN = {"trailing_blanks": "Trailing blanks differ (CHAR padding / RTRIM). Representational: accept by decision (D-07) or RTRIM in the model.",
           "empty_vs_null": "Empty string on one side, NULL on the other. Usually a load or COALESCE difference; decide which is correct.",
           "letter_case": "Letter case differs. Check UPPER/LOWER or collation in the converted SQL.",
           "float_precision": "Floating-point digits differ beyond 6 decimal places. Representational for FLOAT/REAL columns.",
           "timestamp_precision": "Sub-millisecond digits differ. Check timestamp precision in the load or the model."}


# Hash functions: both lower-cased hex so the two engines' text is comparable. SHA-256 = 64 hex chars, MD5 = 32.
def H_RS(x): return f"LOWER(SHA2({x}, 256))" if a.algo == "sha256" else f"MD5({x})"
def H_DB(x): return f"lower(sha2({x}, 256))" if a.algo == "sha256" else f"md5({x})"
CHUNKS = [1, 16, 31, 46] if a.algo == "sha256" else [1, 16]      # 60-bit slices summed for the order-free table fingerprint
def rowhash_rs(cols): return H_RS(f" || {SEP_RS} || ".join(f"NVL({canon_rs(c, f)}, {NUL})" for c, f, _ in cols))
def rowhash_db(cols): return H_DB(f" || {SEP_DB} || ".join(f"coalesce({canon_db(c, f, t)}, {NUL})" for c, f, t in cols))
def h60_rs(h, i): return f"CAST(STRTOL(SUBSTRING({h}, {i}, 15), 16) AS DECIMAL(38,0))"
def h60_db(h, i): return f"CAST(conv(substr({h}, {i}, 15), 16, 10) AS DECIMAL(38,0))"


def rs_q(sql):
    c = rs.connect(); k = c.cursor(); k.execute("SET timezone TO 'UTC'"); k.execute(sql); r = k.fetchall(); c.close(); return r


def db_q(sql): return dbsql.sql(sql)[1]


# ---------------------------------------------------------------- one object
def recon(pair):
    rs_obj, db_obj, keys = pair; t0 = time.time()
    s, o = rs_obj.split(".")
    res = {"object": rs_obj, "target": db_obj, "method": "hash", "algorithm": a.algo, "label": a.label}
    try:
        rcols = rs_q(f"SELECT column_name, data_type FROM svv_columns WHERE table_schema = '{s}' AND table_name = '{o}' ORDER BY ordinal_position")
        dcols = {r[0].lower(): r[1].lower() for r in db_q(f"DESCRIBE {db_obj}") if r[0] and not r[0].startswith("#")}
        cols = [(c, family(t), dcols[c.lower()]) for c, t in rcols if c.lower() in dcols]
        res["columns"] = len(cols); res["only_in_source"] = [c for c, _ in rcols if c.lower() not in dcols]
        res["only_in_target"] = sorted(set(dcols) - {c.lower() for c, _ in rcols})
        keys = [k for k in (keys or []) if k.lower() in {c.lower() for c, _, _ in cols}]
        res["key"] = keys or None
        kc = [x for x in cols if x[0] in keys] if keys else cols
        rh_rs, rh_db = rowhash_rs(cols), rowhash_db(cols)
        kh_rs, kh_db = rowhash_rs(kc), rowhash_db(kc)
        inner_rs = f'SELECT {kh_rs} AS kh, {rh_rs} AS rh FROM "{s}"."{o}"'
        inner_db = f"SELECT {kh_db} AS kh, {rh_db} AS rh FROM {db_obj}"
        agg_rs = "COUNT(*), " + ", ".join(f"SUM({h60_rs('rh', i)})" for i in CHUNKS)
        agg_db = "CAST(COUNT(*) AS STRING), " + ", ".join(f"CAST(SUM({h60_db('rh', i)}) AS STRING)" for i in CHUNKS)
        A = [str(x) if x is not None else None for x in rs_q(f"SELECT {agg_rs} FROM ({inner_rs}) z")[0]]
        B = list(db_q(f"SELECT {agg_db} FROM ({inner_db}) z")[0])
        res.update(source_rows=int(A[0]), target_rows=int(B[0]), fingerprint={"source": A, "target": B})
        if A == B:
            res.update(status="PASS", seconds=round(time.time() - t0, 1)); return res
        # 2. buckets by key hash
        bq_rs = f"SELECT STRTOL(SUBSTRING(kh, 1, 2), 16) AS b, {agg_rs} FROM ({inner_rs}) z GROUP BY 1"
        bq_db = f"SELECT CAST(conv(substr(kh, 1, 2), 16, 10) AS INT) AS b, {agg_db} FROM ({inner_db}) z GROUP BY 1"
        BA = {int(r[0]): [str(x) for x in r[1:]] for r in rs_q(bq_rs)}
        BB = {int(r[0]): [str(x) for x in r[1:]] for r in db_q(bq_db)}
        bad = sorted(b for b in set(BA) | set(BB) if BA.get(b) != BB.get(b))
        res["buckets"] = {"total": NB, "mismatched": len(bad)}
        sel = bad[:MAX_BUCKETS]; bl = ",".join(str(b) for b in sel)
        # 3. row hashes in mismatched buckets
        RA = rs_q(f"SELECT kh, rh FROM ({inner_rs}) z WHERE STRTOL(SUBSTRING(kh, 1, 2), 16) IN ({bl})")
        RB = db_q(f"SELECT kh, rh FROM ({inner_db}) z WHERE CAST(conv(substr(kh, 1, 2), 16, 10) AS INT) IN ({bl})")
        ca, cb = collections.Counter(map(tuple, RA)), collections.Counter(map(tuple, RB))
        only_a, only_b = ca - cb, cb - ca
        ka, kb = collections.Counter(k for k, _ in only_a.elements()), collections.Counter(k for k, _ in only_b.elements())
        changed = sorted(set(ka) & set(kb)) if keys else []
        missing = sum(v for k, v in ka.items() if k not in changed); extra = sum(v for k, v in kb.items() if k not in changed)
        dup_t = sum(1 for k in kb if k in ka and kb[k] > ka[k]) if keys else 0
        res["rows"] = {"missing_in_target": missing, "extra_in_target": extra, "changed": len(changed),
                       "checked_buckets": len(sel), "complete": len(sel) == len(bad)}
        # 4. column hashes for changed keys
        diff_keys = collections.defaultdict(list); key_samples = []
        if changed:
            ks = changed[:MAX_KEYS]; kl = ",".join(f"'{k}'" for k in ks)
            ca_ = rs_q(f'SELECT {kh_rs}, ' + ", ".join(H_RS(f"NVL({canon_rs(c, f)}, {NUL})") for c, f, _ in cols) + f' FROM "{s}"."{o}" WHERE {kh_rs} IN ({kl})')
            cb_ = db_q(f"SELECT {kh_db}, " + ", ".join(H_DB(f"coalesce({canon_db(c, f, t)}, {NUL})") for c, f, t in cols) + f" FROM {db_obj} WHERE {kh_db} IN ({kl})")
            ma, mb = {r[0]: r[1:] for r in ca_}, {r[0]: r[1:] for r in cb_}
            for k in ks:
                if k in ma and k in mb:
                    dc = [cols[i][0] for i in range(len(cols)) if ma[k][i] != mb[k][i]]
                    for c in dc: diff_keys[c].append(k)
                    key_samples.append({"key_hash": k[:12], "columns": dc})
        # 5. explain each differing (row, column) with relaxed rules, first rule that makes the hashes equal wins (still hashes only)
        expl = {}
        for c, fam, dbt in [x for x in cols if x[0] in diff_keys]:
            left = set(diff_keys[c]); causes = collections.Counter()
            for rule in RELAX_FOR.get(fam, []):
                if not left: break
                kl = ",".join(f"'{k}'" for k in sorted(left))
                xa = {r[0]: r[1] for r in rs_q(f'SELECT {kh_rs}, {H_RS(f"NVL({canon_rs(c, fam, rule)}, {NUL})")} FROM "{s}"."{o}" WHERE {kh_rs} IN ({kl})')}
                xb = {r[0]: r[1] for r in db_q(f"SELECT {kh_db}, {H_DB(f'coalesce({canon_db(c, fam, dbt, rule)}, {NUL})')} FROM {db_obj} WHERE {kh_db} IN ({kl})")}
                ok = {k for k in left if k in xa and xa[k] == xb.get(k)}
                if ok: causes[rule] += len(ok); left -= ok
            if left: causes["value_difference"] += len(left)
            expl[c] = {"rows": len(diff_keys[c]), "type": fam, "causes": dict(causes),
                       "cause": max(causes, key=causes.get), "notes": {r: EXPLAIN.get(r, "Values differ and no representational rule explains it: a real data difference to investigate.") for r in causes}}
        res["column_differences"] = expl; res["samples"] = key_samples[:5]
        real = missing or extra or any("value_difference" in v["causes"] for v in expl.values())
        res["status"] = "FAIL" if real else "EXPLAINED"
    except Exception as ex:
        res.update(status="ERROR", error=str(ex)[:500])
    res["seconds"] = round(time.time() - t0, 1)
    return res


# ---------------------------------------------------------------- objects
pairs = []
for p in a.pair:
    l, r = p.split("="); r, _, kk = r.partition("@")          # rs_schema.obj=catalog.schema.table[@key1,key2]
    pairs.append((l, r, kk.split(",") if kk else (a.key.split(",") if a.key else None)))
if not pairs:
    import manifest
    man = manifest.load(); want = set(a.objects.split(",")) if a.objects else None
    for s, o, kind, keys, drop, rows in manifest.reconcilable(man):
        if want and f"{s}.{o}" not in want: continue
        pairs.append((f"{s}.{o}", f"{CAT}.{TP}{s}.{o}", keys))
with cf.ThreadPoolExecutor(a.threads) as ex: results = list(ex.map(recon, pairs))
summ = collections.Counter(r["status"] for r in results)
causes = collections.Counter()
for r in results:
    for v in (r.get("column_differences") or {}).values(): causes.update(v["causes"])
out = {"generated": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "cluster": os.environ.get("CLUSTER"), "label": a.label, "algorithm": a.algo,
       "summary": dict(summ), "causes": dict(causes), "rows_source": sum(r.get("source_rows", 0) for r in results), "results": results}
json.dump(out, open(a.out, "w"), indent=1, default=str)
print(f"[RECON hash {a.algo}] objects={len(results)} {dict(summ)} causes={dict(causes)} rows_source={out['rows_source']:,}")
for r in results:
    if r["status"] != "PASS": print(" ", r["status"], r["object"], r.get("error") or r.get("rows"), r.get("column_differences") and {k: v["causes"] for k, v in r["column_differences"].items()})

if a.write_table and CAT:
    tbl = f"{CAT}.{os.environ.get('RECON_SCHEMA', 'recon')}.hash_recon_results"
    dbsql.sql(f"CREATE TABLE IF NOT EXISTS {tbl} (run_ts TIMESTAMP, label STRING, server STRING, source_object STRING, target_object STRING, "
              f"status STRING, source_rows BIGINT, target_rows BIGINT, missing_in_target BIGINT, extra_in_target BIGINT, changed_rows BIGINT, "
              f"column_differences STRING, seconds DOUBLE, hash_algorithm STRING) COMMENT 'Hash reconciliation results (reconcile_hash.py): only hashes and counts were compared'")
    if "hash_algorithm" not in {r[0] for r in dbsql.sql(f"DESCRIBE {tbl}")[1]}:
        dbsql.sql(f"ALTER TABLE {tbl} ADD COLUMNS (hash_algorithm STRING)")
    esc = lambda v: "NULL" if v is None else "'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'"
    rows = []
    for r in results:
        rw = r.get("rows") or {}
        rows.append("(current_timestamp(), " + ", ".join([esc(a.label), esc(os.environ.get("CLUSTER")), esc(r["object"]), esc(r["target"]), esc(r["status"]),
                    str(r.get("source_rows") or 0), str(r.get("target_rows") or 0), str(rw.get("missing_in_target", 0)), str(rw.get("extra_in_target", 0)),
                    str(rw.get("changed", 0)), esc(json.dumps(r.get("column_differences") or {})), str(r.get("seconds", 0)), esc(a.algo)]) + ")")
    cl = "(run_ts, label, server, source_object, target_object, status, source_rows, target_rows, missing_in_target, extra_in_target, changed_rows, column_differences, seconds, hash_algorithm)"
    for i in range(0, len(rows), 50): dbsql.sql(f"INSERT INTO {tbl} {cl} VALUES " + ", ".join(rows[i:i + 50]))
    print("wrote", len(rows), "rows to", tbl)
