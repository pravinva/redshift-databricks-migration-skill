"""Column-level and row-level data diff between Redshift (source) and Databricks (target), native to the platform.

Phase A  per column, on both engines, one aggregate query per object per engine: row count, non-null count, distinct
         count, null count; numerics: SUM(CAST(c AS DECIMAL(38,6))), MIN, MAX, AVG; strings: MIN/MAX(LENGTH),
         COUNT(DISTINCT LENGTH); dates/timestamps: MIN, MAX (rendered in UTC with microseconds on both sides).
         PASS = every metric equal; WARN = only floating-point differences within 1e-6 (relative); FAIL = any other.
Phase B  FAIL objects only: keyed row diff (manifest key) -> MISSING_IN_SOURCE / MISSING_IN_TARGET / VALUE_MISMATCH with
         the differing columns; keyless objects -> multiset of row hashes. Values are normalised the same way on both
         sides before comparing or hashing (as reconcile_exact.py does): engine-side MD5(CONCAT_WS(...)) would differ on
         float / timestamp / boolean rendering alone. Objects over --large-rows rows: LARGE_TABLE_SKIPPED.
Phase C  recon_columns.json (+ recon_columns.html with --html, or via --merge).

usage (one server, from its directory; run_cluster.sh sets the environment):
  reconcile_columns.py [--output recon_columns.json] [--tables s.t,...] [--schema s] [--wave N] [--max-diffs 100] [--threads 6]
usage (multi-cluster, from $MIG_DIR): reconcile_columns.py --merge [--output recon_columns.json]   # also writes the HTML
"""
from __future__ import annotations
import argparse, collections, concurrent.futures as cf, datetime as dt, decimal, glob, hashlib, html, json, math, os, time
from typing import Any

UNSUPPORTED = {"super", "geometry", "geography", "hllsketch", "varbyte", "binary varying"}
NUM = {"smallint", "integer", "bigint", "real", "double precision", "numeric", "decimal"}
FLOATS = {"real", "double precision"}
STR = {"character varying", "character", "text", "varchar", "char", "bpchar"}
TS = {"timestamp without time zone", "timestamp with time zone"}
TOL = 1e-6

def classify(rs_type: str) -> str:
    t = rs_type.lower().split("(")[0].strip()
    if t in UNSUPPORTED: return "unsupported"
    if t in NUM: return "float" if t in FLOATS else "number"
    if t in STR: return "string"
    if t == "date": return "date"
    if t in TS: return "tstz" if "with time zone" in t else "ts"
    if t == "boolean": return "bool"
    return "other"

def metric_sql(col: str, cls: str, db_type: str = "") -> list[tuple[str, str, str]]:
    """[(metric, redshift_expr, databricks_expr)] for one column; every expression yields one scalar."""
    q, b = f'"{col}"', f"`{col}`"
    m = [("non_null", f"COUNT({q})", f"COUNT({b})"), ("nulls", f"SUM(CASE WHEN {q} IS NULL THEN 1 ELSE 0 END)", f"SUM(CASE WHEN {b} IS NULL THEN 1 ELSE 0 END)")]
    if cls in ("number", "float"):
        m += [("distinct", f"COUNT(DISTINCT {q})", f"COUNT(DISTINCT {b})"),
              # exact sums: decimals in their own type, integers as DECIMAL(38,0), floats as double (compared with tolerance);
              # a per-row CAST to DECIMAL(38,6) rounds differently on the two engines for higher-scale decimals
              (("sum", f"SUM(CAST({q} AS DOUBLE PRECISION))", f"SUM(CAST({b} AS DOUBLE))") if cls == "float" else
               ("sum", f"SUM({q})", f"SUM({b})") if db_type.startswith("decimal") else
               ("sum", f"SUM(CAST({q} AS DECIMAL(38,0)))", f"SUM(CAST({b} AS DECIMAL(38,0)))")),
              ("min", f"MIN({q})", f"MIN({b})"), ("max", f"MAX({q})", f"MAX({b})"),
              ("avg", f"AVG(CAST({q} AS DOUBLE PRECISION))", f"AVG(CAST({b} AS DOUBLE))")]
    elif cls == "string":
        m += [("distinct", f"COUNT(DISTINCT {q})", f"COUNT(DISTINCT {b})"),
              ("min_length", f"MIN(LENGTH({q}))", f"MIN(length({b}))"), ("max_length", f"MAX(LENGTH({q}))", f"MAX(length({b}))"),
              ("distinct_lengths", f"COUNT(DISTINCT LENGTH({q}))", f"COUNT(DISTINCT length({b}))")]
    elif cls in ("date", "ts", "tstz"):
        m += [("distinct", f"COUNT(DISTINCT {q})", f"COUNT(DISTINCT {b})"),
              ("min", rs_fmt(f"MIN({q})", cls), db_fmt(f"MIN({b})", cls, db_type)), ("max", rs_fmt(f"MAX({q})", cls), db_fmt(f"MAX({b})", cls, db_type))]
    elif cls == "bool":
        m += [("distinct", f"COUNT(DISTINCT {q})", f"COUNT(DISTINCT {b})"),
              ("true_count", f"SUM(CASE WHEN {q} THEN 1 ELSE 0 END)", f"SUM(CASE WHEN {b} THEN 1 ELSE 0 END)")]
    else:
        m += [("distinct", f"COUNT(DISTINCT {q})", f"COUNT(DISTINCT {b})")]
    return m

def rs_fmt(e: str, cls: str) -> str:
    """Redshift date/timestamp -> text, UTC, microseconds (session timezone is set to UTC)."""
    return f"TO_CHAR({e}, 'YYYY-MM-DD')" if cls == "date" else f"TO_CHAR({e}, 'YYYY-MM-DD HH24:MI:SS.US')"

def db_fmt(e: str, cls: str, db_type: str) -> str:
    """Databricks date/timestamp -> text without passing through the session timezone (date_format on TIMESTAMP_NTZ
    shifts DST-gap local times); TIMESTAMP (instant) is rendered in UTC via unix_micros."""
    if cls == "date": return f"CAST({e} AS STRING)"
    if db_type == "timestamp": return f"CAST(timestampadd(MICROSECOND, unix_micros({e}), TIMESTAMP_NTZ'1970-01-01 00:00:00') AS STRING)"
    return f"CAST({e} AS STRING)"

def norm_text(v: Any) -> Any:
    """Pad timestamp text to 6 fractional digits ('2024-01-01 10:00:00' / '...00.5' -> '...00.000000' / '...00.500000')."""
    if isinstance(v, str) and len(v) >= 19 and v[4] == "-" and v[10] in " T" and v[13] == ":":
        d, _, f = v.replace("T", " ", 1).partition("."); return f"{d}.{f.ljust(6, '0')}"
    return v

def _num(v: Any) -> decimal.Decimal | None:
    try: return decimal.Decimal(str(v))
    except Exception: return None

def compare_metric(metric: str, cls: str, s: Any, t: Any) -> str:
    """PASS (equal), WARN (float difference within relative 1e-6), FAIL."""
    if s is None or t is None: return "PASS" if s is None and t is None else "FAIL"
    a, b = _num(s), _num(t)
    if a is not None and b is not None:
        if a == b: return "PASS"
        floaty = metric == "avg" or (cls == "float" and metric in ("sum", "min", "max"))
        if floaty and f"{float(a):.15g}" == f"{float(b):.15g}": return "PASS"          # Redshift prints float8 with 15 significant digits
        if floaty and abs(float(a) - float(b)) <= TOL * max(1.0, abs(float(a)), abs(float(b))): return "WARN"
        return "FAIL"
    return "PASS" if norm_text(str(s)) == norm_text(str(t)) else "FAIL"

def worst(statuses) -> str:
    st = set(statuses)
    return "FAIL" if "FAIL" in st else "WARN" if "WARN" in st else "PASS"

def norm_rs(v: Any) -> Any:                      # same normalisation as reconcile_exact.py
    if v is None: return None
    if isinstance(v, bool): return "true" if v else "false"
    if isinstance(v, dt.datetime):
        if v.tzinfo: v = v.astimezone(dt.timezone.utc).replace(tzinfo=None)
        return v.strftime("%Y-%m-%d %H:%M:%S.%f")
    if isinstance(v, dt.date): return v.isoformat()
    if isinstance(v, float): return f"{v:.15g}"                 # Redshift exposes 15 significant digits for float8
    if isinstance(v, decimal.Decimal): return str(v.normalize()) if v == v.to_integral() else str(v)
    return norm_text(str(v))

def norm_db(v: Any, ty: str) -> Any:
    if v is None: return None
    if ty.startswith(("timestamp",)): return norm_text(str(v))
    if ty in ("double", "float"): return f"{float(v):.15g}"
    if ty.startswith("decimal"):
        x = decimal.Decimal(v); return str(x.normalize()) if x == x.to_integral() else str(x)
    if ty == "boolean": return "true" if str(v).lower() == "true" else "false"
    return norm_text(str(v))

def row_hash(vals) -> str:
    return hashlib.md5(json.dumps(vals, default=str).encode()).hexdigest()

def diff_rows(src: list[tuple], tgt: list[tuple], cols: list[str], key: list[str], max_diffs: int) -> list[dict]:
    """Keyed diff when key is given, else multiset diff of row hashes. Rows are already normalised tuples."""
    out: list[dict] = []
    if key:
        ki = [cols.index(k) for k in key]
        S = {tuple(r[i] for i in ki): r for r in src}; T = {tuple(r[i] for i in ki): r for r in tgt}
        for k in sorted(set(S) | set(T), key=str):
            if len(out) >= max_diffs: break
            kd = dict(zip(key, k))
            if k not in S: out.append({"key": kd, "type": "MISSING_IN_SOURCE", "row": dict(zip(cols, T[k]))})
            elif k not in T: out.append({"key": kd, "type": "MISSING_IN_TARGET", "row": dict(zip(cols, S[k]))})
            else:
                d = {c: {"source": a, "target": b} for c, a, b in zip(cols, S[k], T[k]) if a != b}
                if d: out.append({"key": kd, "type": "VALUE_MISMATCH", "columns": d})
        return out
    cs = collections.Counter(row_hash(r) for r in src); ct = collections.Counter(row_hash(r) for r in tgt)
    rows = {row_hash(r): r for r in src + tgt}
    for h in sorted(set(cs) | set(ct)):
        n = cs[h] - ct[h]
        if n and len(out) < max_diffs:
            out.append({"hash": h, "type": "MISSING_IN_TARGET" if n > 0 else "MISSING_IN_SOURCE", "count": abs(n), "row": dict(zip(cols, rows[h]))})
    return out

# ---------------------------------------------------------------- live run (needs rs / dbsql environment)
def run(args) -> dict:
    import rs, dbsql, manifest, convert_v5 as C
    CAT = os.environ["CATALOG"]; man = manifest.load()
    only = {x.strip() for x in (args.tables or "").split(",") if x.strip()}
    wave_objs = None
    if args.wave:
        import multicluster as MC
        plan = json.load(open(os.path.join(os.environ.get("MIG_DIR", "."), "wave_plan.json")))
        wave_objs = {k for k, v in plan["objects"].items() if v.get("wave") == int(args.wave)}
    excluded = set()
    wp = os.path.join(os.environ.get("MIG_DIR", "."), "wave_plan.json")
    if os.path.exists(wp):
        import multicluster as MC
        excluded = {x["id"] for x in json.load(open(wp)).get("deprecation_candidates", [])}
    jobs, skipped = [], []
    for s, o, kind, keys, drop, rows in manifest.reconcilable(man):
        if excluded and __import__("multicluster").db_id(os.environ.get("CLUSTER", ""), s, o) in excluded:
            skipped.append(f"{s}.{o}"); continue
        if only and f"{s}.{o}" not in only: continue
        if args.schema and s != args.schema: continue
        if wave_objs is not None:
            import multicluster as MC
            if MC.db_id(os.environ.get("CLUSTER", ""), s, o) not in wave_objs: continue
        jobs.append((s, o, kind, list(keys or []), set(drop or []), rows))

    def rs_query(sql: str, timeout_ms: int):
        for attempt, t in enumerate((timeout_ms, timeout_ms * 3)):
            for w in range(6):                                  # serverless workgroups can take a minute to accept connections
                try: c = rs.connect(); break
                except Exception as e:
                    if w == 5 or "timeout" not in str(e).lower(): raise
                    time.sleep(10 * (w + 1))
            k = c.cursor()
            try:
                k.execute("SET timezone TO 'UTC'"); k.execute("SET extra_float_digits TO 2"); k.execute(f"SET statement_timeout TO {t}")
                k.execute(sql); return k.fetchall(), [d[0] for d in k.description]
            except Exception as e:
                if attempt == 1 or "timeout" not in str(e).lower(): raise
            finally: c.close()

    def one(job) -> dict:
        s, o, kind, key, drop, rows = job; ts = C.tgt_schema(s); t0 = time.time()
        r: dict = {"table": f"{s}.{o}", "target": f"{CAT}.{ts}.{o}", "kind": kind, "excluded_columns": sorted(drop), "skipped_columns": [], "row_diffs": []}
        try:
            info, _ = rs_query(f"SELECT column_name, data_type FROM svv_columns WHERE table_schema = '{s}' AND table_name = '{o}' ORDER BY ordinal_position", args.timeout)
            dbt_ = {x[0]: x[1].lower() for x in dbsql.sql(f"DESCRIBE {CAT}.{ts}.{o}")[1] if x[0] and not x[0].startswith("#")}
            cols = []
            for cname, rtype in info:
                if cname in drop: continue
                cls = classify(rtype)
                if cls == "unsupported": r["skipped_columns"].append({"name": cname, "type": rtype, "reason": "unsupported type"}); continue
                cols.append((cname, rtype, cls, dbt_.get(cname, "")))
            plan = [("__rows__", "", "COUNT(*)", "COUNT(*)")] + [(c, m, rx, dx) for c, rt, cls, dty in cols for m, rx, dx in metric_sql(c, cls, dty)]
            rsv = [None if v is None else str(v) for v in rs_query(f'SELECT {", ".join(p[2] for p in plan)} FROM "{s}"."{o}"', args.timeout)[0][0]]
            dbv = [None if v is None else str(v) for v in dbsql.sql(f"SELECT {', '.join(f'CAST({p[3]} AS STRING)' for p in plan)} FROM {CAT}.{ts}.{o}")[1][0]]
            n_s, n_t = int(rsv[0]), int(dbv[0])
            r["row_count"] = {"source": n_s, "target": n_t, "match": n_s == n_t}
            bycol = collections.OrderedDict()
            for (c, m, _, _), a, b in zip(plan[1:], rsv[1:], dbv[1:]):
                cls = next(x[2] for x in cols if x[0] == c)
                st = compare_metric(m, cls, a, b)
                bycol.setdefault(c, {"name": c, "type": next(x[1] for x in cols if x[0] == c), "metrics": {}})["metrics"][m] = {"source": a, "target": b, "match": st == "PASS", "status": st}
            for v in bycol.values(): v["status"] = worst(x["status"] for x in v["metrics"].values())
            r["columns"] = list(bycol.values())
            r["status"] = worst([v["status"] for v in bycol.values()] + ["PASS" if r["row_count"]["match"] else "FAIL"])
            if r["status"] == "FAIL" or args.row_diff == "always":              # Phase B (always: also prove PASS objects row by row)
                if max(n_s, n_t) > args.large_rows: r["phase_b"] = "LARGE_TABLE_SKIPPED - use hash comparison"
                else:
                    names = [c for c, *_ in cols]
                    def sel(c, cls, dty):
                        q, b = f'"{c}"', f"`{c}`"
                        if cls in ("ts", "tstz", "date"): return rs_fmt(q, cls), db_fmt(b, cls, dty)
                        if cls == "bool": return f"CASE WHEN {q} THEN 'true' WHEN NOT {q} THEN 'false' END", f"CAST({b} AS STRING)"
                        return q, b
                    ex = [sel(c, cls, dty) for c, _, cls, dty in cols]
                    rsel = ", ".join(x[0] for x in ex); dsel = ", ".join(x[1] for x in ex)
                    srows = [tuple(norm_rs(v) for v in row) for row in rs_query(f'SELECT {rsel} FROM "{s}"."{o}"', args.timeout * 3)[0]]
                    tys = ["string" if x[2] in ("ts", "tstz", "date", "bool") else x[3] for x in cols]
                    trows = [tuple(norm_db(v, ty) for v, ty in zip(row, tys)) for row in dbsql.sql_rows_json(f"SELECT {dsel} FROM {CAT}.{ts}.{o}")]
                    usable_key = [k for k in key if k in names]
                    r["row_diffs"] = diff_rows(srows, trows, names, usable_key if len(usable_key) == len(key) and key else [], args.max_diffs)
                    r["phase_b"] = "keyed" if key and len(usable_key) == len(key) else "row hash"
                    if not r["row_diffs"] and r["row_count"]["match"]:
                        r["data_identical"] = True
                        failed = {m for c_ in r["columns"] for m, v in c_["metrics"].items() if v["status"] == "FAIL"}
                        r["note"] = ("every row identical; the failing aggregate differs by engine semantics" +
                                     ("; Redshift compares VARCHAR ignoring trailing blanks, so DISTINCT / GROUP BY / = on these columns "
                                      "can give different results on Databricks" if failed <= {"distinct", "distinct_lengths"} else ""))
        except Exception as e:
            r.update(status="ERROR", error=str(e)[:400])
        r["seconds"] = round(time.time() - t0, 1)
        return r

    with cf.ThreadPoolExecutor(args.threads) as ex:
        res = list(ex.map(one, jobs))
    d = pack(res, cluster=os.environ.get("CLUSTER")); d["excluded_not_migrated"] = sorted(skipped); return d

def pack(res: list[dict], cluster: str | None = None) -> dict:
    c = collections.Counter(r["status"] for r in res)
    return {"run_timestamp": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"), "cluster": cluster,
            "summary": {"total": len(res), "pass": c["PASS"], "warn": c["WARN"], "fail": c["FAIL"], "error": c["ERROR"], "accepted": c["ACCEPTED"],
                        "columns": sum(len(r.get("columns", [])) for r in res),
                        "metrics": sum(len(col["metrics"]) for r in res for col in r.get("columns", []))},
            "tables": res}

# ---------------------------------------------------------------- HTML report
def render_html(d: dict) -> str:
    """Branded, filterable report. Detail is embedded as compact JSON and rendered when a section is opened, so the page
    stays small (one value stored when both engines agree)."""
    E = lambda x: html.escape("" if x is None else str(x))
    s = d["summary"]; order = {"FAIL": 0, "ERROR": 0, "WARN": 1}
    rows, data = [], []
    for i, t in enumerate(sorted(d["tables"], key=lambda x: (order.get(x["status"], 2), x["table"]))):
        cols = [[c["name"], c["type"], c["status"][0], [[k, m["source"]] if m["status"] == "PASS" else [k, m["source"], m["target"], m["status"][0]] for k, m in c["metrics"].items()]]
                for c in t.get("columns", [])]
        data.append({"c": cols, "d": t.get("row_diffs", [])[:100], "b": t.get("phase_b"), "x": t.get("excluded_columns"), "k": t.get("skipped_columns"), "n": t.get("note"), "e": t.get("error")})
        rc = t.get("row_count", {})
        rows.append(f'<details class="t" data-s="{E(t["status"])}" data-i="{i}"><summary><span class="chip {t["status"].lower()}">{E(t["status"])}</span> <b>{E(t["table"])}</b> '
                    f'<span class="sub">{E(t.get("server") or "")} · {E(t.get("kind"))} · rows {E(rc.get("source"))} / {E(rc.get("target"))} · {len(t.get("columns", []))} columns'
                    f'{" · rows identical" if t.get("data_identical") else ""}</span></summary><div class="body"></div></details>')
    tiles = "".join(f'<div class="kpi {k}"><b>{v:,}</b><span>{E(lbl)}</span></div>' for k, v, lbl in
                    [("all", s["total"], "objects"), ("pass", s["pass"], "pass"), ("warn", s["warn"], "warn (float within 1e-6)"), ("fail", s["fail"] + s.get("error", 0), "fail / error"), ("accepted", s.get("accepted", 0), "accepted by decision"),
                     ("all", s["columns"], "columns"), ("all", s["metrics"], "metrics compared")])
    payload = json.dumps(data, separators=(",", ":"), default=str).replace("</", "<\\/")
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Column Reconciliation</title>
<link href="https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;700&family=DM+Mono&display=swap" rel="stylesheet">
<style>:root{{--bg:#F9F7F4;--card:#fff;--ink:#1B3139;--sub:#5F6B73;--line:#DCE0E2;--lava:#FF3621;--navy:#1B3139}}
@media (prefers-color-scheme: dark){{:root:not([data-theme="light"]){{--bg:#0B2026;--card:#11272F;--ink:#E8ECEE;--sub:#9AA6AD;--line:#2B3D45}}}}
:root[data-theme="dark"]{{--bg:#0B2026;--card:#11272F;--ink:#E8ECEE;--sub:#9AA6AD;--line:#2B3D45}}
*{{box-sizing:border-box}} body{{margin:0;background:var(--bg);color:var(--ink);font:14px/1.5 "DM Sans",system-ui,sans-serif}}
header{{background:var(--navy);color:#fff;padding:18px 16px}} header div{{max-width:1240px;margin:0 auto}} header h1{{margin:0;font-size:21px}} header p{{margin:2px 0 0;color:#C9D3D8}}
main{{max-width:1240px;margin:0 auto;padding:20px 16px 40px}} .kpis{{display:flex;flex-wrap:wrap;gap:10px;margin-bottom:16px}}
.kpi{{flex:1 1 140px;background:var(--card);border:2px solid var(--line);border-radius:10px;padding:10px 12px}} .kpi b{{display:block;font-size:22px}} .kpi span{{color:var(--sub);font-size:12px}}
.kpi.pass{{border-color:#00A972}} .kpi.warn{{border-color:#BD7E00}} .kpi.fail{{border-color:var(--lava)}}
.filters{{margin-bottom:12px;display:flex;gap:8px;flex-wrap:wrap;align-items:center}} select,input{{font:13px "DM Sans",sans-serif;padding:6px 8px;border:1px solid var(--line);border-radius:6px;background:var(--card);color:var(--ink)}}
details.t{{background:var(--card);border:2px solid var(--line);border-radius:10px;margin-bottom:8px;padding:8px 12px;overflow-x:auto}} details.t[data-s="FAIL"],details.t[data-s="ERROR"]{{border-color:var(--lava)}}
summary{{cursor:pointer}} table{{border-collapse:collapse;width:100%;margin-top:8px}} th{{text-align:left;font-size:12px;color:var(--sub);font-weight:500;border-bottom:2px solid var(--line);padding:5px 8px}}
td{{padding:5px 8px;border-bottom:1px solid var(--line);font-variant-numeric:tabular-nums;vertical-align:top}} tr.bad td{{background:#FF362118;color:#C4250F}} tr.warn td{{color:#8A5C00}} code{{font:12px "DM Mono",monospace}}
.chip{{display:inline-block;padding:1px 8px;border-radius:10px;font-size:12px;font-weight:500}} .chip.pass{{background:#00A97222;color:#00805A}} .chip.warn{{background:#BD7E0022;color:#8A5C00}}
.chip.fail,.chip.error{{background:#FF362122;color:#C4250F}} .chip.accepted{{background:#1B313922;color:var(--ink)}} .kpi.accepted{{border-color:var(--navy)}} .sub{{color:var(--sub);font-size:12.5px}} .note{{border:2px solid #BD7E00;border-radius:10px;padding:8px 12px;margin-top:8px}}</style></head><body>
<header><div><h1>Column-level reconciliation: Redshift vs Databricks</h1><p>{E(d.get("run_timestamp"))} · per-column aggregates on both engines; row-level diff for any object that fails</p></div></header>
<main><div class="kpis">{tiles}</div>
<div class="filters"><select id="f" aria-label="Status"><option value="">All statuses</option><option>PASS</option><option>WARN</option><option>FAIL</option><option>ACCEPTED</option><option>ERROR</option></select>
<input id="q" placeholder="Filter objects" aria-label="Filter objects"><span id="n" class="sub"></span></div>
{"".join(rows)}</main>
<script type="application/json" id="d">{payload}</script>
<script>const D=JSON.parse(document.getElementById('d').textContent),S={{P:'PASS',W:'WARN',F:'FAIL'}};
const esc=s=>String(s==null?'':s).replace(/[&<>"]/g,c=>({{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}}[c]));
function body(t){{let h='<table><thead><tr><th>Column</th><th>Type</th><th>Metric</th><th>Redshift</th><th>Databricks</th><th>Result</th></tr></thead><tbody>';
 t.c.forEach(c=>c[3].forEach(m=>{{const st=m.length>2?S[m[3]]:'PASS',tg=m.length>2?m[2]:m[1];h+='<tr class="'+(st==='FAIL'?'bad':st==='WARN'?'warn':'')+'"><td>'+esc(c[0])+'</td><td>'+esc(c[1])+'</td><td>'+esc(m[0])+'</td><td>'+esc(m[1])+'</td><td>'+esc(tg)+'</td><td><span class="chip '+st.toLowerCase()+'">'+st+'</span></td></tr>'}}));
 h+='</tbody></table>';if(t.n)h+='<div class="note">'+esc(t.n)+'</div>';if(t.e)h+='<div class="note">'+esc(t.e)+'</div>';
 if(t.b){{h+='<h4>Row-level diff ('+esc(t.b)+'): '+t.d.length+' differing rows</h4>';if(t.d.length)h+='<table><thead><tr><th>Type</th><th>Key</th><th>Values</th></tr></thead><tbody>'+t.d.map(x=>'<tr class="bad"><td>'+esc(x.type)+'</td><td><code>'+esc(JSON.stringify(x.key||x.hash))+'</code></td><td><code>'+esc(JSON.stringify(x.columns||x.row).slice(0,400))+'</code></td></tr>').join('')+'</tbody></table>'}}
 if(t.x&&t.x.length)h+='<p class="sub">Excluded (volatile): '+esc(t.x.join(', '))+'</p>';if(t.k&&t.k.length)h+='<p class="sub">Skipped: '+esc(t.k.map(x=>x.name+' ('+x.type+')').join(', '))+'</p>';return h}}
document.querySelectorAll('details.t').forEach(d=>d.addEventListener('toggle',()=>{{const b=d.querySelector('.body');if(d.open&&!b.innerHTML)b.innerHTML=body(D[+d.dataset.i])}}));
const f=document.getElementById('f'),q=document.getElementById('q'),n=document.getElementById('n');
function r(){{let k=0;document.querySelectorAll('details.t').forEach(d=>{{const ok=(!f.value||d.dataset.s===f.value)&&(!q.value||d.querySelector('summary').textContent.toLowerCase().includes(q.value.toLowerCase()));d.style.display=ok?'':'none';k+=ok}});n.textContent=k+' objects'}}
f.oninput=r;q.oninput=r;r();</script></body></html>"""

def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--output", default="recon_columns.json"); ap.add_argument("--tables"); ap.add_argument("--schema"); ap.add_argument("--wave")
    ap.add_argument("--max-diffs", type=int, default=100); ap.add_argument("--threads", type=int, default=6)
    ap.add_argument("--timeout", type=int, default=300000, help="Redshift statement timeout (ms); retried once at 3x")
    ap.add_argument("--large-rows", type=int, default=10_000_000); ap.add_argument("--merge", action="store_true"); ap.add_argument("--html")
    ap.add_argument("--decisions", default="recon_decisions.json", help="--merge: {object: decision} for differences a person accepted (FAIL with every row identical -> ACCEPTED)")
    ap.add_argument("--row-diff", choices=["fail", "always"], default="fail", help="run Phase B for FAIL objects only (default) or for every object")
    a = ap.parse_args()
    if a.merge:
        parts = [json.load(open(f)) for f in sorted(glob.glob("clusters/*/recon_columns.json"))]
        dec = json.load(open(a.decisions)) if os.path.exists(a.decisions) else {}   # {object: decision}: a person accepted the difference
        tabs = []
        for p_ in parts:
            for t in p_["tables"]:
                t = dict(t, server=p_.get("cluster"))
                if t["table"] in dec and t["status"] == "FAIL" and t.get("data_identical"):
                    t["status"], t["decision"] = "ACCEPTED", dec[t["table"]]; t["note"] = (t.get("note") or "") + ". Decision: " + dec[t["table"]]
                tabs.append(t)
        d = pack(tabs); d["servers"] = [p_.get("cluster") for p_ in parts]
    else:
        d = run(a)
    json.dump(d, open(a.output, "w"), indent=1, default=str)
    hp = a.html or (os.path.splitext(a.output)[0] + ".html" if a.merge else None)
    if hp: open(hp, "w").write(render_html(d))
    s = d["summary"]
    print(f"[COLUMN RECON] {d.get('cluster') or 'all'}: {s['total']} objects pass={s['pass']} warn={s['warn']} fail={s['fail']} accepted={s.get('accepted', 0)} error={s['error']} "
          f"columns={s['columns']:,} metrics={s['metrics']:,}" + (f" -> {hp}" if hp else ""))
    for t in [t for t in d["tables"] if t["status"] in ("FAIL", "ERROR")][:15]:
        print("   ", t["status"], t["table"], t.get("error", "") or [c["name"] for c in t.get("columns", []) if c["status"] == "FAIL"][:6])

if __name__ == "__main__":
    main()
