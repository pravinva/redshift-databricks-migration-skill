"""Prove a refit dbt project builds the same objects as the reconciled originals (Databricks to Databricks, read-only).

usage: refit_equivalence.py --map refit/name_map.json --prod-catalog C --staging-catalog S [--out refit/equivalence.json]

For every converted model: same column names in the same order, same types, and the row multisets are identical
(EXCEPT ALL in both directions; volatile columns from the manifest's `drop` lists excluded, as in the cross-check).
For every stage model: same columns and types as its source table and an identical row multiset.
This checks that the refit (re-layering, renaming, import CTEs, SQLFluff fixes) changed nothing; it is not a new
reconciliation against Redshift: the originals were already reconciled.
"""
import argparse, collections, concurrent.futures as cf, json, os, time
import dbsql, manifest

ap = argparse.ArgumentParser(); ap.add_argument("--map", required=True); ap.add_argument("--prod-catalog", required=True)
ap.add_argument("--staging-catalog", required=True); ap.add_argument("--out", default="refit/equivalence.json"); ap.add_argument("--threads", type=int, default=8)
a = ap.parse_args()
M = json.load(open(a.map))
DROP = {}
try:
    SRC, TGT = os.environ.get("SRC_PREFIX", "a_"), os.environ.get("TGT_PREFIX", "mig_")   # defaults
    for s, o, kind, keys, drop, rows in manifest.reconcilable(manifest.load()):
        DROP[(TGT + (s[len(SRC):] if SRC and s.startswith(SRC) else s), o)] = set(drop or [])
except Exception: pass

COLS = {}                                                   # (catalog, schema, table) -> [(column, type)], loaded once per catalog
def load_cols(cat, schemas):
    inl = ", ".join(f"'{x}'" for x in sorted(schemas))
    for s_, t_, c_, ty in dbsql.sql_rows_json(f"select table_schema, table_name, column_name, full_data_type from {cat}.information_schema.columns "
                                              f"where table_schema in ({inl}) order by table_schema, table_name, ordinal_position"):
        COLS.setdefault((cat, s_, t_), []).append((c_, ty))
def cols(cat, schema, table): return COLS.get((cat, schema, table), [])

def compare(kind, name, prod, stg, drop):
    t0 = time.time(); r = {"kind": kind, "model": name, "original": ".".join(prod), "refit": ".".join(stg)}
    try:
        pc, sc = cols(*prod), cols(*stg)
        r["columns_same"] = [c for c, _ in pc] == [c for c, _ in sc]; r["types_same"] = pc == sc
        keep = [c for c, _ in pc if c not in drop]; cl = ", ".join(f"`{c}`" for c in keep)
        P, S = f"{'.'.join(prod)}", f"{'.'.join(stg)}"
        _, x = dbsql.sql(f"select (select count(*) from {P}), (select count(*) from {S}), "
                         f"(select count(*) from (select {cl} from {P} except all select {cl} from {S})), "
                         f"(select count(*) from (select {cl} from {S} except all select {cl} from {P}))")
        r.update(rows_original=int(x[0][0]), rows_refit=int(x[0][1]), only_in_original=int(x[0][2]), only_in_refit=int(x[0][3]), excluded=sorted(drop))
        r["status"] = "PASS" if r["columns_same"] and r["types_same"] and r["only_in_original"] == 0 and r["only_in_refit"] == 0 and r["rows_original"] == r["rows_refit"] else "FAIL"
    except Exception as e:
        r.update(status="ERROR", error=str(e)[:300])
    r["seconds"] = round(time.time() - t0, 1); return r

jobs = []
for old, m in M["models"].items():
    d, entity = old.split("__", 1); prod = (a.prod_catalog, f"{os.environ.get('TGT_PREFIX', 'mig_')}{d}", entity)
    jobs.append(("model", m["model"], prod, (a.staging_catalog, m["schema"], m["alias"]), DROP.get((prod[1], entity), set())))
for rel, m in M["sources"].items():
    s, t = rel.split(".", 1)
    jobs.append(("stage", m["stage_model"], (a.prod_catalog, s, t), (a.staging_catalog, m["schema"], m["alias"]), set()))
for cat in {j[2][0] for j in jobs} | {j[3][0] for j in jobs}:
    load_cols(cat, {j[2][1] for j in jobs if j[2][0] == cat} | {j[3][1] for j in jobs if j[3][0] == cat})
print(f"[EQUIV] {len(jobs)} comparisons; column metadata for {len(COLS)} relations loaded", flush=True)
res, t0 = [], time.time()
with cf.ThreadPoolExecutor(a.threads) as ex:
    for i, r in enumerate(ex.map(lambda j: compare(*j), jobs), 1):
        res.append(r)
        if i % 100 == 0: print(f"  {i}/{len(jobs)} done, {sum(x['status'] != 'PASS' for x in res)} not PASS, {time.time() - t0:.0f}s", flush=True)
summ = collections.Counter((r["kind"], r["status"]) for r in res)
json.dump({"summary": {f"{k}_{s}": v for (k, s), v in summ.items()}, "rows_compared": sum(r.get("rows_original", 0) for r in res), "results": res},
          open(a.out, "w"), indent=1)
print(f"[EQUIV] " + " ".join(f"{k}:{s}={v}" for (k, s), v in sorted(summ.items())) + f" rows={sum(r.get('rows_original', 0) for r in res):,}")
for r in [r for r in res if r["status"] != "PASS"][:20]: print("   ", r["status"], r["model"], {k: r.get(k) for k in ("columns_same", "types_same", "only_in_original", "only_in_refit", "error")})
