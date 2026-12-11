"""Generate Lakebridge reconcile table configs (recon_config_redshift_<CONN_NAME>_<report>.json) per app and write
per-app install folders (CLI-generated reconcile.yml with the app's schemas). usage: lb_config.py [app ...]"""
import os, sys, json, copy, yaml, dbsql, manifest, convert_v5 as C, base64
CAT = os.environ["CATALOG"]; ME = os.environ["USER_HOME"]
man = manifest.load(); only = sys.argv[1:]
REPORT = os.environ.get("REPORT_TYPE", "data")
DONE = set(json.load(open(os.environ["DONE_FILE"]))["done"]) if os.environ.get("DONE_FILE") else set()   # schema check done by cross-check (Lakebridge flags NTZ via sqlglot round-trip)
NULL = "'_null_recon_'"
PAD = "CASE WHEN length({s}) = 19 THEN concat({s}, '.000000') ELSE rpad({s}, 26, '0') END"
def transform(col, ty):
    q = f'"{col}"'; b = f"`{col}`"
    if ty == "timestamp_ntz":
        return {"column_name": col, "source": f"COALESCE(TO_CHAR({q}, 'YYYY-MM-DD HH24:MI:SS.US'), {NULL})",
                "target": f"COALESCE({PAD.format(s=f'CAST({b} AS STRING)')}, {NULL})"}
    if ty == "timestamp":   # TIMESTAMPTZ: compare as UTC wall clock on both sides, session-TZ free
        utc = f"CAST(timestampadd(MICROSECOND, unix_micros({b}), TIMESTAMP_NTZ'1970-01-01 00:00:00') AS STRING)"
        return {"column_name": col, "source": f"COALESCE(TO_CHAR({q}, 'YYYY-MM-DD HH24:MI:SS.US'), {NULL})",   # session TZ is UTC; 2-arg CONVERT_TIMEZONE(timestamptz) does not exist
                "target": f"COALESCE({PAD.format(s=utc)}, {NULL})"}
    if ty in ("double", "float"):
        return {"column_name": col, "source": f"COALESCE(CAST(CAST({q} AS DECIMAL(38,8)) AS VARCHAR), {NULL})",
                "target": f"COALESCE(CAST(CAST({b} AS DECIMAL(38,8)) AS STRING), {NULL})"}
    if ty == "boolean":
        return {"column_name": col, "source": f"CASE WHEN {q} THEN 'true' WHEN NOT {q} THEN 'false' ELSE {NULL} END",
                "target": f"COALESCE(CAST({b} AS STRING), {NULL})"}
    return None
def jdbc_opts(rows, keys, rng):
    """Partition large source reads on a numeric key (remote_query options)."""
    if not rng or not keys or len(keys) != 1 or (rows or 0) < 5_000_000: return None
    return {"partition_column": keys[0], "num_partitions": min(64, max(4, rows // 2_000_000)),
            "lower_bound": rng[0], "upper_bound": rng[1]}
def table_conf(ts, obj, keys, drop, rows=None, rng=None):
    desc = [(r[0], r[1].lower()) for r in dbsql.sql(f"DESCRIBE {CAT}.{ts}.{obj}")[1] if r[0] and not r[0].startswith("#")]
    tr = [t for c, ty in desc if c not in drop for t in [transform(c, ty)] if t]
    d = {"source_name": obj, "target_name": obj}
    if keys: d["join_columns"] = keys
    jo = jdbc_opts(rows, keys, rng)
    if jo: d["jdbc_reader_options"] = jo
    if tr: d["transformations"] = tr
    if drop: d["drop_columns"] = drop
    return d
def put(path, content):
    dbsql.api("POST", "/api/2.0/workspace/import", json={"path": path, "format": "AUTO", "overwrite": True,
              "content": base64.b64encode(content.encode()).decode()})
base_yml = yaml.safe_load(dbsql.api("GET", "/api/2.0/workspace/export", params={"path": f"{ME}/.lakebridge/reconcile.yml", "direct_download": "true"}, raw=True))
def _swap():
    """Multi-cluster: reconcile.yml was configured once (lb_driver.py on one server). Point each folder at this folder's server
    by swapping the other servers' UC connection names and database names for this one's (LB_BASE_CONN / LB_BASE_DB override)."""
    m = {}
    if os.environ.get("CLUSTER"):
        import multicluster as MC
        for c in MC.clusters(os.environ.get("MIG_DIR", "..")):
            m[f"{os.environ.get('TGT_PREFIX', 'mig_')}redshift_{c}"] = os.environ["CONN_NAME"]
            db = MC.read_env(f"{os.environ['MIG_DIR']}/clusters/{c}/state.env").get("RS_DB")
            if db and os.environ.get("RS_DB"): m[db] = os.environ["RS_DB"]
    if os.environ.get("LB_BASE_CONN"): m[os.environ["LB_BASE_CONN"]] = os.environ["CONN_NAME"]
    if os.environ.get("LB_BASE_DB"): m[os.environ["LB_BASE_DB"]] = os.environ["RS_DB"]
    return m
SWAP = _swap()
def swap(x):
    if isinstance(x, dict): return {k: swap(v) for k, v in x.items()}
    if isinstance(x, list): return [swap(v) for v in x]
    return SWAP.get(x, x) if isinstance(x, str) else x
# one folder root per project: app names repeat across projects, and a shared folder mixes their recon_config files
APPS_DIR = os.environ.get("LB_APPS_DIR") or f"{ME}/.lakebridge/apps"
def write_folder(app, A, ts, tables, report):
    conf = {"version": 2, "tables": tables}
    yml = swap(copy.deepcopy(base_yml)); yml["source"]["schema"] = A["schema"]; yml["target"]["schema"] = ts
    yml["report_type"] = report; yml["target"]["catalog"] = CAT
    if os.environ.get("CLUSTER"):          # always this server's connection + database (the base yml may come from another project)
        yml["source"]["uc_connection_name"] = os.environ["CONN_NAME"]
        if os.environ.get("RS_DB"): yml["source"]["catalog"] = os.environ["RS_DB"]
    if os.environ.get("RECON_SCHEMA") and isinstance(yml.get("metadata_config"), dict):
        yml["metadata_config"]["catalog"] = CAT; yml["metadata_config"]["schema"] = os.environ["RECON_SCHEMA"]
    folder = f"{APPS_DIR}/{app}"
    dbsql.api("POST", "/api/2.0/workspace/mkdirs", json={"path": folder})
    for f in ("version.json", "state.json"):
        put(f"{folder}/{f}", dbsql.api("GET", "/api/2.0/workspace/export", params={"path": f"{ME}/.lakebridge/{f}", "direct_download": "true"}, raw=True))
    put(f"{folder}/reconcile.yml", yaml.safe_dump(yml, sort_keys=False))
    put(f"{folder}/recon_config_redshift_{os.environ['CONN_NAME']}_{report}.json", json.dumps(conf, indent=1))
    os.makedirs("lakebridge_configs", exist_ok=True); json.dump(conf, open(f"lakebridge_configs/{app}.json", "w"), indent=1)
    return folder
def build(item):
    """Keyed objects -> <app> folder (REPORT_TYPE, default data). Keyless objects -> <app>__row folder (report_type row:
    Lakebridge's data report needs join columns; row compares whole-row hashes)."""
    app, A = item
    ts = C.tgt_schema(A["schema"]); keyed, keyless = [], []
    objs = [(m["table"], m.get("key"), [], m.get("rows"), m.get("key_range")) for m in A["tables"]] + \
           [(e["output"], e.get("keys"), e.get("drop", []), e.get("rows"), None) for e in A["etl"] if e.get("output")]
    for obj, keys, drop, rows, rng in objs:
        if f"{A['schema']}.{obj}" in DONE: continue
        (keyed if keys else keyless).append(table_conf(ts, obj, keys, drop, rows, rng))
    folders = []
    if keyed: folders.append(write_folder(app, A, ts, keyed, REPORT))
    if keyless: folders.append(write_folder(app + "__row", A, ts, keyless, "row"))
    return app, len(keyed), len(keyless), folders
import concurrent.futures as cf
allf = []
with cf.ThreadPoolExecutor(8) as ex:
    for app, nk, nr, fs in ex.map(build, [(a, A) for a, A in man["apps"].items() if not only or a in only]):
        print(app, "keyed", nk, "keyless(row)", nr, flush=True); allf += fs
json.dump(allf, open("lakebridge_folders.json", "w"), indent=1)
print(f"[LB CONFIG] folders={len(allf)} -> lakebridge_folders.json")
