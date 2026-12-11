"""Phase 4: UNLOAD every base table as Parquet, then make it readable by Databricks.
Small tables: PARALLEL OFF (one file). Tables over PARALLEL_ROWS (default 5,000,000): parallel UNLOAD, MAXFILESIZE 256 MB.
If UNLOAD_EXTERNAL=1 the bucket is a UC external location and phase 5 reads s3:// directly (no relay: use for large estates).
Otherwise files are relayed S3 -> lakebox -> UC volume (fine up to a few tens of GB)."""
import os, sys, json, manifest, rs, glob, subprocess, concurrent.futures as cf, dbsql, requests
B, ROLE, CAT = os.environ["BUCKET"], os.environ["IAM_ROLE"], os.environ["CATALOG"]
PFX = os.environ.get("UNLOAD_PREFIX", "unload").strip("/")   # multi-cluster: unload/<cluster> in one shared bucket
man = manifest.load()
only = sys.argv[1:]  # optional schema.table filter
jobs = [(A["schema"], m["table"], m.get("rows") or 0) for A in man["apps"].values() for m in A["tables"] if not only or f"{A['schema']}.{m['table']}" in only]
def unload(j):
    s, t, n = j; c = rs.connect(); k = c.cursor()
    par = "PARALLEL ON MAXFILESIZE 256 MB" if n > int(os.environ.get("PARALLEL_ROWS", "5000000")) else "PARALLEL OFF"
    k.execute(f"""UNLOAD ('SELECT * FROM "{s}"."{t}"') TO 's3://{B}/{PFX}/{s}.{t}/part_' IAM_ROLE '{ROLE}' FORMAT PARQUET {par} ALLOWOVERWRITE""")
    c.close(); return j
if os.environ.get("UPLOAD_ONLY") != "1":
    with cf.ThreadPoolExecutor(int(os.environ.get("THREADS", "16"))) as ex: done = list(ex.map(unload, jobs))
    print("unloaded", len(done), flush=True)
    if os.environ.get("UNLOAD_EXTERNAL") == "1": print(f"[PHASE 4] tables={len(jobs)} unloaded to s3://{B}/{PFX}/ (external location)"); sys.exit(0)
    os.makedirs("unload", exist_ok=True)
    subprocess.run(["aws", "s3", "sync", f"s3://{B}/{PFX}/", "unload/", "--quiet", "--delete"] , check=True)
H = {"Authorization": f"Bearer {os.environ['DATABRICKS_TOKEN']}", "X-Databricks-Org-Id": os.environ["DATABRICKS_WORKSPACE_ID"]}
host = os.environ["DATABRICKS_HOST"].rstrip("/")
def upload(j):
    s, t, _ = j; n = 0
    for f in sorted(glob.glob(f"unload/{s}.{t}/*")):
        for attempt in range(8):                      # Files API rate-limits (429): exponential backoff
            with open(f, "rb") as fh:
                r = requests.put(f"{host}/api/2.0/fs/files/Volumes/{os.environ.get('STAGE_CATALOG', CAT)}/{os.environ['UTIL_SCHEMA']}/staging/{s}.{t}/{os.path.basename(f)}.parquet?overwrite=true", headers=H, data=fh, timeout=300)
            if r.status_code in (429, 500, 502, 503): import time; time.sleep(min(60, 2 ** attempt)); continue
            r.raise_for_status(); n += 1; break
        else: raise RuntimeError(f"upload failed after retries: {f}")
    return n
with cf.ThreadPoolExecutor(8) as ex: nf = sum(ex.map(upload, jobs))
print(f"[PHASE 4] tables={len(jobs)} files_uploaded={nf}", flush=True)
