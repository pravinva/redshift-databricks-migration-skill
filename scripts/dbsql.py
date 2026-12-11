"""Tiny DBSQL helper via Statement Execution REST API (sends X-Databricks-Org-Id when DATABRICKS_WORKSPACE_ID is set)."""
import os, sys, time, requests
H = os.environ["DATABRICKS_HOST"].rstrip("/")
S = requests.Session()
S.headers.update({"Authorization": f"Bearer {os.environ['DATABRICKS_TOKEN']}",
                  "X-Databricks-Org-Id": os.environ["DATABRICKS_WORKSPACE_ID"]})
WH = os.environ["WAREHOUSE_ID"]
def api(method, path, raw=False, **kw):
    for attempt in range(10):          # back off on rate limiting / transient 5xx
        try: r = S.request(method, H + path, timeout=120, **kw)
        except requests.exceptions.ConnectionError:            # dropped keep-alive / transient network: retry
            if attempt == 9: raise
            time.sleep(min(60, 2 ** attempt)); continue
        if r.status_code in (429, 502, 503, 504): time.sleep(min(60, 2 ** attempt)); continue
        if r.status_code >= 400: raise RuntimeError(f"{r.status_code} {r.text[:500]}")
        if raw: return r.content.decode("utf-8")
        if not r.content: return {}
        try: return r.json()
        except ValueError:                                      # truncated / non-JSON body from a proxy: retry
            if attempt == 9: raise
            time.sleep(min(60, 2 ** attempt))
    raise RuntimeError(f"{r.status_code} {r.text[:500]}")
def sql(stmt, timeout=3600):
    r = api("POST", "/api/2.0/sql/statements", json={"warehouse_id": WH, "statement": stmt, "wait_timeout": "50s", "on_wait_timeout": "CONTINUE"})
    t0 = time.time()
    while r["status"]["state"] in ("PENDING", "RUNNING"):
        if time.time() - t0 > timeout: raise TimeoutError(stmt[:200])
        time.sleep(3); r = api("GET", f"/api/2.0/sql/statements/{r['statement_id']}")
    if r["status"]["state"] != "SUCCEEDED":
        raise RuntimeError(f"{r['status']['state']}: {r['status'].get('error',{}).get('message','')}\n{stmt[:500]}")
    res = r.get("result") or {}
    rows = list(res.get("data_array") or [])
    nxt = res.get("next_chunk_index")
    while nxt is not None:
        c = api("GET", f"/api/2.0/sql/statements/{r['statement_id']}/result/chunks/{nxt}")
        rows += c.get("data_array") or []; nxt = c.get("next_chunk_index")
    cols = [c["name"] for c in (r.get("manifest", {}).get("schema", {}).get("columns") or [])]
    return cols, rows
if __name__ == "__main__":
    cols, rows = sql(sys.argv[1]); print(cols); [print(x) for x in rows[:50]]

def sql_rows_bulk(stmt, timeout=3600):
    """Large result fetch via EXTERNAL_LINKS + CSV; returns list of string rows."""
    import csv, io
    r = api("POST", "/api/2.0/sql/statements", json={"warehouse_id": WH, "statement": stmt, "wait_timeout": "50s",
            "on_wait_timeout": "CONTINUE", "disposition": "EXTERNAL_LINKS", "format": "CSV"})
    t0 = time.time()
    while r["status"]["state"] in ("PENDING", "RUNNING"):
        if time.time() - t0 > timeout: raise TimeoutError(stmt[:200])
        time.sleep(3); r = api("GET", f"/api/2.0/sql/statements/{r['statement_id']}")
    if r["status"]["state"] != "SUCCEEDED":
        raise RuntimeError(f"{r['status']['state']}: {r['status'].get('error',{}).get('message','')}")
    out, res, first = [], r.get("result") or {}, True
    total = r.get("manifest", {}).get("total_row_count")
    while True:
        nxt = None
        for link in res.get("external_links") or []:
            rows = list(csv.reader(io.StringIO(requests.get(link["external_link"], timeout=300).content.decode("utf-8"))))
            if not first and rows and out and rows[0] == out[0]: rows = rows[1:]   # header repeated per chunk
            out += rows; first = False
            nxt = link.get("next_chunk_index")
        if nxt is None: break
        res = api("GET", f"/api/2.0/sql/statements/{r['statement_id']}/result/chunks/{nxt}")
    if total is not None and len(out) - 1 != total:
        raise RuntimeError(f"bulk fetch incomplete: got {len(out)-1} of {total} rows")
    return out

def sql_rows_json(stmt, timeout=3600):
    """Bulk fetch via EXTERNAL_LINKS + JSON_ARRAY (keeps NULL distinct from ''); asserts completeness."""
    import json as _j
    r = api("POST", "/api/2.0/sql/statements", json={"warehouse_id": WH, "statement": stmt, "wait_timeout": "50s",
            "on_wait_timeout": "CONTINUE", "disposition": "EXTERNAL_LINKS", "format": "JSON_ARRAY"})
    t0 = time.time()
    while r["status"]["state"] in ("PENDING", "RUNNING"):
        if time.time() - t0 > timeout: raise TimeoutError(stmt[:200])
        time.sleep(2); r = api("GET", f"/api/2.0/sql/statements/{r['statement_id']}")
    if r["status"]["state"] != "SUCCEEDED": raise RuntimeError(r["status"].get("error", {}).get("message", "")[:500])
    total = r.get("manifest", {}).get("total_row_count") or 0
    out, res = [], r.get("result") or {}
    while True:
        nxt = None
        for link in res.get("external_links") or []:
            out += _j.loads(requests.get(link["external_link"], timeout=300).content.decode("utf-8"))
            nxt = link.get("next_chunk_index")
        if nxt is None: break
        res = api("GET", f"/api/2.0/sql/statements/{r['statement_id']}/result/chunks/{nxt}")
    assert len(out) == total, f"incomplete fetch {len(out)} != {total}"
    return out
