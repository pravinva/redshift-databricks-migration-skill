"""Upload a generated dbt docs site (dbt docs generate -> target/) to the Databricks workspace.

usage: python dbt_docs_upload.py <dbt project>/target <workspace folder, e.g. $USER_HOME/migration-docs/<project>>
Uploads index.html, manifest.json, catalog.json and run_results.json (those present) with the workspace import API, and
also writes index_static.html: index.html with manifest and catalog inlined, so it opens from the workspace without a web
server (the plain index.html fetches the JSON files next to it). Prints the workspace link.
"""
from __future__ import annotations
import base64, json, os, sys
import dbsql

def upload(local: str, remote: str) -> int:
    data = open(local, "rb").read()
    dbsql.api("POST", "/api/2.0/workspace/import", json={"path": remote, "format": "RAW", "overwrite": True, "content": base64.b64encode(data).decode()})
    return len(data)

def static_index(target: str) -> str | None:
    """dbt's own pattern for a single-file site: replace the manifest/catalog fetches with inlined JSON."""
    idx, man, cat = (os.path.join(target, f) for f in ("index.html", "manifest.json", "catalog.json"))
    if not all(os.path.exists(p) for p in (idx, man, cat)): return None
    html = open(idx).read()
    search = 'n=[o("manifest","manifest.json"+t),o("catalog","catalog.json"+t)]'
    if search not in html: return None
    inline = 'n=[{label: "manifest", data: ' + open(man).read() + '},{label: "catalog", data: ' + open(cat).read() + '}]'
    out = os.path.join(target, "index_static.html"); open(out, "w").write(html.replace(search, inline)); return out

def main() -> None:
    if len(sys.argv) != 3: sys.exit(__doc__)
    target, dest = sys.argv[1].rstrip("/"), sys.argv[2].rstrip("/")
    dbsql.api("POST", "/api/2.0/workspace/mkdirs", json={"path": dest})
    files = [f for f in ("index.html", "manifest.json", "catalog.json", "run_results.json") if os.path.exists(os.path.join(target, f))]
    st = static_index(target)
    if st: files.append("index_static.html")
    for f in files: print(f"  {f}: {upload(os.path.join(target, f), f'{dest}/{f}'):,} bytes")
    host = os.environ.get("DATABRICKS_HOST", "").rstrip("/"); org = os.environ.get("DATABRICKS_WORKSPACE_ID", "")
    page = "index_static.html" if st else "index.html"
    print(f"[DOCS] {len(files)} files -> {dest}\n       {host}/?o={org}#workspace{dest}/{page}")

if __name__ == "__main__":
    main()
