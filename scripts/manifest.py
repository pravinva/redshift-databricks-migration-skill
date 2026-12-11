"""One manifest format for both source modes (live cluster via discover.py, simulated estate via gen_estate.py).

manifest = {"mode": "live"|"simulate", "apps": {app: {"schema", "tables": [...], "etl": [...]}}}
table: {"table", "rows", "cols", "pk", "key" (list|None), "key_range" ([min,max]|None), "size_mb"}
etl:   {"kind": VIEW|MV|CTAS|PROC|UDF|SCRIPT, "object", "output" (reconcilable object or None), "file",
        "level" (dependency order, 0 first), "keys" (list|None), "drop" (volatile columns)}
"""
import json, os

PATH = os.environ.get("MANIFEST", "estate/manifest.json")

def _legacy_keys(e):                       # simulated estate (gen_estate.py) templates
    if e["kind"] == "PROC": return ["category"]
    if e.get("template") == "agg": return ["category", "event_month"]
    return ["id"]

def load(path=PATH):
    man = json.load(open(path))
    man.setdefault("mode", "simulate")
    for A in man["apps"].values():
        for m in A["tables"]:
            m.setdefault("key", m.get("pk") or (["id"] if "id" in m.get("cols", []) else None))
        if A["etl"] and "file" not in A["etl"][0]:           # gen_estate manifest: attach files in execution order
            d = f"estate/etl/{A['schema']}"; files = sorted(os.listdir(d)) if os.path.isdir(d) else []
            for i, e in enumerate(A["etl"]):
                stem = e.get("object") or e.get("output")
                e["file"] = next((f for f in files if f.endswith(f"_{stem}.sql") or f"_{stem}" in f), None)
                e["level"] = i; e["keys"] = _legacy_keys(e)
                e["drop"] = ["refreshed_at"] if e.get("template") == "agg" else []
    return man

def schemas(man): return [A["schema"] for A in man["apps"].values()]

def reconcilable(man):
    """(schema, object, kind, keys, drop, rows) for every object whose data can be compared."""
    for A in man["apps"].values():
        for m in A["tables"]: yield A["schema"], m["table"], "table", m.get("key"), [], m.get("rows")
        for e in A["etl"]:
            if e.get("output"): yield A["schema"], e["output"], e["kind"].lower(), e.get("keys"), e.get("drop", []), e.get("rows")
