"""Shared helpers for the synthetic BI / scheduler metadata generators (simulate mode).

The generators read the merged manifest ($MIG_DIR/estate/manifest.json) so that every reference points at a real object
on the right server. A deterministic slice of 'dark' objects (DARK_PCT, default 12%) is never referenced by any
generator; together with run_workload.py this gives the wave planner real deprecation candidates."""
import os, sys, json, random, hashlib, collections
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import multicluster as MC

SEED = int(os.environ.get("META_SEED", "2026"))
DARK_PCT = int(os.environ.get("DARK_PCT", "12"))
def H(*a): return int(hashlib.md5("|".join(map(str, a)).encode()).hexdigest()[:8], 16)
def rng(tag): return random.Random(f"{SEED}:{tag}")

def estate(path="estate/manifest.json"):
    """Per cluster: objects with kind, app, lineage consumers, and the dark flag."""
    man = json.load(open(path)); objs = {}
    known = collections.defaultdict(set)
    for app, A in man["apps"].items():
        c = A["source_cluster"]; s = A["schema"].lower()
        for t in A["tables"]: known[c].add((s, t["table"].lower()))
        for e in A["etl"]: known[c] |= {(s, e["object"].lower())} | ({(s, e["output"].lower())} if e.get("output") else set())
    consumed = set()
    for app, A in man["apps"].items():
        c = A["source_cluster"]; s = A["schema"].lower()
        for t in A["tables"]:
            objs[(c, s, t["table"].lower())] = {"cluster": c, "app": app, "schema": s, "name": t["table"].lower(), "kind": "TABLE", "cols": t.get("cols", [])}
        for e in A["etl"]:
            o = (e["object"] if e["kind"] == "PROC" else (e.get("output") or e["object"])).lower(); f = f"{A['etl_dir']}/{e['file']}" if e.get("file") else None
            txt = open(f).read() if f and os.path.exists(f) else ""
            r = MC.sql_refs(txt, s, known[c]); consumed |= {(c,) + x for x in r["reads"] | r["writes"]}
            objs[(c, s, o)] = {"cluster": c, "app": app, "schema": s, "name": o, "kind": e["kind"], "file": f, "text": txt, "output": (e.get("output") or "").lower() or None,
                               "calls": [l.strip().rstrip(";") for l in txt.split("--@@") if l.strip().upper().startswith("CALL")]}
    for k, o in objs.items(): o["consumed"] = k in consumed
    leaves = [k for k, o in objs.items() if not o["consumed"] and o["kind"] != "PROC"]
    cut = 10000 * DARK_PCT * len(objs) // max(1, 100 * len(leaves))          # dark only among leaves, ~DARK_PCT of all objects
    for k, o in objs.items(): o["dark"] = k in set(leaves) and H("dark", *k) % 10000 < cut
    return man, objs

def by_cluster(objs, pred=lambda o: True):
    out = collections.defaultdict(list)
    for k in sorted(objs):
        o = objs[k]
        if not o["dark"] and pred(o): out[o["cluster"]].append(o)
    return out

TOPICS = ["Performance Dashboard", "Weekly Summary", "Lodgement Trends", "Portfolio View", "Exceptions Report", "Operational KPIs",
          "Monthly Pack", "Executive Overview", "Drilldown", "Reconciliation", "Pipeline Monitor", "Quality Scorecard"]
def title(app): return " ".join(w.capitalize() if len(w) > 3 else w.upper() for w in app.replace("-", " ").replace("_", " ").split())
