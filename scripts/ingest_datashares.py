"""Add Redshift datashare dependencies (producer server -> consumer servers) to the merged manifest as cross-server edges.

usage: ingest_datashares.py [--datashares metadata/datashares.json] [--discovered]
Run from $MIG_DIR after merge_manifests.py (and before or after ingest_metadata.py: edges are appended, never replaced).
Input (simulate/gen_gate1.py shape, or hand-written for a live estate):
  datashares: [{share, producer, schemas: [...], consumers: [server, ...]}]
  feeds:      [{consumer_server, consumer_schema, consumer_table, producer_server, producer_schema, producer_table}]
--discovered  also read clusters/<c>/estate/discovery.json "datashares" (svv_datashares rows from discover.py) and record
              which declared shares were seen on the producer / consumer side.
Edges (A -> B means A depends on B): datashare (consumer table fed from a producer table). Each declared share also adds
cluster-level entries to manifest["datashares"] for the report. Writes estate/manifest.json and estate/datashares_summary.json."""
import os, json, argparse, collections
import multicluster as MC
ap = argparse.ArgumentParser(); ap.add_argument("--datashares", default="metadata/datashares.json"); ap.add_argument("--discovered", action="store_true")
a = ap.parse_args()
man = json.load(open("estate/manifest.json")); ds = MC.load_json(a.datashares) or {}
known = set()
for app, A in man["apps"].items():
    c, s = A["source_cluster"], A["schema"].lower()
    for t in A["tables"]: known.add(MC.db_id(c, s, t["table"]))
    for e in A["etl"]: known.add(MC.db_id(c, s, e["object"]))
edges = [e for e in man.get("edges", []) if e.get("type") != "datashare"]
added, missing = 0, []
for f in ds.get("feeds", []):
    src = MC.db_id(f["consumer_server"], f["consumer_schema"], f["consumer_table"]); dst = MC.db_id(f["producer_server"], f["producer_schema"], f["producer_table"])
    if src in known and dst in known: edges.append({"from": src, "to": dst, "type": "datashare"}); added += 1
    else: missing.append({"consumer": src, "producer": dst, "found": [x for x in (src, dst) if x in known]})
seen = collections.defaultdict(list)
if a.discovered:
    for c in MC.clusters():
        d = MC.load_json(f"clusters/{c}/estate/discovery.json") or {}
        for row in d.get("datashares", []): seen[c].append({"share": row[0], "type": row[1] if len(row) > 1 else None})
shares = []
for s in ds.get("datashares", []):
    shares.append(dict(s, feeds=sum(1 for f in ds.get("feeds", []) if f["producer_server"] == s["producer"] and f["producer_schema"] in s["schemas"]),
                       seen_on_producer=any(x["share"] == s["share"] for x in seen.get(s["producer"], [])) if a.discovered else None))
man["edges"] = edges; man["datashares"] = shares
json.dump(man, open("estate/manifest.json", "w"), indent=1)
pairs = collections.Counter((s["producer"], c) for s in shares for c in s["consumers"])
summ = {"shares": len(shares), "feeds": added, "unresolved_feeds": missing, "server_pairs": [{"producer": p, "consumer": c} for p, c in sorted(pairs)],
        "consumers_by_producer": {p: sorted({c for s in shares if s["producer"] == p for c in s["consumers"]}) for p in sorted({s["producer"] for s in shares})}}
json.dump(summ, open("estate/datashares_summary.json", "w"), indent=1)
print(f"[DATASHARES] shares={len(shares)} feed_edges={added} unresolved={len(missing)} server_pairs={len(pairs)}")
