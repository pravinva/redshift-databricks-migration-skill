"""Build the estate dependency graph, find dependency clusters, score value levers and write the wave plan.

usage: build_dep_graph.py [--targets 58,30,12] [--regulated REGEX] [--keep-unused] [--out wave_plan.json]
Run from $MIG_DIR after merge_manifests.py and ingest_metadata.py.

Graph
  Nodes  every database object on every server (tables, views, MVs, CTAS outputs, procedures and their output tables,
         UDFs, scripts) plus Tableau workbooks/datasources, Control-M jobs and Cognos objects (from ingest_metadata.py).
  Edges  A -> B means A depends on B. Lineage parsed from each object's SQL (reads, and procedure writes), plus the
         ingested edges: report/datasource -> table, job -> table/procedure, Control-M flow order and cross-folder
         events, Cognos report -> package -> table, cube -> table/refresh job.
  Dependency clusters  strongly connected components (Tarjan): objects in a cycle (for example a procedure and the table
         it maintains) migrate together. Weakly connected components are reported as migration units.
Value levers, 1-5 per database object (mean = value score)
  run_cost        size x query frequency x schedule frequency (quintiles)
  risk_removal    1 + PL/pgSQL or complex SQL + feeds Cognos (manual platform) + consumed across servers + regulated domain
  change_effort   transitive downstream dependants (quintiles): migrate once, every consumer moves with it
  capability      1 + BI consumers + data-science/pricing domain + cross-server consumer + popular Tableau workbooks
Waves (targets are percentages of in-scope database objects)
  Wave 3  procedures (and their cycles), complex objects in regulated domains, Cognos items (manual), then the highest-risk
          objects until the wave-3 target is met.
  Wave 1  the simplest, highest-value objects, chosen so that the final share after dependency propagation is closest to
          the wave-1 target.  Wave 2  the rest.
  Dependencies are honoured by pushing consumers later (wave = max(own, dependencies)); a report or job moves in the
  wave in which its last table moves. Objects with usage UNOBSERVED_IN_WINDOW and no direct or indirect consumer are
  deprecation candidates and stay out of the waves until the user decides (--keep-unused puts them back).
Writes wave_plan.json, graph/dep_graph.json and graph/dep_graph.html."""
import os, re, sys, json, math, argparse, collections
import multicluster as MC
ap = argparse.ArgumentParser()
ap.add_argument("--targets", default="58,30,12"); ap.add_argument("--keep-unused", action="store_true"); ap.add_argument("--out", default="wave_plan.json")
ap.add_argument("--regulated", default=os.environ.get("REGULATED_REGEX", r"complain|reinsur|workerscomp|apra|regulat|siu|fraud|aml"))
ap.add_argument("--science", default=r"datascience|pricing|insight|recalibrat|analytic|ml|bot")
ap.add_argument("--domain-waves", help="domains.json (simulate/gen_gate1.py shape: apps.<schema>.wave/domain) -> domain-based waves; "
                "dependencies are not pushed later: a dependency in a later wave is reported as a bridge (interim feed)"); a = ap.parse_args()
T = [int(x) / 100 for x in a.targets.split(",")]
man = json.load(open("estate/manifest.json")); REG = re.compile(a.regulated, re.I); SCI = re.compile(a.science, re.I)

# ---------------- nodes ----------------
N = {}; known = collections.defaultdict(set)
for app, A in man["apps"].items():
    c, s = A["source_cluster"], A["schema"].lower()
    for t in A["tables"]:
        known[c].add((s, t["table"].lower()))
        tier, why = MC.complexity("TABLE", table=t)
        N[MC.db_id(c, s, t["table"])] = {"kind": "TABLE", "cluster": c, "app": app, "schema": s, "name": t["table"].lower(), "rows": t.get("rows") or 0,
                                         "size_mb": t.get("size_mb") or 0, "tier": tier, "why": why, "usage": t.get("usage")}
    for e in A["etl"]:
        f = f"{A['etl_dir']}/{e['file']}" if e.get("file") else None; txt = open(f).read() if f and os.path.exists(f) else ""
        tier, why = MC.complexity(e["kind"], txt); o = e["object"].lower()
        N[MC.db_id(c, s, o)] = {"kind": e["kind"], "cluster": c, "app": app, "schema": s, "name": o, "rows": e.get("rows") or 0, "size_mb": 0,
                                "tier": tier, "why": why, "usage": e.get("usage"), "text": txt, "output": (e.get("output") or "").lower() or None}
        if e.get("output") and e["output"].lower() != o:      # procedure output table: reconciled object maintained by the procedure
            known[c].add((s, e["output"].lower()))
            N.setdefault(MC.db_id(c, s, e["output"]), {"kind": "PROC_OUTPUT", "cluster": c, "app": app, "schema": s, "name": e["output"].lower(),
                                                        "rows": e.get("rows") or 0, "size_mb": 0, "tier": tier, "why": ["maintained by " + o], "usage": e.get("usage")})
        known[c].add((s, o))
for i, n in man.get("nodes", {}).items(): N[i] = dict(n, meta=True)
DB = {i for i, n in N.items() if not n.get("meta")}

# ---------------- edges ----------------
E = collections.defaultdict(set); ET = {}; SOFT = collections.defaultdict(set)
SOFT_TYPES = {"flow_order", "event_wait"}   # scheduler ordering: kept in the graph, not a wave constraint (Control-M can trigger Databricks jobs)
def add(f, t, ty):
    if f in N and t in N and f != t:
        (SOFT if ty in SOFT_TYPES else E)[f].add(t); ET.setdefault((f, t), ty)
for i in DB:
    n = N[i]
    if n["kind"] in ("TABLE", "PROC_OUTPUT") or not n.get("text"): continue
    r = MC.sql_refs(n["text"], n["schema"], known[n["cluster"]])
    for x in r["reads"]: add(i, MC.db_id(n["cluster"], *x), "lineage")
    if n["kind"] == "PROC":
        for x in r["writes"] | (r["creates"] & known[n["cluster"]]): add(i, MC.db_id(n["cluster"], *x), "proc_writes")
        if n.get("output"): add(MC.db_id(n["cluster"], n["schema"], n["output"]), i, "maintained_by")
for e in man.get("edges", []): add(e["from"], e["to"], e["type"])
R = collections.defaultdict(set)
for f, ts in E.items():
    for t in ts: R[t].add(f)

# ---------------- strongly connected components (iterative Tarjan) ----------------
idx, low, on, st, comp, k = {}, {}, set(), [], {}, 0; sccs = []
for root in sorted(N):
    if root in idx: continue
    work = [(root, iter(sorted(E[root])))]; idx[root] = low[root] = k; k += 1; st.append(root); on.add(root)
    while work:
        v, it = work[-1]; nxt = next(it, None)
        if nxt is not None:
            if nxt not in idx:
                idx[nxt] = low[nxt] = k; k += 1; st.append(nxt); on.add(nxt); work.append((nxt, iter(sorted(E[nxt]))))
            elif nxt in on: low[v] = min(low[v], idx[nxt])
            continue
        work.pop()
        if work: low[work[-1][0]] = min(low[work[-1][0]], low[v])
        if low[v] == idx[v]:
            cc = []
            while True:
                w = st.pop(); on.discard(w); comp[w] = len(sccs); cc.append(w)
                if w == v: break
            sccs.append(sorted(cc))
CE = collections.defaultdict(set)
for f, ts in E.items():
    for t in ts:
        if comp[f] != comp[t]: CE[comp[f]].add(comp[t])
# topological order of the condensation, dependencies first (Tarjan emits SCCs in reverse topological order of dependents)
topo = list(range(len(sccs)))
# weakly connected components (migration units)
parent = list(range(len(N))); ix = {n: j for j, n in enumerate(sorted(N))}
def find(x):
    while parent[x] != x: parent[x] = parent[parent[x]]; x = parent[x]
    return x
for f, ts in E.items():
    for t in ts: parent[find(ix[f])] = find(ix[t])
wcc = collections.Counter(find(ix[n]) for n in N)

# ---------------- usage status ----------------
collected = {c for c, v in man["clusters"].items() if v.get("usage_collected")}
used = set()
for i in DB:
    u = N[i].get("usage")
    if (u and u.get("queries", 0) > 0) or N[i]["cluster"] not in collected: used.add(i)
for i in N:
    if N[i].get("meta"):
        stale = N[i].get("view_count") == 0 or N[i].get("runs_90d") == 0
        if not stale: used.add(i)
stack = list(used)
while stack:                                    # anything a used object depends on is used (indirectly)
    v = stack.pop()
    for t in E[v]:
        if t not in used: used.add(t); stack.append(t)
for i in DB:
    u = N[i].get("usage"); c = N[i]["cluster"]
    N[i]["usage_status"] = ("UNKNOWN" if c not in collected else "OBSERVED" if u and u.get("queries", 0) > 0
                            else "INDIRECT" if i in used else "UNOBSERVED_IN_WINDOW")
# procedures and UDFs are never deprecation candidates on usage alone: query history records relations, not function calls
deprecate = sorted(i for i in DB if N[i]["usage_status"] == "UNOBSERVED_IN_WINDOW" and N[i]["kind"] not in ("PROC", "PROC_OUTPUT", "UDF"))
if a.keep_unused: deprecate_out = []
else: deprecate_out = deprecate
stale_reports = sorted(i for i in N if N[i].get("meta") and (N[i].get("view_count") == 0 or N[i].get("runs_90d") == 0))

# ---------------- value levers ----------------
def downstream(i):
    seen, st2 = set(), [i]
    while st2:
        v = st2.pop()
        for f in R[v]:
            if f not in seen: seen.add(f); st2.append(f)
    return seen
down = {i: downstream(i) for i in DB}
def quint(vals):
    xs = sorted(vals.values()); n = len(xs)
    def q(v):
        if n == 0 or xs[-1] == xs[0]: return 1
        r = sum(1 for x in xs if x < v) / n; return 1 + min(4, int(r * 5))
    return {k: q(v) for k, v in vals.items()}
daily = {t for f in E for t in E[f] if N[f].get("kind") == "CONTROLM_JOB" and "WeekDays" in json.dumps(N[f].get("when") or {})}
cost = quint({i: (N[i]["size_mb"] or N[i]["rows"] / 1000 or 1) * (1 + math.log1p((N[i].get("usage") or {}).get("queries", 0))) * (2 if i in daily else 1) for i in DB})
effort = quint({i: len(down[i]) for i in DB})
def consumers_meta(i, kinds): return [d for d in down[i] if N[d].get("meta") and N[d]["kind"].startswith(kinds)]
score = {}
for i in DB:
    n = N[i]; dm = [d for d in down[i] if d in DB or N[d].get("cluster")]
    xs = {N[d].get("cluster") for d in down[i] if N[d].get("cluster")} | {N[t]["cluster"] for d in down[i] if N[d].get("meta") for t in E[d] if t in DB}
    cross = len(xs - {None}) > 1
    cog = bool(consumers_meta(i, "COGNOS")); tab = consumers_meta(i, "TABLEAU")
    risk = 1 + (n["kind"] == "PROC" or n["tier"] == "complex") + cog + cross + bool(REG.search(n["app"]))
    cap = 1 + bool(tab or cog) + bool(SCI.search(n["app"])) + cross + any((N[w].get("view_count") or 0) > 1000 for w in tab)
    score[i] = {"run_cost": cost[i], "risk_removal": min(5, risk), "change_effort": effort[i], "capability": min(5, cap)}
    score[i]["value"] = round(sum(score[i].values()) / 4, 2)

# ---------------- waves ----------------
scope = [i for i in DB if i not in set(deprecate_out)]
TIER = {"simple": 0, "medium": 1, "complex": 2}
forced3 = {i for i in scope if N[i]["kind"] in ("PROC", "PROC_OUTPUT") or (REG.search(N[i]["app"]) and N[i]["tier"] != "simple")}
forced3 |= {j for i in list(forced3) for j in sccs[comp[i]] if j in DB}
def propagate(intr):
    w = {}
    for cidx in topo:                       # dependencies first
        dep = [w[j] for d in CE[cidx] for j in sccs[d] if j in w]
        own = max([intr.get(j, 1) for j in sccs[cidx]] + dep + [1])
        for j in sccs[cidx]: w[j] = own
    return w
for i in N:
    if N[i].get("kind", "").startswith("COGNOS"): forced3.add(i)
rank3 = sorted((i for i in scope if i not in forced3), key=lambda i: (-score[i]["risk_removal"], -TIER[N[i]["tier"]], i))
rank1 = sorted((i for i in scope if i not in forced3), key=lambda i: (TIER[N[i]["tier"]], -score[i]["value"], i))
def plan(n1, n3):
    three = forced3 | set(rank3[:n3]); one = [i for i in rank1 if i not in three][:n1]
    intr = {i: 2 for i in scope}; intr.update({i: 1 for i in one}); intr.update({i: 3 for i in three if i in N})
    for i in DB:
        if i not in scope: intr[i] = 1
    w = propagate(intr); cnt = collections.Counter(w[i] for i in scope)
    return w, [cnt[1] / len(scope), cnt[2] / len(scope), cnt[3] / len(scope)]
best = None
for n3 in range(0, len(rank3) + 1, max(1, len(rank3) // 200)):
    w, sh = plan(len(rank1), n3)
    if sh[2] >= T[2] - 0.005: break
for lo_n1 in [0]:
    lo, hi = 0, len(rank1)
    while lo < hi:                           # largest wave-1 seed whose final wave-1 share stays within target
        mid = (lo + hi + 1) // 2; _, sh = plan(mid, n3)
        if sh[0] <= T[0] + 0.005: lo = mid
        else: hi = mid - 1
    W, share = plan(lo, n3)
DOMW = json.load(open(a.domain_waves)) if a.domain_waves else None
if DOMW:                                    # domain-based: each object's wave comes from its app's domain
    APPW = {k.lower(): v for k, v in DOMW["apps"].items()}
    def app_wave(i): return (APPW.get(N[i]["app"].lower()) or APPW.get(N[i]["schema"]) or {}).get("wave", max(DOMW["domain_waves"].values()))
    W = {i: app_wave(i) for i in DB}
    for i in DB:
        N[i]["domain"] = (APPW.get(N[i]["app"].lower()) or APPW.get(N[i]["schema"]) or {}).get("domain")
    for cidx in topo:                       # reports / jobs: the wave in which their last database dependency moves
        for j in sccs[cidx]:
            if N[j].get("meta"):
                deps = [W[t] for t in E[j] if W.get(t) is not None]; W[j] = max(deps) if deps else None   # skip deps with no wave (e.g. unresolved)
    sc = collections.Counter(W[i] for i in scope); share = [sc[k] / len(scope) for k in sorted(sc)]
for i in N:
    if DOMW and N[i].get("meta"): N[i]["wave"] = W.get(i); continue
    if N[i].get("meta"):                    # reports/jobs move when their last dependency moves; Cognos is wave 3 (manual)
        N[i]["wave"] = 3 if N[i]["kind"].startswith("COGNOS") else W.get(i, 1)
for i in DB: N[i]["wave"] = W[i] if i in scope else None
cross_wave, cross_soft = collections.Counter(), collections.Counter()
for G, cnt in ((E, cross_wave), (SOFT, cross_soft)):
    for f, ts in G.items():
        for t in ts:
            wf, wt = N[f].get("wave"), N[t].get("wave")
            if wf is not None and wt is not None and wf != wt: cnt[f"{wt}->{wf}"] += 1
viol = [(f, t) for f, ts in E.items() for t in ts if N[f].get("wave") is not None and N[t].get("wave") is not None and N[t]["wave"] > N[f]["wave"]]
manual_kinds = lambda i: N[i]["kind"].startswith("COGNOS") or (N[i]["kind"] == "PROC" and N[i]["tier"] == "complex")
waves = {}
for wv in (sorted({N[i]["wave"] for i in N if N[i].get("wave") is not None}) if DOMW else (1, 2, 3)):
    ids = sorted(i for i in N if N[i].get("wave") == wv)
    dbi = [i for i in ids if i in DB]; meta = [i for i in ids if N[i].get("meta")]
    waves[wv] = {"db_objects": len(dbi), "share": round(len(dbi) / len(scope), 3),
                 "by_cluster": dict(collections.Counter(N[i]["cluster"] for i in dbi)), "by_kind": dict(collections.Counter(N[i]["kind"] for i in dbi)),
                 "by_tier": dict(collections.Counter(N[i]["tier"] for i in dbi)), "bi_and_jobs": dict(collections.Counter(N[i]["kind"] for i in meta)),
                 "manual": sum(1 for i in ids if manual_kinds(i)), "auto": sum(1 for i in ids if not manual_kinds(i)),
                 "tables": sorted(i for i in dbi if N[i]["kind"] == "TABLE"), "code": sorted(i for i in dbi if N[i]["kind"] != "TABLE"), "meta": meta}
big = [c for c in sccs if len(c) > 1]
out = {"targets": dict(zip(("wave1", "wave2", "wave3"), T)) if not DOMW else {"mode": "domain", "domain_waves": DOMW["domain_waves"]},
       "actual": dict(zip(("wave1", "wave2", "wave3"), [round(x, 3) for x in share])) if not DOMW else {f"wave{k}": w["share"] for k, w in waves.items()},
       "in_scope_db_objects": len(scope), "db_objects": len(DB), "nodes": len(N), "edges": sum(len(v) for v in E.values()) + sum(len(v) for v in SOFT.values()),
       "edge_types": dict(collections.Counter(ET.values())), "sccs_multi": [{"size": len(c), "members": c} for c in big],
       "migration_units": len(wcc), "largest_unit": max(wcc.values()) if wcc else 0,
       "cross_wave_edges": dict(cross_wave), "cross_wave_scheduler_edges": dict(cross_soft), "dependency_violations": len(viol),
       "waves": waves, "deprecation_candidates": [{"id": i, "kind": N[i]["kind"], "cluster": N[i]["cluster"], "rows": N[i]["rows"]} for i in deprecate],
       "deprecation_excluded": not a.keep_unused, "stale_reports": stale_reports, "regulated_regex": a.regulated,
       "auto_vs_manual": {"auto": sum(w["auto"] for w in waves.values()), "manual": sum(w["manual"] for w in waves.values())},
       "objects": {i: {"wave": N[i].get("wave"), "cluster": N[i].get("cluster"), "kind": N[i]["kind"], "tier": N[i].get("tier"), "usage": N[i].get("usage_status"),
                       "scc": comp[i] if len(sccs[comp[i]]) > 1 else None, **score.get(i, {})} for i in sorted(N)}}
if DOMW:
    for k, w in waves.items():
        w["domains"] = dict(collections.Counter(N[i].get("domain") for i in N if N[i].get("wave") == k and i in DB))
    out["bridges"] = [{"from": f, "to": t, "type": ET[(f, t)], "from_wave": N[f]["wave"], "to_wave": N[t]["wave"],
                       "from_cluster": N[f].get("cluster"), "to_cluster": N[t].get("cluster")} for f, t in sorted(viol)]
    out["cross_cluster_edges"] = sum(1 for f, ts in E.items() for t in ts if N[f].get("cluster") and N[t].get("cluster") and N[f]["cluster"] != N[t]["cluster"])
json.dump(out, open(a.out, "w"), indent=1)
os.makedirs("graph", exist_ok=True)
json.dump({"nodes": [{"id": i, **{k: v for k, v in N[i].items() if k not in ("text",)}} for i in sorted(N)],
           "edges": [{"from": f, "to": t, "type": ET[(f, t)]} for G in (E, SOFT) for f in sorted(G) for t in sorted(G[f])]}, open("graph/dep_graph.json", "w"), default=str)
if DOMW:
    import gate1_graph_html
    gate1_graph_html.render(out, N, E, SOFT, "graph/dep_graph.html", labels={k: v.get("label", k) for k, v in DOMW.get("servers", {}).items()}, roles={k: v.get("role", "domain") for k, v in DOMW.get("servers", {}).items()},
                            datashares=man.get("datashares"))
else:
    try:
        import dep_graph_html; dep_graph_html.render(out, N, E, SOFT, "graph/dep_graph.html")
    except ImportError: pass
print(f"[GRAPH] nodes={len(N)} edges={out['edges']} types={out['edge_types']}")
print(f"[GRAPH] sccs_multi={len(big)} (largest {max((len(c) for c in big), default=1)}) migration_units={len(wcc)} largest_unit={out['largest_unit']}")
print(f"[WAVES] in_scope={len(scope)} deprecation_candidates={len(deprecate)} stale_reports={len(stale_reports)} dependency_violations={len(viol)}")
for wv, w in waves.items(): print(f"[WAVES] wave {wv}: db_objects={w['db_objects']} ({w['share']:.0%}, target {T[wv - 1] if not DOMW else 0:.0%}) by_cluster={w['by_cluster']} tiers={w['by_tier']} bi_jobs={w['bi_and_jobs']} auto={w['auto']} manual={w['manual']}")
print(f"[WAVES] cross_wave_edges={dict(cross_wave)} scheduler_order_across_waves={dict(cross_soft)} -> {a.out}")
