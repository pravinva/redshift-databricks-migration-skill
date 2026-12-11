"""Column-level dependency graph for a (multi-server) Redshift estate, from the SQL Redshift itself holds.

Inputs (all captured at discovery; no data is read):
  clusters/<server>/estate/manifest.json        table columns per schema
  clusters/<server>/estate/etl/<app>/*.sql      view definitions (pg_get_viewdef), CTAS, PL/pgSQL procedures, UDFs
  metadata/datashares.json                       datashares (producer schemas -> consumer servers) and table feeds
  metadata/tableau.json, metadata/cognos.json    BI consumers (table level, attached to the columns they can see)
  dbt/_refit/name_map.json (optional)            Redshift object -> dbt model, so lineage continues into dbt

Edge kinds:
  direct     target column is the source column (possibly renamed or cast)
  derived    target column is an expression over the source column(s)
  aggregate  target column aggregates the source column(s)
  filter     source column is used in WHERE / JOIN / GROUP BY of the target object (impact, not value)
  datashare  producer column exposed through a Redshift datashare and fed into the consumer server's table
  feed       table-to-table feed with no datashare between the two (same server or a copy job), columns matched by name
  dbt        Redshift column -> the same column of the dbt model that replaces the object

usage: column_lineage.py [--out lineage/column_lineage.json]
"""
import argparse, glob, json, os, re, collections, time
import sqlglot
from sqlglot import exp
from sqlglot.optimizer import qualify
from sqlglot.optimizer.scope import build_scope
from sqlglot.lineage import to_node

ap = argparse.ArgumentParser(); ap.add_argument("--out", default="lineage/column_lineage.json"); a = ap.parse_args()
MIG = os.environ.get("MIG_DIR", os.getcwd())
D = "redshift"
nodes, edges, objects, problems = {}, [], {}, []
_dsf = f"{MIG}/metadata/datashares.json"
_sh = json.load(open(_dsf)) if os.path.exists(_dsf) else {"datashares": []}
SHARE_DB = {(cons, f"{x['share']}_db"): (x["producer"], x["share"]) for x in _sh["datashares"] for cons in x["consumers"]}   # consumer database of a share
EKEYS = set()


def cid(srv, s, t, c): return f"{srv}:{s}.{t}.{c}".lower()
def oid(srv, s, t): return f"{srv}:{s}.{t}".lower()


def add_node(srv, s, t, c, kind="table"):
    k = cid(srv, s, t, c)
    if k not in nodes:
        nodes[k] = {"id": k, "server": srv, "schema": s.lower(), "object": t.lower(), "column": c.lower(), "kind": kind}
    return k


def add_edge(src, dst, kind, obj=None, expr=None, via=None):
    key = (src, dst, kind)
    if key in EKEYS or src == dst: return
    EKEYS.add(key); e = {"from": src, "to": dst, "kind": kind}
    if obj: e["object"] = obj
    if expr: e["expr"] = expr[:160]
    if via: e["via"] = via
    edges.append(e)


def classify(sel):
    e = sel.this if isinstance(sel, exp.Alias) else sel
    if e.find(exp.AggFunc): return "aggregate"
    while isinstance(e, (exp.Cast, exp.Paren, exp.TryCast)): e = e.this
    return "direct" if isinstance(e, exp.Column) else "derived"


def leaves(node):
    out = []
    for n in node.walk():
        if isinstance(n.source, exp.Table) and not n.downstream:
            t = n.source; col = n.name.split(".")[-1]
            out.append((t.catalog or "", t.db or "", t.name, col))
    return out


def lineage_select(srv, schema_map, tgt_s, tgt_t, select_sql, kind_obj, target_cols=None):
    """Column lineage for one SELECT that produces tgt_s.tgt_t. target_cols renames positionally (INSERT ... SELECT)."""
    q = sqlglot.parse_one(select_sql, read=D)
    xdb = any(t.catalog for t in q.find_all(exp.Table))      # cross-database (datashare) read: columns are alias-qualified, no local schema
    q = qualify.qualify(q, dialect=D, schema=None if xdb else schema_map, validate_qualify_columns=False, identify=False)
    scope = build_scope(q)
    sels = scope.expression.selects
    out_cols = []
    for i, sel in enumerate(sels):
        name = sel.alias_or_name
        tname = (target_cols[i] if target_cols and i < len(target_cols) else name)
        out_cols.append(tname)
        dst = add_node(srv, tgt_s, tgt_t, tname, kind_obj)
        try:
            n = to_node(name, scope, D)
        except Exception as ex:
            problems.append({"object": oid(srv, tgt_s, tgt_t), "column": tname, "error": str(ex)[:160]}); continue
        k = classify(sel)
        for (cat, s, t, c) in leaves(n):
            if cat and (srv, cat.lower()) in SHARE_DB:         # read through a datashare: the column lives on the producer
                prod, share = SHARE_DB[(srv, cat.lower())]
                add_edge(add_node(prod, s, t, c), dst, "datashare", obj=oid(srv, tgt_s, tgt_t),
                         expr=f"{k} via {share} ({cat}): {sel.sql(dialect=D)}", via=f"{share}: {prod} -> {srv} (consumer database {cat})")
            else:
                add_edge(add_node(srv, s or tgt_s, t, c), dst, k, obj=oid(srv, tgt_s, tgt_t), expr=sel.sql(dialect=D))
    # columns used to filter / join / group (influence the rows, not the value)
    used = set()
    for part in ("where", "group", "having"):
        x = scope.expression.args.get(part)
        if x: used |= {c for c in x.find_all(exp.Column)}
    for j in scope.expression.args.get("joins") or []:
        if j.args.get("on"): used |= set(j.args["on"].find_all(exp.Column))
    alias = {}
    for src_name, (node_, src) in scope.selected_sources.items():
        if isinstance(src, exp.Table):
            alias[src_name] = (SHARE_DB.get((srv, (src.catalog or "").lower()), (srv,))[0], src.db, src.name)
    for c in used:
        if c.table in alias:
            sv, s, t = alias[c.table]
            fk = add_node(sv, s or tgt_s, t, c.name)
            objects.setdefault(oid(srv, tgt_s, tgt_t), {}).setdefault("filters", set()).add(fk)
            for oc in out_cols[:1]:  # one representative edge per filter column keeps the graph readable
                add_edge(fk, cid(srv, tgt_s, tgt_t, oc), "filter", obj=oid(srv, tgt_s, tgt_t))
    return out_cols


BODY = re.compile(r"\$\$(.*)\$\$", re.S)
SEL_INTO = re.compile(r"SELECT\s+(.*?)\s+INTO\s+([\w\s,]+?)\s+FROM\s+(.*?);", re.S | re.I)
INS_VALS = re.compile(r"INSERT\s+INTO\s+([\w.]+)\s*(?:\(([^)]*)\))?\s*VALUES\s*\((.*?)\);", re.S | re.I)
INS_SEL = re.compile(r"INSERT\s+INTO\s+([\w.]+)\s*(?:\(([^)]*)\))?\s*(SELECT\s.*?);", re.S | re.I)
PARAMS = re.compile(r"PROCEDURE\s+[\w.]+\((.*?)\)\s*\n", re.S | re.I)


def proc_lineage(srv, schema_map, sql, path):
    body = (BODY.search(sql) or [None, ""])[1]
    params = [p.strip().split()[0].lower() for p in ((PARAMS.search(sql) or [None, ""])[1]).split(",") if p.strip()]
    var_src = {}        # variable -> (select expression, FROM clause)
    for m in SEL_INTO.finditer(body):
        exprs = list(sqlglot.parse_one(f"SELECT {m.group(1)}", read=D).expressions)
        for v, ex in zip([x.strip().lower() for x in m.group(2).split(",")], exprs):
            var_src[v] = (ex, m.group(3))
    outs = []
    for m in INS_SEL.finditer(body):
        tgt = m.group(1).split("."); s, t = (tgt if len(tgt) == 2 else ["", tgt[0]])
        cols = [c.strip() for c in m.group(2).split(",")] if m.group(2) else schema_map.get(s, {}).get(t, {}).keys()
        lineage_select(srv, schema_map, s, t, m.group(3), "proc_output", list(cols)); outs.append((s, t))
    for m in INS_VALS.finditer(body):
        tgt = m.group(1).split("."); s, t = (tgt if len(tgt) == 2 else ["", tgt[0]])
        cols = [c.strip() for c in m.group(2).split(",")] if m.group(2) else list(schema_map.get(s, {}).get(t, {}).keys())
        vals = [v.strip().lower() for v in m.group(3).split(",")]
        for col, v in zip(cols, vals):
            dst = add_node(srv, s, t, col, "proc_output")
            if v in var_src:
                ex, frm = var_src[v]
                lineage_select(srv, schema_map, s, t, f"SELECT {ex.sql(dialect=D)} AS {col} FROM {frm}", "proc_output")
            elif v in params:
                # parameter value written to the column; it equals the source column it filters on (WHERE col = p_x)
                fm = re.search(rf"FROM\s+([\w.]+).*?WHERE\s+(\w+)\s*=\s*{re.escape(v)}", body, re.S | re.I)
                if fm:
                    ss, tt = fm.group(1).split(".")
                    add_edge(add_node(srv, ss, tt, fm.group(2)), dst, "direct", obj=oid(srv, s, t), expr=f"{v} (procedure parameter; WHERE {fm.group(2)} = {v})")
        outs.append((s, t))
    return outs


def sniff_kind(sql):
    head = re.sub(r"--[^\n]*", "", sql).strip()[:4000].upper()
    if re.search(r"CREATE\s+(OR\s+REPLACE\s+)?PROCEDURE", head): return "PROC"
    if re.search(r"CREATE\s+(OR\s+REPLACE\s+)?FUNCTION", head): return "UDF"
    if re.search(r"CREATE\s+MATERIALIZED\s+VIEW", head): return "MV"
    if re.search(r"CREATE\s+(OR\s+REPLACE\s+)?VIEW", head): return "VIEW"
    if re.search(r"CREATE\s+(TEMP\s+|TEMPORARY\s+)?TABLE\s+[\w.\"]+[^;]*?\bAS\s*\(?\s*(SELECT|WITH)\b", head, re.S): return "CTAS"
    return None


# ------------------------------------------------------------------ per server
t0 = time.time()
servers = sorted(os.path.basename(p) for p in glob.glob(f"{MIG}/clusters/*") if os.path.isdir(f"{p}/estate"))
stats = collections.Counter()
for srv in servers:
    man = json.load(open(f"{MIG}/clusters/{srv}/estate/manifest.json"))
    schema_map = collections.defaultdict(dict)
    for app in man["apps"].values():
        for tb in app.get("tables", []):
            schema_map[app["schema"]][tb["table"]] = {c: "VARCHAR" for c in tb["cols"]}
            for c in tb["cols"]: add_node(srv, app["schema"], tb["table"], c)
            objects[oid(srv, app["schema"], tb["table"])] = {"server": srv, "kind": "TABLE", "rows": tb.get("rows")}
    files = sorted(glob.glob(f"{MIG}/clusters/{srv}/estate/etl/*/*.sql"))
    pending = files[:]
    for _ in range(4):                     # views over views: retry until every dependency's columns are known
        nxt = []
        for f in pending:
            sql = open(f).read(); base = os.path.basename(f)
            km = re.match(r"\d+_(view|ctas|proc|udf|mv)_", base)
            kind = km.group(1).upper() if km else sniff_kind(sql)   # discover.py names files NNNN_<kind>_<object>.sql; else read the SQL
            if not kind: problems.append({"object": f"{srv}:{base}", "error": "not a view, CTAS, procedure or UDF"}); continue
            try:
                if kind == "UDF":
                    m = re.search(r"FUNCTION\s+([\w.]+)", sql, re.I); s, t = m.group(1).split(".") if "." in m.group(1) else ("", m.group(1))
                    objects[oid(srv, s, t)] = {"server": srv, "kind": "UDF"}; stats[kind] += 1; continue
                if kind == "PROC":
                    outs = proc_lineage(srv, schema_map, sql, f)
                    m = re.search(r"PROCEDURE\s+([\w.]+)", sql, re.I); s, t = m.group(1).split(".")
                    objects[oid(srv, s, t)] = {"server": srv, "kind": "PROC", "writes": [oid(srv, *o) for o in outs]}; stats[kind] += 1; continue
                st = sqlglot.parse_one(sql, read=D)
                tgt = st.this if not isinstance(st.this, exp.Schema) else st.this.this
                s, t = tgt.db, tgt.name
                q = st.expression
                refs = {(x.db, x.name) for x in q.find_all(exp.Table) if not x.catalog}
                srefs = {oid(SHARE_DB.get((srv, x.catalog.lower()), (srv,))[0], x.db, x.name) for x in q.find_all(exp.Table) if x.catalog}
                if any(r[1] not in schema_map.get(r[0], {}) for r in refs) and _ < 3:
                    nxt.append(f); continue
                cols = lineage_select(srv, schema_map, s, t, q.sql(dialect=D), "view" if kind == "VIEW" else "ctas")
                schema_map[s][t] = {c: "VARCHAR" for c in cols}
                objects[oid(srv, s, t)] = {"server": srv, "kind": kind, "reads": sorted({oid(srv, *r) for r in refs} | srefs)}
                if srefs: objects[oid(srv, s, t)]["reads_datashare"] = sorted(srefs)
                stats[kind] += 1
            except Exception as ex:
                problems.append({"object": f"{srv}:{base}", "error": str(ex)[:200]})
        pending = nxt
        if not pending: break

# ------------------------------------------------------------------ datashares (cross-server, column level)
dsf = f"{MIG}/metadata/datashares.json"
shares = json.load(open(dsf)) if os.path.exists(dsf) else {"datashares": [], "feeds": []}
share_of = {}
for sh in shares["datashares"]:
    for sc in sh["schemas"]:
        for cons in sh["consumers"]: share_of[(sh["producer"], sc, cons)] = sh["share"]
for f in shares["feeds"]:
    ps, pc = f["producer_server"], f["consumer_server"]
    via = share_of.get((ps, f["producer_schema"], pc))
    kind_ = "datashare" if via else "feed"   # no share between the two: an ETL table feed (same server or copy job)
    pcols = {n["column"] for n in nodes.values() if n["server"] == ps and n["schema"] == f["producer_schema"] and n["object"] == f["producer_table"]}
    ccols = {n["column"] for n in nodes.values() if n["server"] == pc and n["schema"] == f["consumer_schema"] and n["object"] == f["consumer_table"]}
    for c in sorted(pcols & ccols):
        add_edge(cid(ps, f["producer_schema"], f["producer_table"], c), cid(pc, f["consumer_schema"], f["consumer_table"], c), kind_,
                 obj=oid(pc, f["consumer_schema"], f["consumer_table"]),
                 via=f"{via}: {ps} -> {pc} (consumer database {via}_db)" if via else f"table feed {ps} -> {pc} (columns matched by name)")
    stats["datashare_feeds"] += 1

# ------------------------------------------------------------------ dbt models (optional)
nm = f"{MIG}/dbt/_refit/name_map.json"
if os.path.exists(nm):
    mp = json.load(open(nm)); tp_ = os.environ.get("TGT_PREFIX", "g1_")
    sm = f"{MIG}/waves/s2/summary.json"; dsrv = json.load(open(sm)).get("cluster") if os.path.exists(sm) else None
    pairs = [(k[len(tp_):] if k.startswith(tp_) else k, v["stage_model"]) for k, v in mp.get("sources", {}).items()]
    pairs += [(v["redshift"], v["model"]) for v in mp.get("models", {}).values() if v.get("redshift")]
    for red, model in pairs:
        s, t = red.split(".")[-2:]
        for n in [n for n in list(nodes.values()) if n["schema"] == s.lower() and n["object"] == t.lower() and n["kind"] != "dbt" and (not dsrv or n["server"] == dsrv)]:
            d = add_node("dbt", "models", model, n["column"], "dbt"); add_edge(n["id"], d, "dbt", obj=f"dbt:models.{model}")
        stats["dbt_models"] += 1

# ------------------------------------------------------------------ BI consumers (table level)
bi = collections.defaultdict(set)
tp = f"{MIG}/metadata/tableau.json"
if os.path.exists(tp):
    td = json.load(open(tp))["data"]
    host2srv = {}
    for srv in servers:
        envf = f"{MIG}/clusters/{srv}/state.env"
        if os.path.exists(envf):
            m = re.search(r"REDSHIFT_HOST='([^']+)'", open(envf).read())
            if m: host2srv[m.group(1)] = srv
    for w in td["workbooks"]:
        for dsrc in w.get("embeddedDatasources", []):
            for tb in dsrc.get("upstreamTables", []):
                srv = host2srv.get((tb.get("database") or {}).get("hostName"))
                if srv: bi[oid(srv, tb["schema"], tb["name"])].add(f"Tableau: {w['name']}")
cg = f"{MIG}/metadata/cognos.json"
if os.path.exists(cg):
    cd = json.load(open(cg)); dsrv = {d["name"]: d.get("server") for d in cd["datasources"]}
    for m in cd["fm_models"]:
        for q in m["query_subjects"]:
            srv = dsrv.get(m["datasource"])
            if srv: bi[oid(srv, q["source_schema"], q["source_object"])].add(f"Cognos: {m['name']}")
    for m in cd["data_modules"]:
        for q in m["tables"]:
            srv = dsrv.get(m["datasource"])
            if srv: bi[oid(srv, q["source_schema"], q["source_object"])].add(f"Cognos: {m['name']}")

for o, v in objects.items():
    if "filters" in v: v["filters"] = sorted(v["filters"])
    if o in bi: v["bi"] = sorted(bi[o])

kinds = collections.Counter(e["kind"] for e in edges)
cross = sum(1 for e in edges if e["from"].split(":")[0] != e["to"].split(":")[0] and e["kind"] != "dbt")
out = {"generated": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "servers": servers, "stats": dict(stats),
       "nodes": list(nodes.values()), "edges": edges, "objects": objects, "problems": problems,
       "summary": {"columns": len(nodes), "edges": len(edges), "edge_kinds": dict(kinds), "cross_server_edges": cross,
                   "objects_parsed": sum(v for k, v in stats.items() if k in ("VIEW", "CTAS", "PROC", "MV")), "problems": len(problems),
                   "bi_objects": len(bi), "seconds": round(time.time() - t0, 1)}}
os.makedirs(os.path.dirname(os.path.join(MIG, a.out)) or ".", exist_ok=True)
json.dump(out, open(os.path.join(MIG, a.out), "w"), default=sorted)
print("[COLUMN LINEAGE]", json.dumps(out["summary"]))
for p in problems[:8]: print("  problem:", p)
