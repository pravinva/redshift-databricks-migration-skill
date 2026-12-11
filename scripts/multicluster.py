"""Shared helpers for multi-cluster estates: node ids, SQL references, complexity tiers, cluster lookup.

Node ids (one namespace for database objects and the BI / scheduler metadata that points at them):
  db:<cluster>:<schema>.<object>     table, view, MV, CTAS output, procedure, UDF, script
  tableau:workbook:<name>  tableau:datasource:<name>
  controlm:<folder>/<job>
  cognos:<type>:<name>               fm_model, data_module, powercube, report
Edge direction: A -> B means "A depends on B" (B must be migrated in the same wave as A or an earlier one)."""
import os, re, json, glob

MIG_DIR = os.environ.get("MIG_DIR", ".")

def db_id(cluster, schema, obj): return f"db:{cluster}:{schema}.{obj}".lower()

def clusters(mig_dir=MIG_DIR):
    """Cluster names = sub-directories of $MIG_DIR/clusters that hold a state.env or an estate/manifest.json."""
    out = []
    for d in sorted(glob.glob(os.path.join(mig_dir, "clusters", "*"))):
        if os.path.exists(f"{d}/state.env") or os.path.exists(f"{d}/estate/manifest.json"): out.append(os.path.basename(d))
    return out

def read_env(path):
    """Parse a bash 'export K=V' file without executing it."""
    env = {}
    if not os.path.exists(path): return env
    for line in open(path):
        m = re.match(r"\s*(?:export\s+)?(\w+)=(.*)$", line.strip())
        if m: env[m.group(1)] = m.group(2).strip().strip("'\"")
    return env

# ---------------- SQL references ----------------
REF = re.compile(r"""\b(FROM|JOIN|INTO|UPDATE|TABLE(?:\s+IF\s+NOT\s+EXISTS)?|VIEW|CALL|USING)\s+("?[A-Za-z_][\w$]*"?)(?:\s*\.\s*("?[A-Za-z_][\w$]*"?))?""", re.I)
CREATE = re.compile(r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:MATERIALIZED\s+)?(?:TABLE|VIEW)\s+(?:IF\s+NOT\s+EXISTS\s+)?(\"?\w+\"?)\.(\"?\w+\"?)", re.I)

def strip_comments(sql): return re.sub(r"--[^\n]*|/\*.*?\*/", " ", sql, flags=re.S)

def sql_refs(sql, default_schema, known):
    """Schema-qualified (or same-schema, if known) objects a statement reads or calls.
    known: set of (schema, object) in this cluster. Returns {"reads": set, "writes": set, "creates": set}."""
    txt = strip_comments(sql); reads, writes = set(), set()
    creates = {(a.strip('"').lower(), b.strip('"').lower()) for a, b in CREATE.findall(txt)}
    for kw, a, b in REF.findall(txt):
        kw = kw.upper().split()[0]
        s, o = (a, b) if b else (default_schema, a)
        if s is None: continue                                 # unqualified and no default schema
        s, o = s.strip('"').lower(), o.strip('"').lower()
        if (s, o) not in known and not (b and kw == "CALL"): continue
        if kw in ("INTO", "UPDATE"): writes.add((s, o))
        elif kw in ("TABLE", "VIEW"): continue                # CREATE target or TRUNCATE TABLE: not a read
        else: reads.add((s, o))
    return {"reads": reads - creates, "writes": writes, "creates": creates}

# ---------------- complexity tiers ----------------
WIN = re.compile(r"\bOVER\s*\(", re.I); JOIN = re.compile(r"\bJOIN\b", re.I); CTE = re.compile(r"\bWITH\b\s+\w+\s+AS\s*\(", re.I)
PROC_HARD = re.compile(r"\b(LOOP|CURSOR|EXECUTE\s|FOR\s+\w+\s+IN|EXCEPTION|RAISE\s+EXCEPTION)\b", re.I)
FUNC_MED = re.compile(r"\b(LISTAGG|REGEXP_\w+|SPLIT_PART|CONVERT_TIMEZONE|DATEDIFF|DATEADD|ADD_MONTHS|MONTHS_BETWEEN|DATE_PART|TO_CHAR|DECODE|"
                      r"PERCENTILE_CONT|MEDIAN|APPROXIMATE|STRTOL|INITCAP|NVL2|JSON_\w+|GETDATE|SYSDATE)\b", re.I)   # playbook-v5 semantic rules apply

def complexity(kind, sql="", table=None):
    """simple | medium | complex, with the reasons. Tables: by size, keys and unsupported types."""
    why = []
    if table is not None:
        if table.get("unsupported"): why.append("unsupported column types")
        if (table.get("rows") or 0) > 100_000_000: why.append(">100M rows")
        if not table.get("key"): why.append("no key (row-hash reconcile)")
        return ("complex" if table.get("unsupported") else "medium" if why else "simple"), why
    k = kind.upper(); txt = strip_comments(sql)
    if k == "PROC":
        why.append("PL/pgSQL procedure")
        if PROC_HARD.search(txt): why.append("loops/cursors/dynamic SQL"); return "complex", why
        return "complex" if len(txt) > 4000 else "medium", why
    if k in ("UDF_PY", "MANUAL"): return "complex", ["manual translation"]
    w, j, c, f = len(WIN.findall(txt)), len(JOIN.findall(txt)), len(CTE.findall(txt)), len(set(m.upper() for m in FUNC_MED.findall(txt)))
    if w: why.append(f"{w} window functions")
    if j >= 3: why.append(f"{j} joins")
    if c: why.append(f"{c} CTEs")
    if f: why.append(f"{f} Redshift-specific functions")
    pts = (2 if w else 0) + (1 if w >= 3 else 0) + (2 if j >= 4 else 1 if j >= 2 else 0) + (1 if c else 0) + (2 if f >= 3 else 1 if f else 0) + (1 if len(txt) > 6000 else 0)
    return ("complex" if pts >= 5 else "medium" if pts >= 2 else "simple"), why

def load_json(path, default=None):
    return json.load(open(path)) if os.path.exists(path) else default
