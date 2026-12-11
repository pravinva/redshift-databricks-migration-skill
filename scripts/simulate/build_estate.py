"""Build the simulated estate catalog from the Lakebridge Analyzer combined report.
usage: python -I build_estate.py <analyzer_json> <out_json>"""
import json, os, re, sys, collections as C, hashlib
src, out = sys.argv[1], sys.argv[2]
d = json.load(open(src))
TOP = 25
def repo(f): return re.sub(r'(@[0-9a-f]+.*|_extracted.*| \(1\))$', '', f.split('/')[0]).replace('-master', '').replace('-development', '')
def slug(s, n=40): return re.sub(r'[^a-z0-9_]+', '_', s.lower()).strip('_')[:n]
def canon_schema(s):
    s = s.strip('"~ ').lower()
    # schema prefixes that wrap the real schema name in the analyzer report (datashare consumer DBs, sandboxes); comma list in SCHEMA_STRIP_PREFIXES
    for p in [x for x in os.environ.get("SCHEMA_STRIP_PREFIXES", "datashare_,sandpit_").split(",") if x]:
        s = s.replace(p, '')
    s = re.sub(r'^(dev|uat|sit|prod)_', '', s).replace('_schema', '')
    return slug(s, 20) or 'public'
BAD = re.compile(r'[{}~$%#@<>\s]|^\d|^cte_|^cte$|^tmp$|^dual$|^information_schema|^pg_|^stl_|^svv_|^stv_')
refs = C.defaultdict(C.Counter); writes = C.defaultdict(set); funcs = C.defaultdict(C.Counter)
cats = C.defaultdict(C.Counter); files = C.Counter(); cx = C.defaultdict(C.Counter)
for i in d['inventory']:
    a = repo(i['sourceFile']); files[a] += 1; cx[a][i.get('complexityLevel') or 'NONE'] += 1
    for k, v in (i.get('functionCall') or {}).items(): funcs[a][k.upper()] += int(v or 0)
    for c in i.get('scriptCategories') or []: cats[a][c] += 1
    for o in i.get('objectRel') or []:
        ob = str(o.get('object') or '').replace('"', '').strip()
        if '.' not in ob: continue
        parts = ob.split('.')
        sch, tbl = (parts[-2], parts[-1])
        tbl = tbl.lower()
        if BAD.search(tbl) or BAD.search(sch.strip('~')) and '~' not in sch: continue
        key = (canon_schema(sch), slug(tbl, 60))
        if not key[1]: continue
        refs[a][key] += int(o.get('count') or 1)
        if o.get('action') in ('write', 'create', 'insert', 'update', 'delete'): writes[a].add(key)
apps = {}
for a, n in files.most_common():
    top = refs[a].most_common(TOP)
    if not top: continue
    tables, used = [], set()
    for (layer, tbl), r in top:
        name = tbl if tbl not in used else f"{layer}__{tbl}"
        name = name[:110]; used.add(name)
        tables.append({"name": name, "layer": layer, "orig": f"{layer}.{tbl}", "refs": r, "written": (layer, tbl) in writes[a]})
    apps[a] = {"schema": "a_" + slug(a, 30), "files": n, "complexity": dict(cx[a]), "categories": dict(cats[a].most_common(12)),
               "functions": dict(funcs[a].most_common(60)), "has_procedures": cats[a].get('CREATE_PROCEDURE', 0) > 0 or cats[a].get('CALL', 0) > 0,
               "tables": tables}
json.dump(apps, open(out, 'w'), indent=1)
print(len(apps), "apps,", sum(len(v["tables"]) for v in apps.values()), "tables;",
      sum(1 for v in apps.values() if v["has_procedures"]), "apps with procedures")
for a, v in apps.items(): print(f"  {v['schema']:34s} tables={len(v['tables']):3d} top_funcs={list(v['functions'])[:6]}")
