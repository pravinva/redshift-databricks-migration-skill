"""Run after `sqlfluff fix`: re-attach `-- noqa: RF02` to lines containing WITHIN GROUP (SQLFluff 3.4 reads `within` as an
unqualified column; `sqlfluff fix` reflows lines, so a marker added before the fix can end up on another line).
usage: python sqlfluff_postfix.py <dbt project dir>"""
import glob, re, sys
n = 0
for f in glob.glob(f"{sys.argv[1].rstrip('/')}/models/**/*.sql", recursive=True):
    t = open(f).read()
    lines = [re.sub(r"\s+--\s*noqa:\s*RF02\s*$", "", l) for l in t.split("\n")]
    lines = [(l + "  -- noqa: RF02") if re.search(r"\bwithin\s+group\b", l, re.I) else l for l in lines]
    t2 = "\n".join(lines)
    if t2 != t: open(f, "w").write(t2); n += 1
print(f"[SQLFLUFF POSTFIX] {n} files updated")
