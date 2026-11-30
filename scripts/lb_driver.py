"""Drive Lakebridge's interactive CLI unattended (pexpect). Every prompt must match a rule; unknown prompt -> abort.
usage: lb_driver.py configure-reconcile <src_schema> <tgt_schema>   |   lb_driver.py reconcile"""
import os, re, sys, pexpect, json, time
ANSI = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")
CAT = os.environ["CATALOG"]
def rules(src, tgt): return [
    (r"override the existing installation\?", "yes"),
    (r"Select the Data Source:", ("choice", "redshift")),
    (r"Select the report type:", ("choice", "all")),
    (r"Enter Unity Catalog Redshift connection name", os.environ["CONN_NAME"]),
    (r"Enter Redshift database name", os.environ["RS_DB"]),
    (r"Enter source Redshift schema name", src),
    (r"Enter target Databricks catalog name", CAT),
    (r"Enter target Databricks schema name", tgt),
    (r"Enter catalog name", CAT),
    (r"Catalog `[^`]+` doesn't exist\. Create it\?", "no"),
    (r"Enter schema name", os.environ["RECON_SCHEMA"]),
    (r"Schema `[^`]+` doesn't exist in catalog `[^`]+`\. Create it\?", "yes"),
    (r"Enter volume name", "reconcile_volume"),
    (r"Volume `[^`]+` doesn't exist.*Create it\?", "yes"),
    (r"Open config file .* in the browser\?", "no"),
    (r"open the job run URL .* in the browser\?", "no"),
    (r"Auto-discover source/target tables and pre-fill the table mappings now\?", "no"),
    (r"Auto-configure and use existing table mappings \(no discovery\)\?", "no"),
    (r"Discover tables now", "no"),
]
PROMPT_END = re.compile(r"(\?\s*(\(default: [^)]*\))?\s*:?\s*$)|(:\s*$)|(\(default: [^)]*\):?\s*$)|(Enter a number between 0 and \d+\s*:?\s*$)")
def run(cmd, rl, log):
    env = dict(os.environ); env["PATH"] = os.path.expanduser("~/pyshim") + ":" + env["PATH"]; env["NO_COLOR"] = "1"
    c = pexpect.spawn(cmd, encoding="utf-8", timeout=900, env=env, dimensions=(200, 250))
    buf, answered = "", []
    while True:
        try: chunk = c.read_nonblocking(65536, timeout=3)
        except pexpect.TIMEOUT: chunk = None
        except pexpect.EOF:
            log.write(ANSI.sub("", buf)); c.close(); return c.exitstatus, answered
        if chunk: buf += chunk; continue
        text = ANSI.sub("", buf); tail = text.rstrip("\n").split("\n")[-1] if text else ""
        if not text.strip() or not PROMPT_END.search(text.rstrip()): continue      # still working, no prompt pending
        block = text[-4000:]
        for pat, ans in rl:
            if re.search(pat, block, re.S):
                if isinstance(ans, tuple):
                    opts = dict((v.strip(), k) for k, v in re.findall(r"\[(\d+)\]\s+(\S+)", block))
                    if ans[1] not in opts: raise SystemExit(f"choice {ans[1]} not offered: {opts}\n{block}")
                    a = opts[ans[1]]
                else: a = ans
                answered.append((pat, a)); log.write(text); log.write(f"  <<< {a}\n"); c.sendline(a); buf = ""; break
        else:
            log.write(text); c.terminate(force=True)
            raise SystemExit(f"UNKNOWN PROMPT -- aborting:\n{block[-800:]}")
if __name__ == "__main__":
    op = sys.argv[1]; os.makedirs("lakebridge_logs", exist_ok=True)
    if op == "configure-reconcile":
        src, tgt = sys.argv[2], sys.argv[3]
        with open(f"lakebridge_logs/configure_{src}.log", "w") as log:
            rc, ans = run("databricks labs lakebridge configure-reconcile", rules(src, tgt), log)
    else:
        with open(f"lakebridge_logs/{op}_{int(time.time())}.log", "w") as log:
            rc, ans = run(f"databricks labs lakebridge {op}", rules("", ""), log)
    print(json.dumps({"op": op, "exit": rc, "answers": len(ans)}))
