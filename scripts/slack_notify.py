"""Post a migration status update to Slack through an incoming webhook (Block Kit: header, details, optional ASK gate, context).

usage: slack_notify.py "<phase name>" "<details mrkdwn>" [--ask "<what needs approval>"] [--from KIND FILE] [--link URL]
  --from discovery estate/discovery_summary.json | waves wave_plan.json | wave N waves/N/summary.json |
         convert sql/convert_report.json | load <phase5 log> | dbt dbt_results.json | lakebridge lb_results.json |
         crosscheck recon_exact.json      appends a formatted summary of that file to the details
Env: SLACK_WEBHOOK_URL (from ~/.migration_env; never printed). SLACK_DRY_RUN=1, or no webhook, prints the payload instead.
     SLACK_CONTEXT (default "Migration demo"). Every post is appended to $MIG_DIR/slack_log.jsonl (webhook not logged).
Exit code 0 even if Slack is unreachable (the migration must not stop on a chat outage); the failure is printed and logged."""
import os, sys, json, time, argparse, datetime as dt
ap = argparse.ArgumentParser(); ap.add_argument("phase"); ap.add_argument("details", nargs="?", default="")
ap.add_argument("--ask"); ap.add_argument("--from", dest="src", nargs="+"); ap.add_argument("--link"); a = ap.parse_args()

def j(p):
    return json.load(open(p)) if os.path.exists(p) else None
def fmt(kind, args):
    if kind == "discovery" and (d := j(args[0])):
        lines = [f"*{c}* (`{v['database']}`): " + ", ".join(f"{n} {k}" for k, n in v["objects"].items()) + f" · tiers {v['complexity']}" for c, v in d["clusters"].items()]
        lines.append(f"*Tableau* {d['tableau'].get('workbooks', 0)} workbooks, {d['tableau'].get('published_datasources', 0)} published datasources · "
                     f"*Control-M* {sum(d['controlm'].values())} jobs · *Cognos* {sum(d['cognos'].values())} objects (manual)")
        lines.append(f"Total {d['total']['objects']:,} database objects, tiers {d['total']['complexity']}; unresolved references {d['unresolved_references']}; "
                     f"unsupported types {d['unsupported']['types']}, manual UDFs {d['unsupported']['manual_udfs']}")
        return "\n".join(lines)
    if kind == "waves" and (w := j(args[0])):
        lines = [f"*Wave {n}*: {v['db_objects']} objects ({v['share']:.0%}, target {w['targets'][f'wave{n}']:.0%}) · auto {v['auto']} / manual {v['manual']} · " +
                 ", ".join(f"{c} {k}" for c, k in v["by_cluster"].items()) for n, v in w["waves"].items()]
        lines.append(f"Deprecation candidates (UNOBSERVED_IN_WINDOW): {len(w['deprecation_candidates'])} · stale reports {len(w['stale_reports'])} · "
                     f"cycles {len(w['sccs_multi'])} · wave-order violations {w['dependency_violations']}")
        return "\n".join(lines)
    if kind == "wave" and (s := j(args[1])):
        return f"*Wave {args[0]}*: " + " · ".join(f"{c}: {v['tables']} tables, {sum(v['code'].values())} code objects" for c, v in s.items())
    if kind == "convert" and (r := j(args[0])):
        return (f"{len(r.get('etl', []))} objects converted · review queue {len(r.get('needs_review', []))} · gate failures {len(r.get('gate_fail') or {})} · "
                f"sqlglot failures {len(r.get('sqlglot_fail', []))}")
    if kind == "load" and os.path.exists(args[0]):
        return "\n".join(l.strip() for l in open(args[0]) if l.startswith(("[PHASE 5]", "[PHASE 4]", "MISMATCH")))[-2500:]
    if kind == "dbt" and (r := j(args[0])):
        t = r.get("totals", r); return "dbt " + ", ".join(f"{k} {v}" for k, v in t.items() if not isinstance(v, (dict, list)))
    if kind == "lakebridge" and (r := j(args[0])):
        bad = [f"{o['schema']}.{o['table']}" for o in r["objects"] if not (str(o["status"]).lower() == "true" and not o["exception"])]
        return f"Lakebridge {r['totals']['ok']}/{r['totals']['objects']} OK" + (f" · failing: {', '.join(bad[:10])}" + (" ..." if len(bad) > 10 else "") if bad else "")
    if kind == "crosscheck" and (r := j(args[0])):
        t = r.get("totals", {}); return "Cross-check " + ", ".join(f"{k} {v}" for k, v in t.items())
    return f"_(no summary: {kind} {' '.join(args)})_"

text = a.details + (("\n" + fmt(a.src[0], a.src[1:])) if a.src else "")
if a.link: text += f"\n<{a.link}|Open report>"
ctx = f"{os.environ.get('SLACK_CONTEXT', 'Migration demo')} | {dt.datetime.now(dt.timezone.utc):%Y-%m-%d %H:%M UTC}"
blocks = [{"type": "header", "text": {"type": "plain_text", "text": a.phase[:150]}},
          {"type": "section", "text": {"type": "mrkdwn", "text": text[:2900] or " "}}]
if a.ask: blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": f"⏸️ *Waiting for approval:* {a.ask}"[:2900]}})
blocks.append({"type": "context", "elements": [{"type": "mrkdwn", "text": ctx}]})
payload = {"text": f"{a.phase}: {text[:200]}", "blocks": blocks}
url = os.environ.get("SLACK_WEBHOOK_URL"); dry = os.environ.get("SLACK_DRY_RUN") == "1" or not url
status = "dry-run"
if dry: print(json.dumps(payload, indent=1, ensure_ascii=False))
else:
    import requests
    for attempt in range(5):
        try:
            r = requests.post(url, json=payload, timeout=15)
            if r.status_code == 429: time.sleep(int(r.headers.get("Retry-After", "2"))); continue
            status = f"{r.status_code} {r.text[:60]}"; break
        except Exception as e: status = f"error {type(e).__name__}"; time.sleep(2 ** attempt)
    print(f"[SLACK] {a.phase}: {status}")
try:
    with open(os.path.join(os.environ.get("MIG_DIR", "."), "slack_log.jsonl"), "a") as f:
        f.write(json.dumps({"ts": ctx.split(" | ")[-1], "phase": a.phase, "ask": a.ask, "status": status, "payload": payload}, ensure_ascii=False) + "\n")
except OSError: pass
