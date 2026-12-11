"""Deliver the dbt project as a branch and pull request in the customer's repository (instead of uploading workspace files).

CI (for example Jenkins) then lints, compiles and builds the change, and dbt Cloud deploys it after merge. The skill never
pushes to the base branch and never force-pushes.

usage: git_pr.py --project dbt/<name> [--config deploy.yml] --branch migration/wave-2 --title "..." [--body-file pr.md]
                 [--repo-dir DIR] [--template PATH_OR_GIT_URL] [--dry-run]
  --repo-dir   an existing clone to use (default: clone repo.url into .git_pr/<slug>)
  --template   seed a repository that has no dbt project yet from the customer's template repository; files listed in
               repo.keep_from_template (CI pipeline, lint config, pre-commit) keep the template's version
  --dry-run    print the plan and the pull-request request body; nothing is pushed or created

Config (deploy.yml, section repo): provider (bitbucket-server | bitbucket-cloud | github | none), url (clone URL), api (REST base,
bitbucket-server only), project (Bitbucket project key / Bitbucket Cloud workspace / GitHub owner), slug, base_branch,
project_dir (where the dbt project sits in the repository, default .), keep_from_template, reviewers.
Tokens come only from the environment: BITBUCKET_TOKEN (HTTP access token or app password as user:password for Cloud),
GITHUB_TOKEN. Git uses the machine's own credentials for the push. Writes git_pr.json (branch, commit, pull-request URL)."""
import argparse, base64, fnmatch, json, os, shutil, subprocess, sys, urllib.request, urllib.error

ap = argparse.ArgumentParser()
ap.add_argument("--project", required=True); ap.add_argument("--config", default=os.environ.get("DEPLOY_CONFIG", "deploy.yml"))
ap.add_argument("--branch", required=True); ap.add_argument("--title", required=True); ap.add_argument("--body-file")
ap.add_argument("--repo-dir"); ap.add_argument("--template"); ap.add_argument("--dry-run", action="store_true")
a = ap.parse_args()

cfg = {}
if os.path.exists(a.config):
    import yaml
    cfg = (yaml.safe_load(open(a.config)) or {}).get("repo", {}) or {}
PROV = cfg.get("provider", "none"); BASE = cfg.get("base_branch", "main"); SUB = cfg.get("project_dir", ".")
SKIP_DIRS = {"target", "dbt_packages", "logs", ".git", "__pycache__", ".pytest_cache"}
SKIP_FILES = {"profiles.yml", ".user.yml"}
KEEP = cfg.get("keep_from_template", ["Jenkinsfile", "jenkins/*", "ci/*", ".sqlfluff", ".sqlfluffignore", ".pre-commit-config.yaml", "bitbucket-pipelines.yml", ".github/*"])
if a.branch in (BASE, "main", "master"): sys.exit(f"refusing to commit to {a.branch}: use a feature branch")


def git(*args, cwd=None, check=True):
    r = subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True)
    if check and r.returncode: sys.exit(f"git {' '.join(args)}: {r.stderr.strip()[:400]}")
    return r.stdout.strip()


def files_of(root):
    out = []
    for d, ds, fs in os.walk(root):
        ds[:] = [x for x in ds if x not in SKIP_DIRS]
        for f in fs:
            if f in SKIP_FILES or f.endswith(".pyc"): continue
            out.append(os.path.relpath(os.path.join(d, f), root))
    return sorted(out)


def kept(rel): return any(fnmatch.fnmatch(rel, k) for k in KEEP)


body = open(a.body_file).read() if a.body_file else (
    f"Migrated from Redshift by the redshift-databricks-migration skill.\n\n- Project: `{os.path.basename(a.project.rstrip('/'))}`\n"
    "- Every model was built locally and reconciled against Redshift (Lakebridge, exact cross-check, hash comparison) before this PR.\n"
    "- dbt Cloud job definition: `dbt_cloud/` (triggers off; the scheduler starts the job).\n")


def pr_request():
    key, slug, title = cfg.get("project", ""), cfg.get("slug", ""), a.title
    if PROV == "bitbucket-server":
        url = f"{str(cfg.get('api', '')).rstrip('/')}/rest/api/1.0/projects/{key}/repos/{slug}/pull-requests"
        repo = {"slug": slug, "project": {"key": key}}
        data = {"title": title, "description": body, "state": "OPEN", "open": True, "closed": False,
                "fromRef": {"id": f"refs/heads/{a.branch}", "repository": repo}, "toRef": {"id": f"refs/heads/{BASE}", "repository": repo},
                "reviewers": [{"user": {"name": r}} for r in cfg.get("reviewers", [])]}
        return url, data, ("Bearer", "BITBUCKET_TOKEN")
    if PROV == "bitbucket-cloud":
        url = f"https://api.bitbucket.org/2.0/repositories/{key}/{slug}/pullrequests"
        data = {"title": title, "description": body, "source": {"branch": {"name": a.branch}}, "destination": {"branch": {"name": BASE}},
                "reviewers": [{"uuid": r} for r in cfg.get("reviewers", [])]}
        return url, data, ("Basic" if ":" in os.environ.get("BITBUCKET_TOKEN", "") else "Bearer", "BITBUCKET_TOKEN")
    if PROV == "github":
        return f"https://api.github.com/repos/{key}/{slug}/pulls", {"title": title, "head": a.branch, "base": BASE, "body": body}, ("Bearer", "GITHUB_TOKEN")
    return None, None, None


src = files_of(a.project)
url, data, auth = pr_request()
if a.dry_run:
    print(json.dumps({"provider": PROV, "clone": cfg.get("url"), "base": BASE, "branch": a.branch, "project_dir": SUB, "files": len(src),
                      "template": a.template, "keep_from_template": KEEP, "pull_request": {"POST": url, "body": data}}, indent=1))
    sys.exit(0)

# ---------------------------------------------------------------- clone, branch, copy, commit, push
repo = a.repo_dir or os.path.join(".git_pr", cfg.get("slug") or "repo")
if os.path.isdir(os.path.join(repo, ".git")):
    # a cached directory from a different repo (e.g. two configs without a distinct `slug`) must never be reused silently
    if cfg.get("url") and not a.repo_dir:
        origin = git("remote", "get-url", "origin", cwd=repo, check=False)
        if origin and origin != cfg["url"]:
            sys.exit(f"{repo} is a clone of {origin!r}, not repo.url {cfg['url']!r}: set repo.slug so each repository gets its own cache directory, "
                      f"or pass --repo-dir explicitly")
else:
    if not cfg.get("url"): sys.exit("repo.url missing in deploy.yml (or pass --repo-dir)")
    os.makedirs(os.path.dirname(repo) or ".", exist_ok=True); git("clone", cfg["url"], repo)
git("fetch", "origin", cwd=repo, check=False)
has_base = git("rev-parse", "--verify", f"origin/{BASE}", cwd=repo, check=False)
has_branch = git("rev-parse", "--verify", f"origin/{a.branch}", cwd=repo, check=False)
if has_branch: git("checkout", "-B", a.branch, f"origin/{a.branch}", cwd=repo)       # continue an open PR branch
elif has_base: git("checkout", "-B", a.branch, f"origin/{BASE}", cwd=repo)
else: git("checkout", "-B", a.branch, cwd=repo)                                   # empty repository
dest = os.path.normpath(os.path.join(repo, SUB))
seeded = 0
if a.template and not os.path.exists(os.path.join(dest, "dbt_project.yml")):
    tdir = a.template
    if not os.path.isdir(tdir):
        tdir = os.path.join(".git_pr", "_template"); shutil.rmtree(tdir, ignore_errors=True); git("clone", "--depth", "1", a.template, tdir)
    for rel in files_of(tdir):
        os.makedirs(os.path.dirname(os.path.join(dest, rel)) or dest, exist_ok=True); shutil.copy2(os.path.join(tdir, rel), os.path.join(dest, rel)); seeded += 1
copied = skipped = 0
for rel in src:
    d = os.path.join(dest, rel)
    if os.path.exists(d) and kept(rel): skipped += 1; continue                      # the customer's CI and lint config win
    os.makedirs(os.path.dirname(d) or dest, exist_ok=True); shutil.copy2(os.path.join(a.project, rel), d); copied += 1
git("add", "-A", cwd=repo)
if not git("status", "--porcelain", cwd=repo): sys.exit("nothing to commit: the branch already matches the project")
git("commit", "-q", "-m", f"{a.title}\n\nGenerated by the redshift-databricks-migration skill.", cwd=repo)
sha = git("rev-parse", "HEAD", cwd=repo)
git("push", "-u", "origin", a.branch, cwd=repo)                                   # never --force

# ---------------------------------------------------------------- pull request
pr_url = None
if url:
    tok = os.environ.get(auth[1]) or sys.exit(f"pushed {a.branch} ({sha[:10]}); set {auth[1]} to open the pull request")
    hdr = f"Basic {base64.b64encode(tok.encode()).decode()}" if auth[0] == "Basic" else f"Bearer {tok}"
    req = urllib.request.Request(url, method="POST", data=json.dumps(data).encode(),
                                 headers={"Authorization": hdr, "Content-Type": "application/json", "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=60) as r: resp = json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        sys.exit(f"pushed {a.branch}; pull request failed: HTTP {e.code} {e.read()[:300]!r}")
    pr_url = (resp.get("html_url") or ((resp.get("links") or {}).get("html") or {}).get("href")
              or next((l.get("href") for l in ((resp.get("links") or {}).get("self") or []) if isinstance(l, dict)), None))
json.dump({"provider": PROV, "branch": a.branch, "base": BASE, "commit": sha, "files_copied": copied, "kept_from_template": skipped,
           "seeded_from_template": seeded, "pull_request": pr_url}, open("git_pr.json", "w"), indent=1)
print(f"[GIT PR] {a.branch} {sha[:10]} files={copied} kept={skipped} seeded={seeded} -> {pr_url or 'pushed (no PR API for provider ' + PROV + ')'}")
