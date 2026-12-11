"""Offline tests for the multi-cluster pipeline: split -> metadata -> usage -> merge -> ingest -> graph -> waves.
Uses ESTATE_DIR + ESTATE_CLUSTERS when set; otherwise generates the fictional example estate (simulate/example_topology.json)
into a temp dir first. No AWS, no Databricks."""
import os, re, sys, json, subprocess, shutil, pytest
SK = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, SK)
import multicluster as MC
EST = os.path.expanduser(os.environ.get("ESTATE_DIR", ""))
CLF = os.environ.get("ESTATE_CLUSTERS", "")

@pytest.fixture(scope="module")
def est(tmp_path_factory):
    global EST, CLF
    if not (EST and os.path.exists(f"{EST}/manifest.json")):
        EST = str(tmp_path_factory.mktemp("est"))
        subprocess.run([sys.executable, "-I", f"{SK}/simulate/gen_gate1.py", EST, "--rowscale", "0.02"], check=True, capture_output=True, text=True)
        CLF = f"{EST}/clusters.json"
    return EST, CLF, sorted(json.load(open(CLF)))

def test_sql_refs_reads_writes_creates():
    known = {("a_x", "t1"), ("a_x", "t2"), ("a_x", "out"), ("a_x", "v")}
    r = MC.sql_refs("CREATE TABLE a_x.out AS SELECT * FROM a_x.t1 JOIN t2 ON 1=1 -- FROM a_x.v", "a_x", known)
    assert r["reads"] == {("a_x", "t1"), ("a_x", "t2")} and r["creates"] == {("a_x", "out")}
    r = MC.sql_refs("DELETE FROM a_x.out WHERE 1=1; INSERT INTO a_x.out SELECT * FROM a_x.v", "a_x", known)
    assert ("a_x", "out") in r["writes"] and ("a_x", "v") in r["reads"]
    assert MC.sql_refs("SELECT * FROM t1", None, known)["reads"] == set()          # unqualified, no default schema

def test_complexity_tiers():
    assert MC.complexity("VIEW", "SELECT a FROM s.t")[0] == "simple"
    assert MC.complexity("VIEW", "SELECT SUM(a) OVER (PARTITION BY b), RANK() OVER (ORDER BY c), LAG(a) OVER (ORDER BY c), DATEDIFF(day,a,b), LISTAGG(x), DECODE(y,1,2) FROM s.t JOIN s.u ON 1=1 JOIN s.w ON 1=1")[0] == "complex"
    assert MC.complexity("PROC", "BEGIN FOR r IN SELECT 1 LOOP END LOOP; END")[0] == "complex"
    assert MC.complexity("TABLE", table={"rows": 10, "key": None})[0] == "medium"

def test_discover_ctas_regex():
    src = open(os.path.join(SK, "discover.py")).read()
    CTAS = re.compile(re.search(r"CTAS = re\.compile\(r'(.*?)', re\.I \| re\.S\)", src).group(1), re.I | re.S)
    assert CTAS.match("CREATE TABLE a_x.y DISTKEY (c) SORTKEY (d) AS\nSELECT 1")
    assert CTAS.match('CREATE TABLE "a_x"."y" AS WITH q AS (SELECT 1) SELECT * FROM q;\n')
    assert not CTAS.match("CREATE TABLE a_x.y AS SELECT 1; INSERT INTO a_x.y SELECT 2;")
    assert not CTAS.match("CREATE TABLE a_x.y (id INT)")

@pytest.fixture(scope="module")
def mig(tmp_path_factory, est):
    d = tmp_path_factory.mktemp("mig"); env = dict(os.environ, MIG_DIR=str(d), PYTHONPATH=SK)
    def run(*a): subprocess.run([sys.executable, *a], cwd=d, env=env, check=True, capture_output=True, text=True)
    run(f"{SK}/simulate/split_estate.py", est[0], est[1], "--fake-discovery")
    run(f"{SK}/merge_manifests.py")
    for g in ("gen_tableau_metadata.py", "gen_controlm_metadata.py", "gen_cognos_inventory.py"): run(f"{SK}/simulate/{g}")
    run(f"{SK}/simulate/run_workload.py", "offline"); run(f"{SK}/merge_manifests.py")
    run(f"{SK}/ingest_metadata.py"); run(f"{SK}/build_dep_graph.py"); run(f"{SK}/wave_manifest.py", "write")
    return d

def test_merge_keeps_every_object(mig, est):
    m = json.load(open(f"{mig}/estate/manifest.json")); src = json.load(open(f"{est[0]}/manifest.json"))
    assert set(m["apps"]) == set(src["apps"]) and {A["source_cluster"] for A in m["apps"].values()} == set(est[2])
    assert sum(len(A["tables"]) for A in m["apps"].values()) == sum(len(A["tables"]) for A in src["apps"].values())

def test_metadata_resolves_to_real_objects(mig):
    m = json.load(open(f"{mig}/estate/manifest.json"))
    assert len(m["unresolved"]) == 3                                  # the planted legacy_extract_* references only
    types = {e["type"] for e in m["edges"]}
    assert {"report_to_table", "job_to_table", "job_to_proc", "flow_order", "cognos_package_to_table", "cube_to_table"} <= types
    assert os.path.exists(f"{mig}/etl_calls") and os.listdir(f"{mig}/etl_calls")

def test_wave_plan_respects_dependencies_and_targets(mig):
    p = json.load(open(f"{mig}/wave_plan.json"))
    assert p["dependency_violations"] == 0
    for n, t in zip(("wave1", "wave2", "wave3"), (0.58, 0.30, 0.12)): assert abs(p["actual"][n] - t) <= 0.03, (n, p["actual"])
    g = json.load(open(f"{mig}/graph/dep_graph.json")); W = {x["id"]: x.get("wave") for x in g["nodes"]}
    soft = {"flow_order", "event_wait"}
    for e in g["edges"]:
        if e["type"] in soft or not W.get(e["from"]) or not W.get(e["to"]): continue
        assert W[e["to"]] <= W[e["from"]], e                          # dependency never in a later wave
    procs = [i for i, o in p["objects"].items() if o["kind"] == "PROC"]
    assert procs and all(p["objects"][i]["wave"] == 3 for i in procs)
    assert all(o["wave"] is None for i, o in p["objects"].items() if any(d["id"] == i for d in p["deprecation_candidates"]))

def test_cumulative_wave_manifests_are_closed(mig, est):
    """Everything an object in waves/N/<c>.cum.json depends on is in that file too (convert and dbt can resolve it)."""
    g = json.load(open(f"{mig}/graph/dep_graph.json")); dep = {}
    for e in g["edges"]:
        if e["to"].startswith("db:") and e["from"].startswith("db:") and e["type"] not in ("maintained_by",): dep.setdefault(e["from"], set()).add(e["to"])
    for n in (1, 2, 3):
        for c in est[2]:
            if not os.path.exists(f"{mig}/waves/{n}/{c}.cum.json"): continue
            m = json.load(open(f"{mig}/waves/{n}/{c}.cum.json")); have = set()
            for A in m["apps"].values():
                have |= {MC.db_id(c, A["schema"], t["table"]) for t in A["tables"]} | {MC.db_id(c, A["schema"], e["object"]) for e in A["etl"]}
                have |= {MC.db_id(c, A["schema"], e["output"]) for e in A["etl"] if e.get("output")}
            for i in have:
                missing = {d for d in dep.get(i, ()) if d.startswith(f"db:{c}:")} - have
                assert not missing, (n, c, i, missing)

def test_slack_dry_run(mig):
    env = dict(os.environ, MIG_DIR=str(mig), SLACK_DRY_RUN="1"); env.pop("SLACK_WEBHOOK_URL", None)
    out = subprocess.run([sys.executable, f"{SK}/slack_notify.py", "Phase 2: Wave plan", "x", "--from", "waves", "wave_plan.json", "--ask", "wave plan"],
                         cwd=mig, env=env, check=True, capture_output=True, text=True).stdout
    b = json.loads(out)["blocks"]
    assert [x["type"] for x in b] == ["header", "section", "section", "context"] and "Waiting for approval" in b[2]["text"]["text"]
