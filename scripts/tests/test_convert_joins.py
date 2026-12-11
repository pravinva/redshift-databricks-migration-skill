"""Offline regression test for R18 (schema remap): a Redshift-deparsed view keeps its parenthesised join."""
import os, sys
SK = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, SK)
os.environ.setdefault("CATALOG", "cat"); os.environ.setdefault("SRC_PREFIX", "a_"); os.environ.setdefault("TGT_PREFIX", "mig_")
import convert_v5 as C

def test_parenthesised_join_survives_schema_remap():
    C.CTX["default_schema"] = "a_cc_core"; C.CTX["ctes"] = set()
    src = ('CREATE OR REPLACE VIEW "a_cc_core"."vw_claims_summary" AS SELECT p.brand_code, count(*) AS n '
           'FROM (a_cc_core.cc_claim cl JOIN a_cc_core.cc_policy p ON ((p.policy_id = cl.policy_id))) GROUP BY p.brand_code')
    out = C.convert_sql(src, "VIEW")
    assert "cat.mig_cc_core.cc_claim AS cl" in out and "JOIN cat.mig_cc_core.cc_policy AS p" in out
    assert "CREATE OR REPLACE VIEW cat.mig_cc_core.vw_claims_summary" in out      # unquoted, as before the fix
