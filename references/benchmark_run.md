# Benchmark run (29 Nov 2026): simulated estate. A benchmark, not a target.
- Source: 43 applications from a Lakebridge Analyzer report, consolidated into one Redshift Serverless workgroup (8 RPU). 1,007 tables, 1,464,300 rows, 220 ETL objects (views, CTAS, 6 PL/pgSQL procedures).
- Results:
  - Lakebridge: 1,227/1,227 objects OK.
  - Exact cross-check: 1,784,716 rows.
  - Schema check: 0 mismatches in 26,389 columns.
  - Rule tests: 398 pass on both engines.
- Time: about 9 h end to end, mostly diagnosing the Lakebridge schema lookup. With the DESCRIBE patch, reconcile took 70 min at for_each concurrency 20 (median 18 s per table).
- Regression check: the live-cluster version of convert_v5.py reproduces all 220 run-2 ETL conversions byte for byte.
- Simulate mode: scripts/simulate/ (build_estate.py analyzer → estate.json; gen_estate.py → DDL, data, ETL; phase1_provision.sh; phase2_load_estate.py; phase9_teardown.sh).

# Multi-server example estate (offline, Dec 2026): planning pipeline. A benchmark, not a target.
- Source: `simulate/example_topology.json` (fictional): 6 servers (a hub, four domain servers, a business sandbox), 37 applications, 214 tables, 6 datashares, 33 cross-server feeds; Tableau, Control-M and Cognos metadata from the simulate generators.
- `build_dep_graph.py --domain-waves`: 422 objects in 5 domain waves (90 / 50 / 134 / 122 / 26), 2 forward dependencies reported as interim feeds, 0 dependency violations.
- `column_lineage.py`: 7,799 columns, 4,664 column-level edges, 0 parse failures across 188 views, CTAS and procedures.
- `tests/test_multicluster.py` generates this estate and runs split → metadata → usage → merge → ingest → graph → waves offline.

# Hash comparison (synthetic data on Redshift Serverless vs Unity Catalog)
- Planted defects (`simulate/seed_recon_defects.py`): 8 of 8 found and named (4 format-only, 4 real); the untouched table PASS.
- 35 sample objects (406,870 rows) and the 35 dbt models that replace them: all PASS, 1 to 3 s per object.
- Three false differences came from the comparison SQL itself, not the data; the canonical rules in `reconcile_hash.py` avoid them (see SKILL.md).
