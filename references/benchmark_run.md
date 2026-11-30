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
