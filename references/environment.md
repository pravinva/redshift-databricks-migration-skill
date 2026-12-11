# Environment notes (lakebox → the test workspace, AWS)
- Use a dedicated target catalog; information_schema on large shared catalogs is very slow and rate limited.
- The Files API and workspace import return 429 under load. dbsql.api and phase4 back off exponentially; keep upload threads at 8 or fewer.
- Warehouse session TZ may be America/Los_Angeles; every conversion and comparison must be TZ-neutral.
- Redshift Serverless needs `--publicly-accessible` plus a security group that allows only the allowlisted /32s on 5439.
- AWS session tokens expire after a few hours, which blocked teardown once. Check `aws sts get-caller-identity` before long phases and before teardown.
- Phase 9 deletes the workgroup, namespace, bucket, IAM role and security group and verifies each one. Databricks objects (catalog/schemas, connection, secret scope, volume, jobs) are separate. List them and ask before dropping them.
- Timing on a 1,233-object test estate: about 9 h end to end, mostly diagnosing the Lakebridge schema lookup. With the patch, Lakebridge reconciled all 1,227 objects in 70 min.

## Scaling notes for real clusters
- UNLOAD: tables over PARALLEL_ROWS (5 M) unload in parallel with MAXFILESIZE 256 MB. Above a few tens of GB, register the bucket as a UC external location and set UNLOAD_EXTERNAL=1 so COPY INTO reads s3:// directly; the lakebox relay is for small estates only.
- Cross-check: objects up to EXACT_MAX_ROWS (2 M) get a full multiset comparison in the lakebox. Larger ones get an in-engine column profile on both sides (count, non-null count, distinct count, min/max, numeric sum, string length sum). Lakebridge's row-level hash comparison stays the primary check at scale.
- Type notes: SUPER → STRING (JSON text), VARBYTE → BINARY, TIME/TIMETZ → STRING. GEOMETRY, GEOGRAPHY and HLLSKETCH have no Databricks equivalent, so discovery lists them for a decision. Check how the first TIME and SUPER columns come through Parquet before loading at scale.
- Out of scope for the scripts; list them in the report: users, groups and grants (map to UC grants), WLM queues, Spectrum external schemas (map to UC external tables), datashares, and scheduled queries and orchestration (map to Jobs).
