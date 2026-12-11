# Some workspaces need X-Databricks-Org-Id on PAT calls; the SDK does not send it. Inject when env var set.
import os
wid = os.environ.get("DATABRICKS_WORKSPACE_ID")
if wid:
    try:
        from databricks.sdk import _base_client as bc
        _orig = bc._BaseClient.do
        def do(self, method, url=None, query=None, headers=None, *a, **k):
            headers = dict(headers or {}); headers.setdefault("X-Databricks-Org-Id", wid)
            return _orig(self, method, url, query, headers, *a, **k)
        bc._BaseClient.do = do
    except Exception:
        pass
