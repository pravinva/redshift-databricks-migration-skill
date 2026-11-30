"""Create secret scope + UC connection to Redshift for Lakebridge remote_query(). Values are read from env, never printed.
usage: uc_connection.py create | drop"""
import os, sys, base64, dbsql
SC, CN = os.environ["SECRET_SCOPE"], os.environ["CONN_NAME"]
def put(k, v): dbsql.api("POST", "/api/2.0/secrets/put", json={"scope": SC, "key": k, "string_value": v})
if sys.argv[1] == "create":
    try: dbsql.api("POST", "/api/2.0/secrets/scopes/create", json={"scope": SC})
    except RuntimeError as e:
        if "RESOURCE_ALREADY_EXISTS" not in str(e): raise
    put("rs_user", os.environ["RS_USER"]); put("rs_password", os.environ["RS_PASS"])
    dbsql.sql(f"""CREATE CONNECTION IF NOT EXISTS {CN} TYPE redshift OPTIONS (host '{os.environ["REDSHIFT_HOST"]}', port '5439',
      user secret('{SC}', 'rs_user'), password secret('{SC}', 'rs_password'))""")
    print("connection", CN, "ready")
else:
    dbsql.sql(f"DROP CONNECTION IF EXISTS {CN}")
    dbsql.api("POST", "/api/2.0/secrets/scopes/delete", json={"scope": SC}); print("dropped", CN, SC)
