import os, psycopg2
def connect():
    c = psycopg2.connect(host=os.environ["REDSHIFT_HOST"], port=5439, dbname=os.environ["RS_DB"], user=os.environ["RS_USER"],
                         password=os.environ["RS_PASS"], sslmode="require", connect_timeout=20)
    c.autocommit = True; return c
