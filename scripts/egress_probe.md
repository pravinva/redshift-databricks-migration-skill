Find the IPs to allowlist BEFORE opening Redshift (5439):
1. Lakebox egress: `curl -s https://checkip.amazonaws.com`.
2. Serverless egress pool: run a tiny serverless job (environment v3) 5-10 times that prints
   `requests.get("https://checkip.amazonaws.com").text`; collect the distinct IPs.
   (A test run in us-west-2 saw 5 addresses; the pool can change, re-probe each engagement.)
3. Write them to $MIG_DIR/allowlist.txt as `ip=description` lines, one per line. Only /32s, never 0.0.0.0/0.
