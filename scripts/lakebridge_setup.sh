#!/bin/bash
# Install Lakebridge CLI in a lakebox, apply the lakebox workarounds and the DESCRIBE patch,
# build the patched wheel and upload it for the serverless reconcile jobs.
# Reconstructed from run 2; run step by step the first time and check each result.
set -euo pipefail
source "$(dirname "$0")/env.sh"
L=~/.databricks/labs/lakebridge
# 1. python -m venv is broken in lakebox (no ensurepip): shim that delegates venv creation to uv
mkdir -p ~/pyshim; for n in python python3 python3.12; do cp "$SKILL_SCRIPTS/pyshim_python" ~/pyshim/$n; chmod +x ~/pyshim/$n; done
# 2. install (non-interactive part); zipball lacks README.md -> hatchling fails: stub it and retry
PATH=~/pyshim:$PATH databricks labs install lakebridge || { mkdir -p $L/lib && touch $L/lib/README.md; PATH=~/pyshim:$PATH databricks labs install lakebridge; }
# 3. Python SDK does not send X-Databricks-Org-Id: inject via .pth in the Lakebridge venv
SP=$(ls -d $L/state/venv/lib/python3*/site-packages)
cp "$SKILL_SCRIPTS/_orgid_header.py" $SP/_orgid_header_hook.py; echo "import _orgid_header_hook" > $SP/_orgid_header_hook.pth
# 4. DESCRIBE patch (information_schema lookup: 300-960 s/table on a busy metastore -> 0.5 s)
F=$L/lib/src/databricks/labs/lakebridge/reconcile/connectors/databricks.py
grep -q "_get_describe_query(catalog, schema, table)" $F || patch $F "$SKILL_SCRIPTS/lakebridge_describe_patch.diff"
AB=$L/lib/src/databricks/labs/lakebridge/__about__.py
V=$(python3 -c "import re;print(re.search(r'\"(.+)\"',open('$AB').read()).group(1).split('+')[0])")+mig.describe1
sed -i "s/__version__ = .*/__version__ = \"$V\"/" $AB          # new version so serverless picks up the new wheel
(cd $L/lib && uv build --wheel -o dist >/dev/null)
W=$(ls -t $L/lib/dist/*.whl | head -1)
databricks workspace mkdirs "$USER_HOME/.lakebridge/wheels"
databricks workspace import "$USER_HOME/.lakebridge/wheels/$(basename $W)" --file "$W" --format AUTO --overwrite
uv pip install --python $L/state/venv/bin/python "$W" >/dev/null   # CLI side uses the same patched code
echo "WHEEL=/Workspace$USER_HOME/.lakebridge/wheels/$(basename $W)" | tee "$MIG_DIR/lakebridge_wheel.env"
