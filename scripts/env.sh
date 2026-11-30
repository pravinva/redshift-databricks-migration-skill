# Source from every phase:  export MIG_DIR=~/migration; source "$SKILL/scripts/env.sh"
: "${MIG_DIR:?set MIG_DIR}"
SKILL_SCRIPTS="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source ~/.migration_env                        # credentials; never print
unset DATABRICKS_CONFIG_FILE                   # lakebox sets a placeholder that breaks the CLI
export DATABRICKS_AUTH_TYPE=pat                # avoids "github-oidc and pat" auth conflict
source "$MIG_DIR/config.env"
export PYTHONPATH="$SKILL_SCRIPTS:${PYTHONPATH:-}"
[ -d ~/mig-venv/bin ] && export PATH=~/mig-venv/bin:$PATH
if [ -f "$MIG_DIR/state.env" ]; then source "$MIG_DIR/state.env"; fi   # RS_PASS, host, bucket... (mode 600)
