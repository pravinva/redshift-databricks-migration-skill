# Source for one Redshift server in a multi-cluster estate:  source $SK/cluster_env.sh <cluster>
# Loads env.sh (credentials, config.env), $MIG_DIR/shared.env and clusters/<cluster>/state.env, then sets the
# per-cluster names so clusters never share a UC connection, secret scope or unload prefix.
: "${MIG_DIR:?set MIG_DIR}"; _CL="${1:?usage: source cluster_env.sh <cluster>}"
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
[ -f "$MIG_DIR/shared.env" ] && source "$MIG_DIR/shared.env"
[ -f "$MIG_DIR/clusters/$_CL/state.env" ] && source "$MIG_DIR/clusters/$_CL/state.env"
export CLUSTER="$_CL" CLUSTER_DIR="$MIG_DIR/clusters/$_CL"
export CONN_NAME="${TGT_PREFIX}redshift_${_CL}" SECRET_SCOPE="${TGT_PREFIX}migration_${_CL}" UNLOAD_PREFIX="${UNLOAD_PREFIX:-unload/$_CL}"
export REDSHIFT_HOST RS_DB RS_USER RS_PASS BUCKET IAM_ROLE 2>/dev/null
[ -f "$CLUSTER_DIR/schema_map.json" ] && export SCHEMA_MAP_FILE="$CLUSTER_DIR/schema_map.json"
unset _CL
