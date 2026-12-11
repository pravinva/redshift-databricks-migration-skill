#!/bin/bash
# Phase 9 (simulate): delete the AWS resources phase1_provision.sh created, and verify each one is gone. Ask the user first.
# usage: phase9_teardown.sh                 single cluster ($MIG_DIR/state.env): workgroup, namespace, bucket, role, SG
#        phase9_teardown.sh <cluster> ...   those clusters' workgroups + namespaces
#        phase9_teardown.sh --shared        shared bucket, IAM role and SG ($MIG_DIR/shared.env); run after every cluster is gone
set -uo pipefail
source "$(dirname "$0")/../env.sh"
drop_cluster(){   # $1 = state file
  ( source $1
    aws redshift-serverless delete-workgroup --workgroup-name $WG >/dev/null 2>&1
    for i in $(seq 1 90); do aws redshift-serverless get-workgroup --workgroup-name $WG >/dev/null 2>&1 || break; sleep 10; done
    aws redshift-serverless delete-namespace --namespace-name $NS >/dev/null 2>&1
    for i in $(seq 1 90); do aws redshift-serverless get-namespace --namespace-name $NS >/dev/null 2>&1 || break; sleep 10; done
    echo "$WG workgroup: $(aws redshift-serverless get-workgroup --workgroup-name $WG >/dev/null 2>&1 && echo PRESENT || echo deleted)"
    echo "$NS namespace: $(aws redshift-serverless get-namespace --namespace-name $NS >/dev/null 2>&1 && echo PRESENT || echo deleted)" )
}
drop_shared(){    # $1 = file with BUCKET, SG_ID
  ( source $1
    aws s3 rb s3://$BUCKET --force >/dev/null
    aws iam delete-role-policy --role-name $PROJECT-redshift-s3 --policy-name s3-bucket-only
    aws iam delete-role --role-name $PROJECT-redshift-s3
    for i in $(seq 1 30); do aws ec2 delete-security-group --group-id $SG_ID 2>/dev/null && break; sleep 20; done
    echo "bucket:    $(aws s3api head-bucket --bucket $BUCKET >/dev/null 2>&1 && echo PRESENT || echo deleted)"
    echo "iam role:  $(aws iam get-role --role-name $PROJECT-redshift-s3 >/dev/null 2>&1 && echo PRESENT || echo deleted)"
    echo "sg:        $(aws ec2 describe-security-groups --group-ids $SG_ID >/dev/null 2>&1 && echo PRESENT || echo deleted)" )
}
if [ $# -eq 0 ]; then drop_cluster $MIG_DIR/state.env; drop_shared $MIG_DIR/state.env
elif [ "$1" = "--shared" ]; then drop_shared $MIG_DIR/shared.env
else for c in "$@"; do drop_cluster $MIG_DIR/clusters/$c/state.env & done; wait; fi
