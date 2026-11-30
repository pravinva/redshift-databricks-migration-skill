#!/bin/bash
# Phase 9: delete every AWS resource created in phase 1 (run 2), verify each is gone.
set -uo pipefail
source "$(dirname "$0")/../env.sh"
ROLE=$PROJECT-redshift-s3
aws redshift-serverless delete-workgroup --workgroup-name $WG >/dev/null 2>&1
for i in $(seq 1 90); do aws redshift-serverless get-workgroup --workgroup-name $WG >/dev/null 2>&1 || break; sleep 10; done
aws redshift-serverless delete-namespace --namespace-name $NS >/dev/null 2>&1
for i in $(seq 1 90); do aws redshift-serverless get-namespace --namespace-name $NS >/dev/null 2>&1 || break; sleep 10; done
aws s3 rb s3://$BUCKET --force >/dev/null
aws iam delete-role-policy --role-name $PROJECT-redshift-s3 --policy-name s3-bucket-only
aws iam delete-role --role-name $PROJECT-redshift-s3
for i in $(seq 1 30); do aws ec2 delete-security-group --group-id $SG_ID 2>/dev/null && break; sleep 20; done
echo "workgroup: $(aws redshift-serverless get-workgroup --workgroup-name $WG >/dev/null 2>&1 && echo PRESENT || echo deleted)"
echo "namespace: $(aws redshift-serverless get-namespace --namespace-name $NS >/dev/null 2>&1 && echo PRESENT || echo deleted)"
echo "bucket:    $(aws s3api head-bucket --bucket $BUCKET >/dev/null 2>&1 && echo PRESENT || echo deleted)"
echo "iam role:  $(aws iam get-role --role-name $PROJECT-redshift-s3 >/dev/null 2>&1 && echo PRESENT || echo deleted)"
echo "sg:        $(aws ec2 describe-security-groups --group-ids $SG_ID >/dev/null 2>&1 && echo PRESENT || echo deleted)"
