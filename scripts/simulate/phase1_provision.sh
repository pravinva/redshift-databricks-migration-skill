#!/bin/bash
# Phase 1 (simulate): Redshift Serverless namespace + workgroup, plus the shared S3 bucket, IAM role and least-privilege SG.
# usage: phase1_provision.sh                 single cluster: state in $MIG_DIR/state.env (single-server mode)
#        phase1_provision.sh <cluster> [db]  multi-cluster: shared bucket/role/SG created once ($MIG_DIR/shared.env),
#                                            this cluster's state in $MIG_DIR/clusters/<cluster>/state.env
# Every resource name starts with $PROJECT. Needs explicit user approval (creates AWS resources).
set -euo pipefail
source "$(dirname "$0")/../env.sh"
CL=${1:-}; put(){ grep -v "^export $2=" $1 > $1.t 2>/dev/null || true; mv $1.t $1; echo "export $2='$3'" >> $1; chmod 600 $1; }
if [ -n "$CL" ]; then
  mkdir -p "$MIG_DIR/clusters/$CL"; ST="$MIG_DIR/clusters/$CL/state.env"; SH="$MIG_DIR/shared.env"
  NS=$PROJECT-$CL; WG=$PROJECT-$CL; DB=${2:-$(python3 -c "import json;print(json.load(open('$MIG_DIR/clusters/$CL/cluster.json'))['database'])" 2>/dev/null || echo ${CL}_dw)}
else
  ST="$MIG_DIR/state.env"; SH=$ST; NS=$PROJECT; WG=$PROJECT; DB=${RS_DB_NAME:-migration_dw}
fi
touch $ST $SH; chmod 600 $ST $SH
put $ST RUN_START "$(date -u +%FT%TZ)"; put $ST CLUSTER "${CL:-default}"
put $ST NS $NS; put $ST WG $WG; put $ST RS_DB $DB; put $ST RS_USER admin
source $ST; source $SH
# optional resource tags (account clean-up policies key on them): AWS_TAGS="Owner=me@x.com,expires-at=2026-12-14T00:00:00Z"
tagj(){ python3 -c "import sys,json;t={};[t.setdefault(p.split('=',1)[0].lower(),p.split('=',1)) for p in sys.argv[2].split(',') if p];print(json.dumps([dict(zip(sys.argv[1].split(','),v)) for v in t.values()]))" "$1" "${AWS_TAGS:-}"; }   # keys deduplicated case-insensitively (IAM)
RS_TAGS=(); [ -n "${AWS_TAGS:-}" ] && RS_TAGS=(--tags "$(tagj key,value)")
[ -z "${RS_PASS:-}" ] && { RS_PASS="Sx$(openssl rand -hex 12)9!"; put $ST RS_PASS "$RS_PASS"; }

# ---- shared: security group, bucket, IAM role (created once) ----
VPC=$(aws ec2 describe-vpcs --filters Name=isDefault,Values=true --query 'Vpcs[0].VpcId' --output text)
SUBNETS=$(aws ec2 describe-subnets --filters Name=vpc-id,Values=$VPC Name=default-for-az,Values=true --query 'Subnets[].SubnetId' --output text)
if [ -z "${SG_ID:-}" ]; then
  SG_ID=$(aws ec2 create-security-group --group-name $PROJECT-redshift-$(date +%s) --description "Redshift 5439: Databricks serverless egress pool + lakebox only" --vpc-id $VPC --query GroupId --output text)
  put $SH SG_ID $SG_ID
  [ -n "${AWS_TAGS:-}" ] && aws ec2 create-tags --resources $SG_ID --tags "$(tagj Key,Value)"
  PERMS=$(python3 -c "import sys,json;print(json.dumps([{'IpProtocol':'tcp','FromPort':5439,'ToPort':5439,'IpRanges':[{'CidrIp':ip+'/32','Description':d} for ip,d in [x.split('=') for x in sys.argv[1:]]]}]))" $(cat "$MIG_DIR/allowlist.txt"))
  aws ec2 authorize-security-group-ingress --group-id $SG_ID --ip-permissions "$PERMS" >/dev/null
fi
if [ -z "${BUCKET:-}" ]; then
  BUCKET=$PROJECT-unload-$(date +%s); put $SH BUCKET $BUCKET
  aws s3api create-bucket --bucket $BUCKET --create-bucket-configuration LocationConstraint=$AWS_DEFAULT_REGION >/dev/null
  aws s3api put-public-access-block --bucket $BUCKET --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
  [ -n "${AWS_TAGS:-}" ] && aws s3api put-bucket-tagging --bucket $BUCKET --tagging "{\"TagSet\": $(tagj Key,Value)}"
fi
if [ -z "${IAM_ROLE:-}" ]; then
  ROLE=$PROJECT-redshift-s3
  aws iam create-role --role-name $ROLE --assume-role-policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":["redshift.amazonaws.com","redshift-serverless.amazonaws.com"]},"Action":"sts:AssumeRole"}]}' >/dev/null
  aws iam put-role-policy --role-name $ROLE --policy-name s3-bucket-only --policy-document "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":[\"s3:GetObject\",\"s3:PutObject\",\"s3:DeleteObject\",\"s3:ListBucket\",\"s3:GetBucketLocation\"],\"Resource\":[\"arn:aws:s3:::$BUCKET\",\"arn:aws:s3:::$BUCKET/*\"]}]}"
  IAM_ROLE=$(aws iam get-role --role-name $ROLE --query Role.Arn --output text); put $SH IAM_ROLE $IAM_ROLE
  [ -n "${AWS_TAGS:-}" ] && aws iam tag-role --role-name $ROLE --tags "$(tagj Key,Value)"
  sleep 10
fi
put $ST SG_ID $SG_ID; put $ST BUCKET $BUCKET; put $ST IAM_ROLE $IAM_ROLE
[ -n "$CL" ] && put $ST UNLOAD_PREFIX "unload/$CL"

# ---- this cluster: namespace + workgroup ----
aws redshift-serverless create-namespace --namespace-name $NS --db-name $DB --admin-username admin --admin-user-password "$RS_PASS" --iam-roles $IAM_ROLE --default-iam-role-arn $IAM_ROLE "${RS_TAGS[@]}" >/dev/null
aws redshift-serverless create-workgroup --workgroup-name $WG --namespace-name $NS --base-capacity ${RS_RPU:-8} --publicly-accessible --subnet-ids $SUBNETS --security-group-ids $SG_ID "${RS_TAGS[@]}" >/dev/null
for i in $(seq 1 90); do s=$(aws redshift-serverless get-workgroup --workgroup-name $WG --query workgroup.status --output text); [ "$s" = AVAILABLE ] && break; sleep 10; done
HOST=$(aws redshift-serverless get-workgroup --workgroup-name $WG --query workgroup.endpoint.address --output text); put $ST REDSHIFT_HOST $HOST
echo "PROVISIONED cluster=${CL:-default} db=$DB status=$s host=$HOST"
