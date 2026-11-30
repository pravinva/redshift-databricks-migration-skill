#!/bin/bash
# Phase 1: Redshift Serverless (single consolidated "cluster") + S3 + IAM + least-privilege SG
set -euo pipefail
source "$(dirname "$0")/../env.sh"
ST="$MIG_DIR/state.env"; touch $ST; chmod 600 $ST
put(){ grep -v "^export $1=" $ST > $ST.t || true; mv $ST.t $ST; echo "export $1='$2'" >> $ST; chmod 600 $ST; }
put RUN_START "$(date -u +%FT%TZ)"
NS=$PROJECT; WG=$PROJECT; DB=${RS_DB_NAME:-migration_dw}
put NS $NS; put WG $WG; put RS_DB $DB; put RS_USER admin
[ -z "${RS_PASS:-}" ] && { RS_PASS="Sx$(openssl rand -hex 12)9!"; put RS_PASS "$RS_PASS"; }
VPC=$(aws ec2 describe-vpcs --filters Name=isDefault,Values=true --query 'Vpcs[0].VpcId' --output text)
SUBNETS=$(aws ec2 describe-subnets --filters Name=vpc-id,Values=$VPC Name=default-for-az,Values=true --query 'Subnets[].SubnetId' --output text)
SG=$(aws ec2 create-security-group --group-name $PROJECT-redshift-$(date +%s) --description "Redshift 5439: Databricks serverless egress pool + lakebox only" --vpc-id $VPC --query GroupId --output text)
put SG_ID $SG
PERMS=$(python3 -c "import sys,json;print(json.dumps([{'IpProtocol':'tcp','FromPort':5439,'ToPort':5439,'IpRanges':[{'CidrIp':ip+'/32','Description':d} for ip,d in [x.split('=') for x in sys.argv[1:]]]}]))" $(cat "$MIG_DIR/allowlist.txt"))
aws ec2 authorize-security-group-ingress --group-id $SG --ip-permissions "$PERMS" >/dev/null
BUCKET=$PROJECT-unload-$(date +%s); put BUCKET $BUCKET
aws s3api create-bucket --bucket $BUCKET --create-bucket-configuration LocationConstraint=$AWS_DEFAULT_REGION >/dev/null
aws s3api put-public-access-block --bucket $BUCKET --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
ROLE=$PROJECT-redshift-s3
aws iam create-role --role-name $ROLE --assume-role-policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":["redshift.amazonaws.com","redshift-serverless.amazonaws.com"]},"Action":"sts:AssumeRole"}]}' >/dev/null
aws iam put-role-policy --role-name $ROLE --policy-name s3-bucket-only --policy-document "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":[\"s3:GetObject\",\"s3:PutObject\",\"s3:DeleteObject\",\"s3:ListBucket\",\"s3:GetBucketLocation\"],\"Resource\":[\"arn:aws:s3:::$BUCKET\",\"arn:aws:s3:::$BUCKET/*\"]}]}"
ROLE_ARN=$(aws iam get-role --role-name $ROLE --query Role.Arn --output text); put IAM_ROLE $ROLE_ARN
sleep 10
aws redshift-serverless create-namespace --namespace-name $NS --db-name $DB --admin-username admin --admin-user-password "$RS_PASS" --iam-roles $ROLE_ARN --default-iam-role-arn $ROLE_ARN >/dev/null
aws redshift-serverless create-workgroup --workgroup-name $WG --namespace-name $NS --base-capacity ${RS_RPU:-8} --publicly-accessible --subnet-ids $SUBNETS --security-group-ids $SG >/dev/null
for i in $(seq 1 90); do s=$(aws redshift-serverless get-workgroup --workgroup-name $WG --query workgroup.status --output text); [ "$s" = AVAILABLE ] && break; sleep 10; done
HOST=$(aws redshift-serverless get-workgroup --workgroup-name $WG --query workgroup.endpoint.address --output text); put REDSHIFT_HOST $HOST
echo "PROVISIONED status=$s host=$HOST"
