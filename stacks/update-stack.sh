#!/bin/bash

set -e

STACK_VERSION=1.2.0
PROD_BUCKET=
RES_BUCKET=
AWS_ECR=
SUBNET_IDS=
SECURITY_GROUP_IDS=
TRANSFER_NOTIFICATION_EMAIL=
VALIDATION_NOTIFICATION_EMAIL=
# true to create the BaseSpace workflow and its <stack>/basespace secret
ENABLE_BASESPACE=false
# ENABLED to run the interim GBA export on its schedule. It writes to the
# interim_gba.output_key setting (default tables/gba.csv): set that to a test
# file first, e.g. helpers/waphl_config.py set interim_gba.output_key=tables/gba.test.csv
INTERIM_GBA_SCHEDULE_STATE=DISABLED
# Terra project/workspaces and other settings: /<stack>/config parameter.
# Google and BaseSpace credentials: <stack>/google-credentials and
# <stack>/basespace secrets. See README "Secrets and configuration".


cat <<EOF > parameters-prod2res.json
[
  {
    "ParameterKey": "SourceBucket",
    "ParameterValue": "${PROD_BUCKET}"
  },
  {
    "ParameterKey": "DestBucket",
    "ParameterValue": "${RES_BUCKET}"
  },
  {
    "ParameterKey": "SubnetIds",
    "ParameterValue": "${SUBNET_IDS}"
  },
  {
    "ParameterKey": "SecurityGroupIds",
    "ParameterValue": "${SECURITY_GROUP_IDS}"
  },
  {
    "ParameterKey": "TransferNotificationEmail",
    "ParameterValue": "${TRANSFER_NOTIFICATION_EMAIL}"
  },
  {
    "ParameterKey": "ValidationNotificationEmail",
    "ParameterValue": "${VALIDATION_NOTIFICATION_EMAIL}"
  },
  {
    "ParameterKey": "GatherFunctionImageTag",
    "ParameterValue": "${STACK_VERSION}"
  },
  {
    "ParameterKey": "CopyFunctionImageTag",
    "ParameterValue": "${STACK_VERSION}"
  },
  {
    "ParameterKey": "TerraGatherFunctionImageTag",
    "ParameterValue": "${STACK_VERSION}"
  },
  {
    "ParameterKey": "TerraCopyBatchImageTag",
    "ParameterValue": "${STACK_VERSION}"
  },
  {
    "ParameterKey": "InterimGbaFunctionImageTag",
    "ParameterValue": "${STACK_VERSION}"
  },
  {
    "ParameterKey": "InterimGbaScheduleState",
    "ParameterValue": "${INTERIM_GBA_SCHEDULE_STATE}"
  },
  {
    "ParameterKey": "EnableBaseSpace",
    "ParameterValue": "${ENABLE_BASESPACE}"
  },
  {
    "ParameterKey": "BaseSpaceGatherFunctionImageTag",
    "ParameterValue": "${STACK_VERSION}"
  },
  {
    "ParameterKey": "BaseSpaceCopyBatchImageTag",
    "ParameterValue": "${STACK_VERSION}"
  }
]
EOF

# ----- Build Docker Images ----
cd waphl-data/

# ----- Base Images -----
docker build \
    -t waphl-data:latest \
    -f dockerfiles/Dockerfile.base .

docker build \
    -t waphl-data-lambda:latest \
    -f dockerfiles/Dockerfile.lambda .

# ----- Prod2Res-Gather -----
docker buildx build \
    --platform linux/amd64 \
    --provenance=false --sbom=false \
    -t "${AWS_ECR}/prod2res-gather:${STACK_VERSION}" \
    -t ${AWS_ECR}/prod2res-gather:latest \
    -f dockerfiles/Dockerfile.prod2res-gather .
docker push ${AWS_ECR}/prod2res-gather:${STACK_VERSION}
docker push ${AWS_ECR}/prod2res-gather:latest

# ----- Prod2Res-Cp -----
docker buildx build \
    --platform linux/amd64 \
    --provenance=false --sbom=false \
    -t ${AWS_ECR}/prod2res-cp:${STACK_VERSION} \
    -t ${AWS_ECR}/prod2res-cp:latest \
    -f dockerfiles/Dockerfile.prod2res-cp .
docker push ${AWS_ECR}/prod2res-cp:${STACK_VERSION}
docker push ${AWS_ECR}/prod2res-cp:latest

# ----- Prod2Res-Terra-Gather -----
docker buildx build \
    --platform linux/amd64 \
    --provenance=false --sbom=false \
    -t ${AWS_ECR}/prod2res-terra-gather:${STACK_VERSION} \
    -t ${AWS_ECR}/prod2res-terra-gather:latest \
    -f dockerfiles/Dockerfile.prod2res-terra-gather .
docker push ${AWS_ECR}/prod2res-terra-gather:${STACK_VERSION}
docker push ${AWS_ECR}/prod2res-terra-gather:latest

# ----- Prod2Res-Terra-Gather -----
docker buildx build \
    --platform linux/amd64 \
    --provenance=false --sbom=false \
    -t ${AWS_ECR}/prod2res-terra-cp:${STACK_VERSION} \
    -t ${AWS_ECR}/prod2res-terra-cp:latest \
    -f dockerfiles/Dockerfile.prod2res-terra-cp .
docker push ${AWS_ECR}/prod2res-terra-cp:${STACK_VERSION}
docker push ${AWS_ECR}/prod2res-terra-cp:latest

# ----- BS2Res-Gather -----
docker buildx build \
    --platform linux/amd64 \
    --provenance=false --sbom=false \
    -t ${AWS_ECR}/bs2res-gather:${STACK_VERSION} \
    -t ${AWS_ECR}/bs2res-gather:latest \
    -f dockerfiles/Dockerfile.bs2res-gather .
docker push ${AWS_ECR}/bs2res-gather:${STACK_VERSION}
docker push ${AWS_ECR}/bs2res-gather:latest

# ----- BS2Res-Cp -----
docker buildx build \
    --platform linux/amd64 \
    --provenance=false --sbom=false \
    -t ${AWS_ECR}/bs2res-cp:${STACK_VERSION} \
    -t ${AWS_ECR}/bs2res-cp:latest \
    -f dockerfiles/Dockerfile.bs2res-cp .
docker push ${AWS_ECR}/bs2res-cp:${STACK_VERSION}
docker push ${AWS_ECR}/bs2res-cp:latest

# ----- Interim-Gba (TEMPORARY) -----
# TEMPORARY: stop-gap CSV exporter; remove once the permanent
#            reporting pipeline replaces it.
docker buildx build \
    --platform linux/amd64 \
    --provenance=false --sbom=false \
    -t ${AWS_ECR}/interim-gba:${STACK_VERSION} \
    -t ${AWS_ECR}/interim-gba:latest \
    -f dockerfiles/Dockerfile.interim-gba .
docker push ${AWS_ECR}/interim-gba:${STACK_VERSION}
docker push ${AWS_ECR}/interim-gba:latest

cd ../

# ----- Update Stack -----
aws cloudformation update-stack \
    --template-body file://waphl-data/stacks/cloudformation.yml \
    --stack-name waphl-prod2res \
    --capabilities CAPABILITY_NAMED_IAM \
    --parameters file://parameters-prod2res.json