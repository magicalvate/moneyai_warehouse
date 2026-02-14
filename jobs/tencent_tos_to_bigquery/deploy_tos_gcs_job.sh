#!/bin/zsh
set -euo pipefail

PROJECT_ID="${PROJECT_ID:-gen-lang-client-0119204951}"
REGION="${REGION:-asia-east1}"
JOB_NAME="${JOB_NAME:-tos-to-gcs-to-bq-sync}"
SERVICE_ACCOUNT="${SERVICE_ACCOUNT:-}"

SOURCE_URI_PREFIX="${SOURCE_URI_PREFIX:-cos://dmt-kafka-west-1318812101/ods_kafka/user_trace_ai}"
GCS_BUCKET="${GCS_BUCKET:-}"
GCS_PREFIX="${GCS_PREFIX:-raw/ods_kafka/user_trace_ai}"
BQ_PROJECT="${BQ_PROJECT:-${PROJECT_ID}}"
BQ_LOCATION="${BQ_LOCATION:-US}"
BQ_DATASET="${BQ_DATASET:-ods_kafka}"
BQ_TABLE="${BQ_TABLE:-user_trace_ai}"

COS_ENDPOINT="${COS_ENDPOINT:-${TOS_ENDPOINT:-}}"
COS_ACCESS_KEY="${COS_ACCESS_KEY:-${TOS_ACCESS_KEY:-}}"
COS_SECRET_KEY="${COS_SECRET_KEY:-${TOS_SECRET_KEY:-}}"
COS_REGION="${COS_REGION:-${TOS_REGION:-auto}}"

if [ -z "${GCS_BUCKET}" ]; then
  echo "ERROR: 请先 export GCS_BUCKET=your-bucket"
  exit 1
fi
if [ -z "${COS_ENDPOINT}" ] || [ -z "${COS_ACCESS_KEY}" ] || [ -z "${COS_SECRET_KEY}" ]; then
  echo "ERROR: 缺少 COS_ENDPOINT / COS_ACCESS_KEY / COS_SECRET_KEY（或兼容的 TOS_*）"
  exit 1
fi

gcloud config set project "${PROJECT_ID}"
gcloud services enable run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com secretmanager.googleapis.com

PROJECT_NUMBER="$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)')"
RUNTIME_SA="${SERVICE_ACCOUNT:-${PROJECT_NUMBER}-compute@developer.gserviceaccount.com}"

# 使用 Secret Manager 存储 COS 凭证
for name in COS_ENDPOINT COS_ACCESS_KEY COS_SECRET_KEY; do
  secret_name="$(echo "${name}" | tr '[:upper:]' '[:lower:]' | tr '_' '-')"
  value="${(P)name}"
  if ! gcloud secrets describe "${secret_name}" --project "${PROJECT_ID}" >/dev/null 2>&1; then
    printf "%s" "${value}" | gcloud secrets create "${secret_name}" --project "${PROJECT_ID}" --replication-policy=automatic --data-file=-
  else
    printf "%s" "${value}" | gcloud secrets versions add "${secret_name}" --project "${PROJECT_ID}" --data-file=-
  fi
  gcloud secrets add-iam-policy-binding "${secret_name}" --project "${PROJECT_ID}" \
    --member="serviceAccount:${RUNTIME_SA}" --role="roles/secretmanager.secretAccessor" --quiet
done

ENV_VARS="SOURCE_URI_PREFIX=${SOURCE_URI_PREFIX},GCS_BUCKET=${GCS_BUCKET},GCS_PREFIX=${GCS_PREFIX},BQ_PROJECT=${BQ_PROJECT},BQ_LOCATION=${BQ_LOCATION},BQ_DATASET=${BQ_DATASET},BQ_TABLE=${BQ_TABLE},COS_REGION=${COS_REGION}"
SECRETS="COS_ENDPOINT=cos-endpoint:latest,COS_ACCESS_KEY=cos-access-key:latest,COS_SECRET_KEY=cos-secret-key:latest"

if [ -n "${SERVICE_ACCOUNT}" ]; then
  gcloud run jobs deploy "${JOB_NAME}" \
    --source . \
    --region "${REGION}" \
    --command python \
    --args jobs/tencent_tos_to_bigquery/cloud_run_entrypoint_tos_gcs.py \
    --set-env-vars "${ENV_VARS}" \
    --set-secrets "${SECRETS}" \
    --service-account "${SERVICE_ACCOUNT}"
else
  gcloud run jobs deploy "${JOB_NAME}" \
    --source . \
    --region "${REGION}" \
    --command python \
    --args jobs/tencent_tos_to_bigquery/cloud_run_entrypoint_tos_gcs.py \
    --set-env-vars "${ENV_VARS}" \
    --set-secrets "${SECRETS}"
fi

echo "部署完成，测试执行："
echo "gcloud run jobs execute ${JOB_NAME} --region ${REGION}"
