#!/bin/zsh
set -euo pipefail

PROJECT_ID="${PROJECT_ID:-gen-lang-client-0119204951}"
REGION="${REGION:-asia-east1}"
JOB_NAME="${JOB_NAME:-cos-to-bq-user-trace-daily}"
SERVICE_ACCOUNT="${SERVICE_ACCOUNT:-}"

SOURCE_URI_PREFIX="${SOURCE_URI_PREFIX:-cos://dmt-kafka-west-1318812101/ods_kafka/user_trace_ai}"
BQ_PROJECT="${BQ_PROJECT:-${PROJECT_ID}}"
BQ_LOCATION="${BQ_LOCATION:-US}"
BQ_DATASET="${BQ_DATASET:-ods}"
BQ_TABLE="${BQ_TABLE:-user_trace_ai_inc}"
DICT_PATH="${DICT_PATH:-jobs/tencent_tos_to_bigquery/user_trace_ai_field_dictionary.json}"
TZ_NAME="${TZ_NAME:-America/New_York}"

COS_ENDPOINT="${COS_ENDPOINT:-${TOS_ENDPOINT:-}}"
COS_SECRET_ID="${COS_SECRET_ID:-${COS_ACCESS_KEY:-${TOS_ACCESS_KEY:-}}}"
COS_SECRET_KEY="${COS_SECRET_KEY:-${TOS_SECRET_KEY:-}}"
COS_REGION="${COS_REGION:-${TOS_REGION:-auto}}"

if [ -z "${COS_ENDPOINT}" ] || [ -z "${COS_SECRET_ID}" ] || [ -z "${COS_SECRET_KEY}" ]; then
  echo "ERROR: 缺少 COS_ENDPOINT / COS_SECRET_ID / COS_SECRET_KEY（兼容 COS_ACCESS_KEY / TOS_*）"
  exit 1
fi

gcloud config set project "${PROJECT_ID}"
gcloud services enable run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com secretmanager.googleapis.com

PROJECT_NUMBER="$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)')"
RUNTIME_SA="${SERVICE_ACCOUNT:-${PROJECT_NUMBER}-compute@developer.gserviceaccount.com}"

# Secret Manager 存 COS 凭证
for name in COS_ENDPOINT COS_SECRET_ID COS_SECRET_KEY; do
  secret_name="$(echo "${name}" | tr '[:upper:]' '[:lower:]' | tr '_' '-')"
  value="${(P)name}"
  if ! gcloud secrets describe "${secret_name}" --project "${PROJECT_ID}" >/dev/null 2>&1; then
    printf "%s" "${value}" | gcloud secrets create "${secret_name}" \
      --project "${PROJECT_ID}" \
      --replication-policy=automatic \
      --data-file=-
  else
    printf "%s" "${value}" | gcloud secrets versions add "${secret_name}" \
      --project "${PROJECT_ID}" \
      --data-file=-
  fi
  gcloud secrets add-iam-policy-binding "${secret_name}" --project "${PROJECT_ID}" \
    --member="serviceAccount:${RUNTIME_SA}" --role="roles/secretmanager.secretAccessor" --quiet
done

ENV_VARS="SOURCE_URI_PREFIX=${SOURCE_URI_PREFIX},BQ_PROJECT=${BQ_PROJECT},BQ_LOCATION=${BQ_LOCATION},BQ_DATASET=${BQ_DATASET},BQ_TABLE=${BQ_TABLE},COS_REGION=${COS_REGION},DICT_PATH=${DICT_PATH},TZ_NAME=${TZ_NAME}"
SECRETS="COS_ENDPOINT=cos-endpoint:latest,COS_SECRET_ID=cos-secret-id:latest,COS_SECRET_KEY=cos-secret-key:latest"

if [ -n "${SERVICE_ACCOUNT}" ]; then
  gcloud run jobs deploy "${JOB_NAME}" \
    --source . \
    --region "${REGION}" \
    --command python \
    --args jobs/tencent_tos_to_bigquery/cloud_run_entrypoint_cos_daily.py \
    --set-env-vars "${ENV_VARS}" \
    --set-secrets "${SECRETS}" \
    --service-account "${SERVICE_ACCOUNT}"
else
  gcloud run jobs deploy "${JOB_NAME}" \
    --source . \
    --region "${REGION}" \
    --command python \
    --args jobs/tencent_tos_to_bigquery/cloud_run_entrypoint_cos_daily.py \
    --set-env-vars "${ENV_VARS}" \
    --set-secrets "${SECRETS}"
fi

echo "部署完成，手动触发验证："
echo "gcloud run jobs execute ${JOB_NAME} --region ${REGION} --project ${PROJECT_ID}"
