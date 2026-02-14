#!/bin/zsh
set -euo pipefail

# ===== 可按需修改 =====
PROJECT_ID="${PROJECT_ID:-gen-lang-client-0119204951}"
REGION="${REGION:-asia-east1}"
JOB_NAME="${JOB_NAME:-mysql-to-bq-full-sync}"
SERVICE_ACCOUNT="${SERVICE_ACCOUNT:-}" # 例如: bq-sync-sa@${PROJECT_ID}.iam.gserviceaccount.com
MYSQL_PASSWORD_SECRET="${MYSQL_PASSWORD_SECRET:-mysql-password}"

# MySQL / BigQuery 参数
MYSQL_HOST="${MYSQL_HOST:-usw-cdb-50quptbn.sql.tencentcdb.com}"
MYSQL_PORT="${MYSQL_PORT:-23275}"
MYSQL_USER="${MYSQL_USER:-public_write}"
MYSQL_PASSWORD="${MYSQL_PASSWORD:-}"
MYSQL_DB="${MYSQL_DB:-money_ai}"
BQ_PROJECT="${BQ_PROJECT:-${PROJECT_ID}}"
BQ_LOCATION="${BQ_LOCATION:-US}"
BQ_DATASET="${BQ_DATASET:-ods}"
SYNC_TABLES="${SYNC_TABLES:-trade_pay_order,tags,user_tag}"

if [ -z "${MYSQL_PASSWORD}" ]; then
  echo "ERROR: MYSQL_PASSWORD 为空，请先 export MYSQL_PASSWORD='...'"
  exit 1
fi

gcloud config set project "${PROJECT_ID}"
gcloud services enable run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com cloudscheduler.googleapis.com secretmanager.googleapis.com

# 写入/更新 Secret Manager
if ! gcloud secrets describe "${MYSQL_PASSWORD_SECRET}" --project "${PROJECT_ID}" >/dev/null 2>&1; then
  printf "%s" "${MYSQL_PASSWORD}" | gcloud secrets create "${MYSQL_PASSWORD_SECRET}" \
    --project "${PROJECT_ID}" \
    --replication-policy="automatic" \
    --data-file=-
else
  printf "%s" "${MYSQL_PASSWORD}" | gcloud secrets versions add "${MYSQL_PASSWORD_SECRET}" \
    --project "${PROJECT_ID}" \
    --data-file=-
fi

# 运行账号默认使用 Compute Default SA（如未指定）
PROJECT_NUMBER="$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)')"
RUNTIME_SA="${SERVICE_ACCOUNT:-${PROJECT_NUMBER}-compute@developer.gserviceaccount.com}"

# 授权运行账号读取 secret
gcloud secrets add-iam-policy-binding "${MYSQL_PASSWORD_SECRET}" \
  --project "${PROJECT_ID}" \
  --member="serviceAccount:${RUNTIME_SA}" \
  --role="roles/secretmanager.secretAccessor" \
  --quiet

ENV_VARS="MYSQL_HOST=${MYSQL_HOST},MYSQL_PORT=${MYSQL_PORT},MYSQL_USER=${MYSQL_USER},MYSQL_DB=${MYSQL_DB},BQ_PROJECT=${BQ_PROJECT},BQ_LOCATION=${BQ_LOCATION},BQ_DATASET=${BQ_DATASET},SYNC_TABLES=${SYNC_TABLES},DATA_DIR=/tmp/data"
SECRET_VARS="MYSQL_PASSWORD=${MYSQL_PASSWORD_SECRET}:latest"

if [ -n "${SERVICE_ACCOUNT}" ]; then
  gcloud run jobs deploy "${JOB_NAME}" \
    --source . \
    --region "${REGION}" \
    --set-env-vars "${ENV_VARS}" \
    --set-secrets "${SECRET_VARS}" \
    --service-account "${SERVICE_ACCOUNT}"
else
  gcloud run jobs deploy "${JOB_NAME}" \
    --source . \
    --region "${REGION}" \
    --set-env-vars "${ENV_VARS}" \
    --set-secrets "${SECRET_VARS}"
fi

echo "部署完成，手动触发一次验证："
echo "gcloud run jobs execute ${JOB_NAME} --region ${REGION}"
