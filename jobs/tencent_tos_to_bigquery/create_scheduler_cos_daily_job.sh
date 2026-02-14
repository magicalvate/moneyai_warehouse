#!/bin/zsh
set -euo pipefail

PROJECT_ID="${PROJECT_ID:-gen-lang-client-0119204951}"
REGION="${REGION:-asia-east1}"
JOB_NAME="${JOB_NAME:-cos-to-bq-user-trace-daily}"
SCHEDULER_NAME="${SCHEDULER_NAME:-daily-cos-to-bq-user-trace}"

# 美东凌晨 00:20（避免刚跨日时上游仍在写入）
CRON_EXPR="${CRON_EXPR:-20 0 * * *}"
TIME_ZONE="${TIME_ZONE:-America/New_York}"
INVOKER_SA="${INVOKER_SA:-scheduler-invoker@${PROJECT_ID}.iam.gserviceaccount.com}"

gcloud config set project "${PROJECT_ID}"
gcloud services enable cloudscheduler.googleapis.com run.googleapis.com iam.googleapis.com

# 若不存在则创建 Scheduler 调用账号
if ! gcloud iam service-accounts describe "${INVOKER_SA}" --project "${PROJECT_ID}" >/dev/null 2>&1; then
  SA_NAME="${INVOKER_SA%@*}"
  SA_NAME="${SA_NAME##*/}"
  gcloud iam service-accounts create "${SA_NAME}" \
    --project "${PROJECT_ID}" \
    --display-name "Scheduler Invoker for Cloud Run Jobs"
fi

PROJECT_NUMBER="$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)')"

gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="serviceAccount:${INVOKER_SA}" \
  --role="roles/run.invoker" \
  --quiet

gcloud iam service-accounts add-iam-policy-binding "${INVOKER_SA}" \
  --project "${PROJECT_ID}" \
  --member="serviceAccount:service-${PROJECT_NUMBER}@gcp-sa-cloudscheduler.iam.gserviceaccount.com" \
  --role="roles/iam.serviceAccountTokenCreator" \
  --quiet

URI="https://run.googleapis.com/v2/projects/${PROJECT_ID}/locations/${REGION}/jobs/${JOB_NAME}:run"

if gcloud scheduler jobs describe "${SCHEDULER_NAME}" --location "${REGION}" >/dev/null 2>&1; then
  gcloud scheduler jobs update http "${SCHEDULER_NAME}" \
    --location "${REGION}" \
    --schedule "${CRON_EXPR}" \
    --time-zone "${TIME_ZONE}" \
    --uri "${URI}" \
    --http-method POST \
    --oauth-service-account-email "${INVOKER_SA}" \
    --oauth-token-scope "https://www.googleapis.com/auth/cloud-platform"
else
  gcloud scheduler jobs create http "${SCHEDULER_NAME}" \
    --location "${REGION}" \
    --schedule "${CRON_EXPR}" \
    --time-zone "${TIME_ZONE}" \
    --uri "${URI}" \
    --http-method POST \
    --oauth-service-account-email "${INVOKER_SA}" \
    --oauth-token-scope "https://www.googleapis.com/auth/cloud-platform"
fi

echo "Scheduler 已配置完成: ${SCHEDULER_NAME}"
