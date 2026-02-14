#!/bin/zsh
set -euo pipefail

PROJECT_ID="${PROJECT_ID:-gen-lang-client-0119204951}"
REGION="${REGION:-asia-east1}"
JOB_NAME="${JOB_NAME:-tos-to-gcs-to-bq-sync}"
SCHEDULER_NAME="${SCHEDULER_NAME:-daily-tos-to-gcs-to-bq-sync}"
CRON_EXPR="${CRON_EXPR:-30 2 * * *}"
TIME_ZONE="${TIME_ZONE:-Asia/Shanghai}"
INVOKER_SA="${INVOKER_SA:-scheduler-invoker@${PROJECT_ID}.iam.gserviceaccount.com}"

PROJECT_NUMBER="$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)')"
gcloud config set project "${PROJECT_ID}"
gcloud services enable cloudscheduler.googleapis.com run.googleapis.com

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
