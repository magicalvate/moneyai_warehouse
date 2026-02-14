#!/bin/zsh
set -euo pipefail

PROJECT_ID="${PROJECT_ID:-gen-lang-client-0119204951}"
REGION="${REGION:-asia-east1}"
JOB_NAME="${JOB_NAME:-mysql-to-bq-full-sync}"
SCHEDULER_NAME="${SCHEDULER_NAME:-daily-mysql-to-bq-full-sync}"
CRON_EXPR="${CRON_EXPR:-0 2 * * *}" # 默认每天 02:00
TIME_ZONE="${TIME_ZONE:-Asia/Shanghai}"
INVOKER_SA="${INVOKER_SA:-}" # 例如 scheduler-invoker@${PROJECT_ID}.iam.gserviceaccount.com

if [ -z "${INVOKER_SA}" ]; then
  echo "ERROR: INVOKER_SA 为空，请先 export INVOKER_SA='scheduler-invoker@${PROJECT_ID}.iam.gserviceaccount.com'"
  exit 1
fi

gcloud config set project "${PROJECT_ID}"
gcloud services enable cloudscheduler.googleapis.com run.googleapis.com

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

echo "Scheduler 已配置完成。"
