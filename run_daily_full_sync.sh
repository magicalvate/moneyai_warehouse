#!/bin/zsh
set -euo pipefail

WORKDIR="/Users/wholee/PycharmProjects/warehouse"
LOG_DIR="${WORKDIR}/logs"
LOCK_DIR="${WORKDIR}/.full_sync_lock"
PYTHON_BIN="${PYTHON_BIN:-python3}"

mkdir -p "${LOG_DIR}"
LOG_FILE="${LOG_DIR}/full_sync_$(date +%F).log"

# 加载你在 ~/.zshrc 中配置的环境变量（如 BQ_PROJECT 等）
if [ -f "${HOME}/.zshrc" ]; then
  source "${HOME}/.zshrc"
fi

cd "${WORKDIR}"

# 简单防重入：上一次任务未结束则直接退出
if ! mkdir "${LOCK_DIR}" 2>/dev/null; then
  echo "[$(date '+%F %T')] Full sync is already running, skip." | tee -a "${LOG_FILE}"
  exit 0
fi
trap 'rm -rf "${LOCK_DIR}"' EXIT

echo "[$(date '+%F %T')] Full sync started." | tee -a "${LOG_FILE}"

# 必要环境变量检查
if [ -z "${BQ_PROJECT:-}" ]; then
  echo "[$(date '+%F %T')] ERROR: BQ_PROJECT is empty." | tee -a "${LOG_FILE}"
  exit 1
fi

SYNC_TABLES=("trade_pay_order" "tags" "user_tag")

for table in "${SYNC_TABLES[@]}"; do
  echo "[$(date '+%F %T')] Start syncing table: ${table}" | tee -a "${LOG_FILE}"
  SYNC_TABLE="${table}" "${PYTHON_BIN}" "${WORKDIR}/step1_mysql_to_csv.py" 2>&1 | tee -a "${LOG_FILE}"
  SYNC_TABLE="${table}" "${PYTHON_BIN}" "${WORKDIR}/step2_csv_to_bq.py" 2>&1 | tee -a "${LOG_FILE}"
  echo "[$(date '+%F %T')] Finished syncing table: ${table}" | tee -a "${LOG_FILE}"
done

echo "[$(date '+%F %T')] Full sync finished." | tee -a "${LOG_FILE}"
