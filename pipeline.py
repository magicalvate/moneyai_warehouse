"""完整 Pipeline: MySQL → BigQuery 临时表 → SQL 分析 → 落目标表。"""

import logging
import os

from config import settings
from utils.bq_helper import get_bq_client, ensure_dataset, upload_to_bq
from utils.mysql_helper import read_mysql_table, preprocess_for_bq
from bq_transform import run_transform

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def maybe_drop_table(table_id: str) -> None:
    if os.getenv("BQ_DROP_STAGING", "true").lower() not in {"true", "1", "yes"}:
        return
    client = get_bq_client()
    client.delete_table(table_id, not_found_ok=True)
    logger.info("已删除临时表: %s", table_id)


def main() -> None:
    table_name = os.getenv("SYNC_TABLE", "trade_pay_order")

    # Step 1: MySQL → DataFrame
    df = read_mysql_table(table_name)
    df = preprocess_for_bq(df)

    # Step 2: 上传到 staging
    staging_table_id = upload_to_bq(df, f"tmp_{table_name}", dataset=settings.bq_staging_dataset)

    # Step 3: SQL 分析落表
    target_table_id = run_transform(staging_table_id)
    logger.info("完成落表: %s", target_table_id)

    # Step 4: 清理临时表
    maybe_drop_table(staging_table_id)


if __name__ == "__main__":
    main()
