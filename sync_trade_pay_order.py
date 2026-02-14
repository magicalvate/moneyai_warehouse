"""将 MySQL 中的 trade_pay_order 表全量同步到 BigQuery (ods 层)。"""

import logging

from utils.mysql_helper import read_mysql_table, preprocess_for_bq
from utils.bq_helper import upload_to_bq

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def main():
    table_name = "trade_pay_order"

    logger.info("=" * 60)
    logger.info("开始同步: MySQL %s → BigQuery ods.%s", table_name, table_name)
    logger.info("=" * 60)

    # Step 1: 从 MySQL 读取
    df = read_mysql_table(table_name)

    # Step 2: 预处理 (bytes, timedelta 等类型兼容)
    df = preprocess_for_bq(df)

    logger.info("数据预览 (前5行):")
    print(df.head().to_string())
    print()

    # Step 3: 上传到 BigQuery ods 层
    upload_to_bq(df, table_name)

    logger.info("=" * 60)
    logger.info("同步完成!")
    logger.info("=" * 60)


if __name__ == "__main__":
    main()
