"""从 BigQuery 读取 trade_pay_order 表数据。"""

import logging

from utils.bq_helper import read_bq_table, query_bq

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def main():
    # ── 方式一: 直接读整张表 ──────────────────────────────────────
    logger.info("读取 BigQuery ods.trade_pay_order 全量数据")
    df = read_bq_table("trade_pay_order")
    print(f"\n共 {len(df)} 行, {len(df.columns)} 列")
    print(f"列名: {list(df.columns)}")
    print(f"\n前 10 行:")
    print(df.head(10).to_string())

    # ── 方式二: 带条件读取 (示例，按需取消注释) ──────────────────
    # df_filtered = read_bq_table(
    #     "trade_pay_order",
    #     where="status = 'paid'",
    #     columns=["order_id", "amount", "created_at"],
    #     limit=100,
    # )
    # print(df_filtered)

    # ── 方式三: 自定义 SQL 查询 ──────────────────────────────────
    # df_custom = query_bq("""
    #     SELECT
    #         DATE(created_at) AS dt,
    #         COUNT(*) AS order_count,
    #         SUM(amount) AS total_amount
    #     FROM `gen-lang-client-0119204951.ods.trade_pay_order`
    #     GROUP BY dt
    #     ORDER BY dt DESC
    #     LIMIT 30
    # """)
    # print(df_custom)

    return df


if __name__ == "__main__":
    main()
