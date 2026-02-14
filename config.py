"""项目统一配置，从 .env 文件和环境变量读取。"""

import os
from dataclasses import dataclass, field
from typing import Optional

from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class Settings:
    # ── BigQuery ──────────────────────────────────────────────────
    bq_project: Optional[str] = os.getenv("BQ_PROJECT")
    bq_location: str = os.getenv("BQ_LOCATION", "US")
    bq_ods_dataset: str = os.getenv("BQ_DATASET", "ods")              # ODS 原始数据层
    bq_staging_dataset: str = os.getenv("BQ_STAGING_DATASET", "staging")
    bq_target_dataset: str = os.getenv("BQ_TARGET_DATASET", "warehouse")
    bq_target_table: str = os.getenv("BQ_TARGET_TABLE", "fact_table")
    bq_state_table: str = os.getenv("BQ_STATE_TABLE", "__sync_state")
    bq_transform_sql_path: str = os.getenv("BQ_TRANSFORM_SQL", "sql/transform.sql")

    # ── MySQL ─────────────────────────────────────────────────────
    mysql_host: str = os.getenv("MYSQL_HOST", "usw-cdb-50quptbn.sql.tencentcdb.com")
    mysql_port: int = int(os.getenv("MYSQL_PORT", "23275"))
    mysql_user: str = os.getenv("MYSQL_USER", "public_write")
    mysql_password: str = os.getenv("MYSQL_PASSWORD", "")
    mysql_db: str = os.getenv("MYSQL_DB", "money_ai")
    mysql_query: str = os.getenv("MYSQL_QUERY", "SELECT * FROM your_table")
    mysql_table: Optional[str] = os.getenv("MYSQL_TABLE")
    mysql_load_mode: str = os.getenv("MYSQL_LOAD_MODE", "full")
    mysql_incremental_column: Optional[str] = os.getenv("MYSQL_INCREMENTAL_COLUMN")
    mysql_incremental_type: str = os.getenv("MYSQL_INCREMENTAL_TYPE", "timestamp")
    mysql_initial_value: str = os.getenv("MYSQL_INITIAL_VALUE", "1970-01-01 00:00:00")
    mysql_source_key: Optional[str] = os.getenv("MYSQL_SOURCE_KEY")


settings = Settings()
